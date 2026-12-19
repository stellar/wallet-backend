package serve

import (
	"context"
	"fmt"
	"net/http"
	"net/http/pprof"
	"time"

	"github.com/go-chi/chi"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/sirupsen/logrus"
	supporthttp "github.com/stellar/go-stellar-sdk/support/http"
	"github.com/stellar/go-stellar-sdk/support/log"

	"github.com/stellar/wallet-backend/internal/data"
	sep41data "github.com/stellar/wallet-backend/internal/data/sep41"
	"github.com/stellar/wallet-backend/internal/db"
	"github.com/stellar/wallet-backend/internal/metrics"
	graphqlutils "github.com/stellar/wallet-backend/internal/serve/graphql"
	generated "github.com/stellar/wallet-backend/internal/serve/graphql/generated"
	resolvers "github.com/stellar/wallet-backend/internal/serve/graphql/resolvers"
	"github.com/stellar/wallet-backend/internal/serve/httperror"
	"github.com/stellar/wallet-backend/internal/serve/httphandler"
	"github.com/stellar/wallet-backend/internal/serve/middleware"
	"github.com/stellar/wallet-backend/internal/services"
	"github.com/stellar/wallet-backend/pkg/wbclient/auth"

	gqlhandler "github.com/99designs/gqlgen/graphql/handler"
	"github.com/99designs/gqlgen/graphql/handler/extension"
	"github.com/99designs/gqlgen/graphql/handler/lru"
	"github.com/99designs/gqlgen/graphql/handler/transport"
	complexityreporter "github.com/basemachina/gqlgen-complexity-reporter"
	"github.com/vektah/gqlparser/v2/ast"
)

const (
	// graphqlWriteTimeout bounds how long the server may spend writing a response. Chosen above
	// the slowest legitimate query (a full page of account history) so normal traffic never trips
	// it, while still bounding how long a slow/stuck query can pin a DB connection from the pool.
	graphqlWriteTimeout = 35 * time.Second
	// graphqlIdleTimeout bounds how long a keep-alive connection may sit idle between requests.
	graphqlIdleTimeout = 2 * time.Minute
	// requestContextTimeout bounds how long a single request's context stays live so resolvers and
	// DB calls downstream observe cancellation rather than running unbounded.
	requestContextTimeout = 30 * time.Second
)

type Configs struct {
	Port int
	// AdminPort, when > 0, serves pprof endpoints at /debug/pprof on a separate
	// listener. Mirrors the ingest admin server.
	AdminPort                   int
	DatabaseURL                 string
	ClientAuthPublicKeys        []string
	ClientAuthMaxTimeoutSeconds int
	ClientAuthMaxBodySizeBytes  int
	LogLevel                    logrus.Level
	NetworkPassphrase           string

	// RPC
	RPCURL string

	// HiddenContractsFile is the YAML list of contracts the API does not
	// return; empty uses the list built into the binary.
	HiddenContractsFile string

	// GraphQL
	GraphQLComplexityLimit      int
	GraphQLIntrospectionEnabled bool

	// DB pool tuning — all default to db.Default* constants when zero.
	DBMaxConns        int
	DBMinConns        int
	DBMaxConnLifetime time.Duration
	DBMaxConnIdleTime time.Duration
}

func (c Configs) BuildPoolConfig() db.PoolConfig {
	cfg := db.DefaultPoolConfig()
	if c.DBMaxConns > 0 {
		cfg.MaxConns = int32(c.DBMaxConns)
	}
	if c.DBMinConns > 0 {
		cfg.MinConns = int32(c.DBMinConns)
	}
	if c.DBMaxConnLifetime > 0 {
		cfg.MaxConnLifetime = c.DBMaxConnLifetime
	}
	if c.DBMaxConnIdleTime > 0 {
		cfg.MaxConnIdleTime = c.DBMaxConnIdleTime
	}
	// Use Exec mode to avoid server-side prepared statement caching, which
	// conflicts with PgBouncer in transaction pooling mode (SQLSTATE 42P05).
	cfg.QueryExecMode = pgx.QueryExecModeExec
	return cfg
}

type handlerDeps struct {
	Models              *data.Models
	Port                int
	DatabaseURL         string
	RequestAuthVerifier auth.HTTPRequestVerifier
	NetworkPassphrase   string

	// Services
	Metrics                   *metrics.Metrics
	RPCService                services.RPCService
	TrustlineBalanceModel     data.TrustlineBalanceModelInterface
	NativeBalanceModel        data.NativeBalanceModelInterface
	SACBalanceModel           data.SACBalanceModelInterface
	LiquidityPoolBalanceModel data.LiquidityPoolBalanceModelInterface
	SEP41BalanceModel         sep41data.BalanceModelInterface
	SEP41AllowanceModel       sep41data.AllowanceModelInterface

	// GraphQL
	GraphQLComplexityLimit      int
	GraphQLIntrospectionEnabled bool
}

func Serve(cfg Configs) error {
	ctx := context.Background()
	deps, err := initHandlerDeps(ctx, cfg)
	if err != nil {
		return fmt.Errorf("setting up handler dependencies: %w", err)
	}

	// Start separate admin server for pprof endpoints if configured. It is best-effort profiling
	// infra: supporthttp.Run blocks below, and a bind failure here is logged without taking down
	// the main API server.
	if cfg.AdminPort > 0 {
		adminMux := http.NewServeMux()
		registerAdminHandlers(adminMux)
		adminServer := &http.Server{
			Addr:              fmt.Sprintf(":%d", cfg.AdminPort),
			Handler:           adminMux,
			ReadHeaderTimeout: 5 * time.Second,
		}
		go func() {
			log.Infof("Starting admin server with pprof endpoints on port %d", cfg.AdminPort)
			if err := adminServer.ListenAndServe(); err != http.ErrServerClosed {
				log.Errorf("admin server on %s stopped: %v (pprof disabled; main server unaffected)", adminServer.Addr, err)
			}
		}()
	}

	addr := fmt.Sprintf(":%d", cfg.Port)
	supporthttp.Run(supporthttp.Config{
		ListenAddr:   addr,
		Handler:      handler(deps),
		WriteTimeout: graphqlWriteTimeout,
		IdleTimeout:  graphqlIdleTimeout,
		OnStarting: func() {
			log.Infof("🌐 Starting Wallet Backend server on port %d", cfg.Port)
		},
		OnStopping: func() {
			log.Info("Stopping Wallet Backend server")
		},
	})

	return nil
}

// registerAdminHandlers exposes pprof endpoints at /debug/pprof for profiling.
// Mirrors the ingest admin server (internal/ingest/ingest.go).
func registerAdminHandlers(mux *http.ServeMux) {
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
}

func initHandlerDeps(ctx context.Context, cfg Configs) (handlerDeps, error) {
	dbConnectionPool, err := db.OpenDBConnectionPool(ctx, cfg.DatabaseURL, cfg.BuildPoolConfig())
	if err != nil {
		return handlerDeps{}, fmt.Errorf("connecting to the database: %w", err)
	}
	m := metrics.NewMetrics(prometheus.NewRegistry())
	metrics.RegisterDBPoolMetrics(m.Registry(), dbConnectionPool)
	models, err := data.NewModels(dbConnectionPool, m.DB)
	if err != nil {
		return handlerDeps{}, fmt.Errorf("creating models for Serve: %w", err)
	}
	hiddenContracts, err := LoadHiddenContracts(cfg.HiddenContractsFile)
	if err != nil {
		return handlerDeps{}, fmt.Errorf("loading hidden contracts: %w", err)
	}

	requestAuthVerifier, err := buildRequestAuthVerifier(ctx, cfg)
	if err != nil {
		return handlerDeps{}, err
	}

	httpClient := http.Client{Timeout: 30 * time.Second}
	rpcService, err := services.NewRPCService(cfg.RPCURL, cfg.NetworkPassphrase, &httpClient, m.RPC)
	if err != nil {
		return handlerDeps{}, fmt.Errorf("instantiating rpc service: %w", err)
	}

	log.Ctx(ctx).Infof("Hiding %d contracts: %v", len(hiddenContracts.Labels()), hiddenContracts.Labels())
	applyHiddenContracts(models, dbConnectionPool, m.DB, hiddenContracts)

	return handlerDeps{
		Models:                      models,
		RequestAuthVerifier:         requestAuthVerifier,
		Metrics:                     m,
		RPCService:                  rpcService,
		TrustlineBalanceModel:       models.TrustlineBalance,
		NativeBalanceModel:          models.NativeBalance,
		SACBalanceModel:             models.SACBalance,
		LiquidityPoolBalanceModel:   models.LiquidityPoolBalance,
		SEP41BalanceModel:           models.SEP41.Balances,
		SEP41AllowanceModel:         models.SEP41.Allowances,
		NetworkPassphrase:           cfg.NetworkPassphrase,
		GraphQLComplexityLimit:      cfg.GraphQLComplexityLimit,
		GraphQLIntrospectionEnabled: cfg.GraphQLIntrospectionEnabled,
	}, nil
}

// buildRequestAuthVerifier returns nil when no client auth public keys are
// configured, which makes handler() skip the authentication middleware entirely.
func buildRequestAuthVerifier(ctx context.Context, cfg Configs) (auth.HTTPRequestVerifier, error) {
	if len(cfg.ClientAuthPublicKeys) == 0 {
		log.Ctx(ctx).Warn("client-auth-public-keys is empty: request authentication is disabled")
		return nil, nil
	}

	jwtTokenParser, err := auth.NewMultiJWTTokenParser(time.Duration(cfg.ClientAuthMaxTimeoutSeconds)*time.Second, cfg.ClientAuthPublicKeys...)
	if err != nil {
		return nil, fmt.Errorf("instantiating multi JWT token parser: %w", err)
	}
	return auth.NewHTTPRequestVerifier(jwtTokenParser, int64(cfg.ClientAuthMaxBodySizeBytes)), nil
}

func handler(deps handlerDeps) http.Handler {
	mux := supporthttp.NewAPIMux(log.DefaultLogger)
	mux.NotFound(httperror.ErrorHandler{Error: httperror.NotFound}.ServeHTTP)
	mux.MethodNotAllowed(httperror.ErrorHandler{Error: httperror.MethodNotAllowed}.ServeHTTP)

	// Add metrics middleware first to capture all requests
	mux.Use(middleware.MetricsMiddleware(deps.Metrics.HTTP))
	mux.Use(middleware.RecoverHandler())

	mux.Get("/health", httphandler.HealthHandler{
		Models:     deps.Models,
		RPCService: deps.RPCService,
	}.GetHealth)
	// Unauthenticated scrape endpoint: bound concurrent scrapes and their duration so a
	// large registry cannot be scraped in parallel for CPU and allocation cost.
	mux.Get("/api-metrics", promhttp.HandlerFor(deps.Metrics.Registry(), promhttp.HandlerOpts{
		MaxRequestsInFlight: 5,
		Timeout:             10 * time.Second,
	}).ServeHTTP)

	// API routes (conditionally authenticated)
	mux.Group(func(r chi.Router) {
		// Bound each request's context so a slow/stuck query can't pin a DB connection forever.
		r.Use(middleware.RequestTimeoutMiddleware(requestContextTimeout))
		// Apply authentication middleware only if auth verifier is configured
		if deps.RequestAuthVerifier != nil {
			r.Use(middleware.AuthenticationMiddleware(deps.RequestAuthVerifier, deps.Metrics.Auth))
		}

		r.Route("/graphql", func(r chi.Router) {
			r.Use(middleware.DataloaderMiddleware(deps.Models, deps.Metrics.Dataloader))

			resolver := resolvers.NewResolver(
				deps.Models,
				deps.RPCService,
				resolvers.NewBalanceReader(deps.TrustlineBalanceModel, deps.NativeBalanceModel, deps.SACBalanceModel, deps.LiquidityPoolBalanceModel, deps.SEP41BalanceModel, deps.SEP41AllowanceModel),
				deps.Metrics,
				resolvers.ResolverConfig{},
			)

			config := generated.Config{
				Resolvers: resolver,
			}
			addComplexityCalculation(&config)
			srv := gqlhandler.New(
				generated.NewExecutableSchema(
					config,
				),
			)
			srv.AddTransport(transport.Options{})
			srv.AddTransport(transport.GET{})
			srv.AddTransport(transport.POST{})
			srv.SetQueryCache(lru.New[*ast.QueryDocument](1000))
			// Introspection is registered only when explicitly enabled (GQL-06): gqlgen disables
			// introspection by default when this extension is absent, and leaving the full schema
			// discoverable via __schema/__type is not appropriate for a production endpoint.
			if deps.GraphQLIntrospectionEnabled {
				srv.Use(extension.Introspection{})
			}
			srv.Use(extension.AutomaticPersistedQuery{
				Cache: lru.New[string](100),
			})
			srv.SetErrorPresenter(graphqlutils.CustomErrorPresenter)
			srv.Use(graphqlutils.DepthLimit{MaxDepth: graphqlutils.MaxQueryDepth})
			srv.Use(extension.FixedComplexityLimit(deps.GraphQLComplexityLimit))
			// Field and argument usage counters. Registered after the depth and complexity
			// limits: gqlgen runs these hooks in order and stops at the first error, so
			// operations those limits reject are not counted.
			srv.Use(middleware.NewGraphQLUsageMetrics(deps.Metrics.GraphQL))

			// Add complexity logging - reports all queries with their complexity values
			reporter := middleware.NewComplexityLogger(deps.Metrics.GraphQL)
			srv.Use(complexityreporter.NewExtension(reporter))

			// Add operation-level metrics (duration, in-flight, throughput, errors, response size)
			opMetrics := middleware.NewGraphQLOperationMetrics(deps.Metrics.GraphQL)
			srv.AroundOperations(opMetrics.Middleware)

			// Add field-level deprecated field tracking
			fieldMetrics := middleware.NewGraphQLFieldMetrics(deps.Metrics.GraphQL)
			srv.AroundFields(fieldMetrics.Middleware)

			r.Handle("/query", srv)
		})
	})

	return mux
}

func addComplexityCalculation(config *generated.Config) {
	/*
		Complexity Calculation
		--------------------------------
		Complexity is a measure of the computational cost of a query.
		It is used to determine the performance of a query and to prevent
		queries that are too complex from being executed.

		By default, graphql assigns a complexity of 1 to each field.
		For paginated connections, the child complexity is multiplied by the
		page size: the explicit first/last argument, or DefaultPageLimit (50)
		when omitted.

		Example — explicit pagination arguments:
		--------------------------------
		transactions(first: 10) {
				edges {
					node {
						hash
						operations(first: 2) {
							edges {
								node {
									id
									stateChanges(first: 5) {
										edges {
											node {
												category
												reason
											}
										}
									}
								}
							}
						}
					}
				}
			}
		--------------------------------
		Complexity = 10*(1+1+1+2*(1+1+1+5*(1+1+1+1))) = 490

		Without explicit args the same shape uses DefaultPageLimit (50):
		Complexity = 50*(1+1+1+50*(1+1+1+50*(1+1+1+1))) = 507,650

		Clients should provide explicit first/last arguments to keep
		query complexity within the configured limit (default 10000).
		--------------------------------
	*/
	calculatePaginatedComplexity := func(childComplexity int, first *int32, last *int32) int {
		// Use the same default page size as resolver execution when pagination args are omitted.
		limit := int(graphqlutils.DefaultPageLimit)
		if first != nil {
			limit = int(*first)
		} else if last != nil {
			limit = int(*last)
		}
		return childComplexity * limit
	}
	paginatedQueryComplexityFunc := func(childComplexity int, first *int32, _ *string, last *int32, _ *string) int {
		return calculatePaginatedComplexity(childComplexity, first, last)
	}
	// timeBoundedPaginatedComplexityFunc is for the account-scoped connections that take
	// since/until (Account.operations): since/until narrow the result set but don't change
	// the page-size-based complexity accounting, so they're accepted and ignored here.
	// Account.transactions and Account.stateChanges also take a filter argument, so they
	// get their own functions below with the same accounting.
	timeBoundedPaginatedComplexityFunc := func(childComplexity int, since *time.Time, until *time.Time, first *int32, after *string, last *int32, before *string) int {
		return calculatePaginatedComplexity(childComplexity, first, last)
	}
	config.Complexity.Account.Balances = paginatedQueryComplexityFunc
	config.Complexity.Account.Transactions = func(childComplexity int, since *time.Time, until *time.Time, memo *generated.MemoFilter, first *int32, after *string, last *int32, before *string) int {
		return calculatePaginatedComplexity(childComplexity, first, last)
	}
	config.Complexity.Account.Operations = timeBoundedPaginatedComplexityFunc
	config.Complexity.Account.StateChanges = func(childComplexity int, filter *generated.AccountStateChangeFilterInput, since *time.Time, until *time.Time, first *int32, after *string, last *int32, before *string) int {
		return calculatePaginatedComplexity(childComplexity, first, last)
	}
	config.Complexity.Account.Sep41Allowances = paginatedQueryComplexityFunc
	config.Complexity.Transaction.Operations = paginatedQueryComplexityFunc
	config.Complexity.Transaction.StateChanges = paginatedQueryComplexityFunc
	config.Complexity.Operation.StateChanges = paginatedQueryComplexityFunc

	// accounts are unpaginated resolver lists that fan out into per-account balance lookups. Price
	// them at a default page's worth (must stay >=~20 so a deep accounts->balances traversal stays
	// over the limit). The account-edge operations/stateChanges lists are deliberately left at the
	// default cost: the full-detail account-history query selects ~68 fields per edge (gqlgen sums
	// all 18 BaseStateChange inline fragments), so any multiplier there would push a first=100 page
	// past the limit.
	accountsListComplexityFunc := func(childComplexity int) int {
		return childComplexity * int(graphqlutils.DefaultPageLimit)
	}
	config.Complexity.Transaction.Accounts = accountsListComplexityFunc
	config.Complexity.Operation.Accounts = accountsListComplexityFunc

	// Nested Blend lists are unpaginated but bounded, so each list level carries its
	// own cardinality multiplier — nested lists are NOT free-riding under a single
	// outer multiplier; a full blendPools selection is priced as pools ×
	// reserves-per-pool. Bounds are on-chain constants where the contract has one
	// (blend-contracts-v2 @ ba22b487: pool MAX_RESERVES=30, backstop MAX_Q4W_SIZE=20;
	// an auction's bid/lot asset maps are keyed by the pool's reserve tokens, so
	// ≤ 30ish entries) and documented assumptions where it doesn't
	// (pools/backstop-deposits/open-auctions per ACCOUNT have no on-chain cap →
	// priced at 10, a deliberate pricing assumption, not a runtime truncation — the
	// resolver always returns every row). The reserves bound is enforced at
	// ingest: a reserve or position entry with a reserve index of 30 or above is
	// rejected when it is decoded (blend.MaxReserves).
	blendReservesBound := func(childComplexity int) int { return childComplexity * 30 }
	config.Complexity.BlendPool.Reserves = blendReservesBound
	config.Complexity.BlendPoolPosition.Reserves = blendReservesBound
	config.Complexity.BlendBackstopPosition.Q4w = func(childComplexity int) int { return childComplexity * 20 }
	config.Complexity.BlendAuction.Bid = blendReservesBound
	config.Complexity.BlendAuction.Lot = blendReservesBound
	blendPerAccountBound := func(childComplexity int) int { return childComplexity * 10 }
	config.Complexity.BlendAccountPositions.Pools = blendPerAccountBound
	config.Complexity.BlendAccountPositions.Backstop = blendPerAccountBound
	config.Complexity.BlendAccountPositions.ActiveAuctions = blendPerAccountBound
	// blendPools is Relay-paginated: pool deployment is permissionless, so the outer
	// row count is client-declared (first/last, resolver-capped at
	// maxBlendPoolPageLimit == DefaultPageLimit) rather than assumed — the priced
	// maximum and the executable maximum coincide.
	config.Complexity.Query.BlendPools = paginatedQueryComplexityFunc
	// Query.blendPool (single pool by address) and Account.blendPositions (one object)
	// each resolve in a single resolver call that issues a fixed number of DB queries no
	// matter how few fields are selected — there is no dataloader behind either, by
	// design — so that flat cost is charged here. The constants are that query count:
	// blendPositions runs three errgroup waves of 6, 4 and 3 (13 queries); blendPool runs
	// its own pool lookup plus the pool catalog's 5-query wave and the reserve-asset
	// metadata read (7 queries). Pricing them means nested repetition — an account-history
	// page selecting stateChanges → account → blendPositions resolves one of these per
	// state-change row — is charged its real fan-out instead of the default 1. The cost is
	// additive, not multiplicative, so list depth is still charged exactly once: the
	// cardinality lives on the list fields inside these objects, and an outer multiplier
	// would double-charge them.
	config.Complexity.Account.BlendPositions = func(childComplexity int) int { return childComplexity + 13 }
	config.Complexity.Query.BlendPool = func(childComplexity int, _ string) int { return childComplexity + 7 }

	// Worst case with every field selected (complexity_test.go locks the multipliers;
	// counts follow the schema: BlendReserve 17 scalars, BlendPool 13 scalars,
	// BlendReservePosition 18, BlendPoolPosition 7, BlendBackstopPosition 7, BlendQ4W 4,
	// BlendAuction 3 + bid/lot(2 each); the connection wrapper adds edges + node +
	// cursor + pageInfo + 4 PageInfo scalars = 8 around each BlendPool node):
	//   blendPools:     50 × (1 + 1 + 1 + (13 + 30×17) + 1 + 4) = 50 × 531 = 26,550
	//   blendPositions: 10×(7 + 30×18) + 10×(7 + 20×4) + 10×(3 + 30×2 + 30×2) + 1 + 13
	//                   = 5,470 + 870 + 1,230 + 1 + 13 = 7,584
	// Both exceed a 6,000 complexity limit for the FULL selection — deliberate: the
	// limit must be raised deployment-side to admit them (see the PR notes), or clients
	// select fewer fields. None of this touches AccountTransactionEdge.operations/
	// stateChanges or any other existing entry above — those stay exactly as budgeted
	// for the freighter full-detail query.
}

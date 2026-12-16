package cmd

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/stellar/go-stellar-sdk/support/log"

	"github.com/stellar/wallet-backend/internal/data"
	"github.com/stellar/wallet-backend/internal/datamigrations"
	"github.com/stellar/wallet-backend/internal/db"
	"github.com/stellar/wallet-backend/internal/ingest"
	"github.com/stellar/wallet-backend/internal/metrics"
	"github.com/stellar/wallet-backend/internal/services"
)

// migrationNames is what the names given to `data-migrate run` select.
type migrationNames struct {
	// walk are the migrations that run newest first below a boundary ledger: the release
	// migrations and protocols' history.
	walk []string
	// historyProtocols are the protocols whose history is among walk.
	historyProtocols []string
	// currentStateProtocols are the protocols whose current state was named. Current
	// state is built oldest first and handed to live ingestion, by a different engine.
	currentStateProtocols []string
}

// splitMigrationNames sorts the given names into the two ways a migration runs. One run
// goes one way, so naming both kinds is an error.
func splitMigrationNames(names []string) (migrationNames, error) {
	currentState := map[string]string{}
	history := map[string]string{}
	for _, protocolID := range services.GetAllProcessorIDs() {
		currentState[services.ProtocolCurrentStateMigrationName(protocolID)] = protocolID
		history[services.ProtocolHistoryMigrationName(protocolID)] = protocolID
	}

	var split migrationNames
	for _, name := range names {
		if protocolID, ok := currentState[name]; ok {
			if slices.Contains(split.currentStateProtocols, protocolID) {
				return migrationNames{}, fmt.Errorf("data migration %q is named twice", name)
			}
			split.currentStateProtocols = append(split.currentStateProtocols, protocolID)
			continue
		}
		if _, ok := datamigrations.Find(name); !ok {
			return migrationNames{}, fmt.Errorf("unknown data migration %q, known: %s", name, strings.Join(knownMigrationNames(), ", "))
		}
		split.walk = append(split.walk, name)
		if protocolID, ok := history[name]; ok {
			split.historyProtocols = append(split.historyProtocols, protocolID)
		}
	}
	if len(split.walk) > 0 && len(split.currentStateProtocols) > 0 {
		return migrationNames{}, fmt.Errorf("a protocol's current state runs on its own: run %s in one command and %s in another (the two can run at the same time)",
			strings.Join(split.walk, ", "), strings.Join(currentStateNames(split.currentStateProtocols), ", "))
	}
	return split, nil
}

// checkRunNames sorts the names given to `data-migrate run` and refuses, before the run
// does anything, what the run would refuse later: an unknown name, a name given twice,
// --redo with a release migration, both kinds of names, and a current-state flag
// (currentStateFlags, the ones set on the command line) without a current-state name.
func checkRunNames(args []string, redo bool, currentStateFlags []string) (migrationNames, error) {
	names, err := splitMigrationNames(args)
	if err != nil {
		return migrationNames{}, err
	}
	if len(names.currentStateProtocols) == 0 && len(currentStateFlags) > 0 {
		return migrationNames{}, fmt.Errorf("%s only applies to <protocol>-current-state names", strings.Join(currentStateFlags, " and "))
	}
	// The runner checks the same rules again when it starts.
	if _, err = datamigrations.CheckNames(names.walk, redo); err != nil {
		return migrationNames{}, err //nolint:wrapcheck // the error names the migration to fix
	}
	return names, nil
}

func currentStateNames(protocolIDs []string) []string {
	names := make([]string, len(protocolIDs))
	for i, protocolID := range protocolIDs {
		names[i] = services.ProtocolCurrentStateMigrationName(protocolID)
	}
	return names
}

// knownMigrationNames lists every name `data-migrate run` accepts.
func knownMigrationNames() []string {
	var names []string
	for _, m := range knownDataMigrations() {
		names = append(names, m.Name())
	}
	return append(names, currentStateNames(services.GetAllProcessorIDs())...)
}

// protocolRun is what a run of protocol migrations needs besides the names.
type protocolRun struct {
	dbPool            *pgxpool.Pool
	models            *data.Models
	metrics           *metrics.Metrics
	networkPassphrase string
	rpcURL            string
}

// rpcService returns an RPC client, or an error when the run has no --rpc-url.
func (r protocolRun) rpcService() (services.RPCService, error) {
	if r.rpcURL == "" {
		return nil, fmt.Errorf("--rpc-url is not set")
	}
	// Keep-alives disabled (see keepAlivesDisabledHTTPClient): a fresh connection per
	// request sidesteps stale-connection EOFs behind intermediaries that do not support
	// HTTP connection reuse; negligible at this command's RPC volume.
	rpcService, err := services.NewRPCService(r.rpcURL, r.networkPassphrase, keepAlivesDisabledHTTPClient(30*time.Second), r.metrics.RPC)
	if err != nil {
		return nil, fmt.Errorf("creating RPC service: %w", err)
	}
	return rpcService, nil
}

// ensureClassified classifies the contracts of the given protocols that are not
// classified yet, so that running a protocol's migration is all it takes to turn the
// protocol on. With redo it classifies the contracts of every given protocol again, which
// picks up contracts whose bytecode RPC did not serve or that a validator failed on.
// Classification reads WASM bytecode over RPC.
func ensureClassified(ctx context.Context, r protocolRun, protocolIDs []string, redo bool) error {
	if len(protocolIDs) == 0 {
		return nil
	}
	// The protocols table gets a row for every protocol the binary knows.
	if _, err := db.RunProtocolMigrations(ctx, r.dbPool); err != nil {
		return fmt.Errorf("registering protocols: %w", err)
	}
	protocols, err := r.models.Protocols.GetByIDs(ctx, protocolIDs)
	if err != nil {
		return fmt.Errorf("reading protocols: %w", err)
	}
	status := make(map[string]string, len(protocols))
	for _, p := range protocols {
		status[p.ID] = p.ClassificationStatus
	}
	pending := protocolsToClassify(protocolIDs, status, redo)
	if len(pending) == 0 {
		return nil
	}

	rpcService, err := r.rpcService()
	if err != nil {
		if redo {
			return fmt.Errorf("--redo classifies the contracts of %s again, which reads WASM bytecode over RPC: %w", strings.Join(pending, ", "), err)
		}
		return fmt.Errorf("classifying the contracts of %s reads WASM bytecode over RPC: %w", strings.Join(pending, ", "), err)
	}
	metadataService, err := services.NewContractMetadataService(rpcService)
	if err != nil {
		return fmt.Errorf("creating contract metadata service: %w", err)
	}
	validators, err := services.BuildValidators(services.ProtocolDeps{
		NetworkPassphrase:       r.networkPassphrase,
		Models:                  r.models,
		RPCService:              rpcService,
		ContractMetadataService: metadataService,
		MetricsService:          r.metrics,
	}, pending)
	if err != nil {
		return fmt.Errorf("building validators: %w", err)
	}

	log.Ctx(ctx).Infof("classifying the contracts of %s", strings.Join(pending, ", "))
	setup := services.NewProtocolSetupService(r.dbPool, rpcService, r.models, validators, r.metrics.Ingestion.WasmClassificationFailuresTotal)
	if err := setup.Run(ctx, pending); err != nil {
		return fmt.Errorf("classifying the contracts of %s: %w", strings.Join(pending, ", "), err)
	}
	return nil
}

// protocolsToClassify returns, sorted, the protocols whose contracts a run classifies:
// every given protocol with redo, otherwise the ones whose classification status is not
// success. status maps a protocol to its classification status.
func protocolsToClassify(protocolIDs []string, status map[string]string, redo bool) []string {
	var pending []string
	for _, protocolID := range protocolIDs {
		if redo || status[protocolID] != data.StatusSuccess {
			pending = append(pending, protocolID)
		}
	}
	sort.Strings(pending)
	return pending
}

// currentStateRun is the configuration of a run of protocols' current state.
type currentStateRun struct {
	protocolRun
	protocolIDs   []string
	startLedger   uint32
	windowSize    uint32
	redo          bool
	ledgerBackend ingest.Configs
}

// runCurrentState builds the current state of the given protocols from startLedger
// forward until live ingestion takes over. With redo it deletes the protocols'
// current-state rows first and builds them again.
func runCurrentState(ctx context.Context, r currentStateRun) error {
	if r.startLedger == 0 {
		return fmt.Errorf("--start-ledger is required for %s and must be above 0", strings.Join(currentStateNames(r.protocolIDs), ", "))
	}
	if err := ensureClassified(ctx, r.protocolRun, r.protocolIDs, r.redo); err != nil {
		return err
	}

	// Without RPC the run still works on the datastore: it only goes without contract
	// metadata and the chain-tip gauge.
	var tipProvider func() (uint32, error)
	var metadataService services.ContractMetadataService
	if r.rpcURL != "" {
		rpcService, err := r.rpcService()
		if err != nil {
			return err
		}
		tipProvider = func() (uint32, error) {
			h, healthErr := rpcService.GetHealth()
			if healthErr != nil {
				return 0, fmt.Errorf("getting rpc health for the chain tip: %w", healthErr)
			}
			return h.LatestLedger, nil
		}
		if metadataService, err = services.NewContractMetadataService(rpcService); err != nil {
			return fmt.Errorf("creating contract metadata service: %w", err)
		}
	}

	processors, err := services.BuildProcessors(services.ProtocolDeps{
		NetworkPassphrase:       r.networkPassphrase,
		Models:                  r.models,
		ContractMetadataService: metadataService,
		MetricsService:          r.metrics,
	}, r.protocolIDs)
	if err != nil {
		return fmt.Errorf("building protocol processors: %w", err)
	}

	ledgerBackend, err := ingest.NewLedgerBackend(ctx, r.ledgerBackend)
	if err != nil {
		return fmt.Errorf("creating ledger backend: %w", err)
	}
	defer func() {
		if closer, ok := ledgerBackend.(io.Closer); ok {
			if closeErr := closer.Close(); closeErr != nil {
				log.Ctx(ctx).Errorf("error closing ledger backend: %v", closeErr)
			}
		}
	}()

	cfg := services.ProtocolMigrateCurrentStateConfig{
		DB:                     r.dbPool,
		LedgerBackend:          ledgerBackend,
		ProtocolsModel:         r.models.Protocols,
		ProtocolContractsModel: r.models.ProtocolContracts,
		IngestStore:            r.models.IngestStore,
		NetworkPassphrase:      r.networkPassphrase,
		Processors:             processors,
		StartLedger:            r.startLedger,
		WindowSize:             r.windowSize,
		Metrics:                r.metrics.Migration,
		TipProvider:            tipProvider,
	}
	if r.redo {
		service, serviceErr := services.NewProtocolCurrentStateRebuildService(cfg)
		if serviceErr != nil {
			return fmt.Errorf("creating the current-state rebuild: %w", serviceErr)
		}
		if err = service.Run(ctx, r.protocolIDs); err != nil {
			return fmt.Errorf("rebuilding current state: %w", err)
		}
		return nil
	}
	service, err := services.NewProtocolMigrateCurrentStateService(cfg)
	if err != nil {
		return fmt.Errorf("creating the current-state migration: %w", err)
	}
	if err = service.Run(ctx, r.protocolIDs); err != nil {
		return fmt.Errorf("building current state: %w", err)
	}
	return nil
}

// currentStateStatus maps the protocols table's current-state status to the words
// `data-migrate status` uses for every migration, and says what to run next for the
// migration with the given name.
//
// A run that stopped with an error and a run that is still going (or was killed) both
// read in_progress. They differ in what --redo does: it is refused for the second, so
// the command to run says which one it is.
func currentStateStatus(status, name string) (word, lastError, toRun string) {
	run := "data-migrate run " + name + " --start-ledger <LEDGER>"
	switch status {
	case data.StatusInProgress:
		return data.DataMigrationInProgress, "-", run + " (a run is going, or was killed: this continues it; --redo is refused in this state)"
	case data.StatusFailed:
		return data.DataMigrationInProgress, "the last run stopped before it finished", run + " (continues; --redo starts over)"
	case data.StatusSuccess:
		return data.DataMigrationDone, "-", "-"
	default:
		return "off", "-", run
	}
}

// migrationMetricsHandler serves the Prometheus registry at /metrics.
func migrationMetricsHandler(reg *prometheus.Registry) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	return mux
}

// startMigrationMetricsServer starts a goroutine serving /metrics on the given port for
// the life of the run. The caller shuts the returned server down when the run ends.
func startMigrationMetricsServer(port int, reg *prometheus.Registry) *http.Server {
	server := &http.Server{
		Addr:              fmt.Sprintf(":%d", port),
		Handler:           migrationMetricsHandler(reg),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		log.Infof("Starting migration metrics server on port %d at /metrics", port)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Errorf("metrics server on %s stopped: %v", server.Addr, err)
		}
	}()
	return server
}

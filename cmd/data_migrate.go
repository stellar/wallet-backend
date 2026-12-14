package cmd

import (
	"context"
	"fmt"
	"go/types"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/alitto/pond/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	"github.com/spf13/cobra"
	"github.com/stellar/go-stellar-sdk/ingest/ledgerbackend"
	"github.com/stellar/go-stellar-sdk/support/config"
	"github.com/stellar/go-stellar-sdk/support/log"

	"github.com/stellar/wallet-backend/cmd/utils"
	"github.com/stellar/wallet-backend/internal/data"
	"github.com/stellar/wallet-backend/internal/datamigrations"
	"github.com/stellar/wallet-backend/internal/db"
	"github.com/stellar/wallet-backend/internal/ingest"
	"github.com/stellar/wallet-backend/internal/metrics"
	"github.com/stellar/wallet-backend/internal/services"
	_ "github.com/stellar/wallet-backend/internal/services/blend" // registers the blend-history data migration via init()
	_ "github.com/stellar/wallet-backend/internal/services/sep41" // registers the sep41-history data migration via init()
	ingestutils "github.com/stellar/wallet-backend/internal/utils"
)

// knownDataMigrations lists every migration name the binary knows: the dated ones, then
// the ones that are turned on by running them.
func knownDataMigrations() []datamigrations.Migration {
	return append(append([]datamigrations.Migration{}, datamigrations.All...), datamigrations.OnRequest()...)
}

type dataMigrateCmd struct{}

func (c *dataMigrateCmd) Command() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "data-migrate",
		Short: "Rewrite history rows ingested before a release changed what the indexer writes",
		Long:  "Parent command for data migrations. The live ingester records each migration with its boundary ledger; `run` rewrites the ledgers below it and `status` shows progress.",
		Run: func(cmd *cobra.Command, args []string) {
			if err := cmd.Help(); err != nil {
				log.Fatalf("Error calling help command: %s", err.Error())
			}
		},
	}

	cmd.AddCommand(c.runCommand())
	cmd.AddCommand(c.statusCommand())

	return cmd
}

func (c *dataMigrateCmd) runCommand() *cobra.Command {
	var (
		databaseURL       string
		networkPassphrase string
		logLevel          logrus.Level
		rpcURL            string
		ledgerBackendType string
		getLedgersLimit   int
		datastore         ingest.DatastoreConfig
		metricsPort       int
		redo              bool
		workers           int
		startLedger       uint32
		windowSize        uint32
	)

	cfgOpts := config.ConfigOptions{
		utils.DatabaseURLOption(&databaseURL),
		utils.NetworkPassphraseOption(&networkPassphrase),
		utils.LogLevelOption(&logLevel),
		{
			Name: "data-migration-workers",
			Usage: fmt.Sprintf("Workers that rewrite history at the same time, from 1 to %d. Each adds one reader on the ledger source and one writer on the database.",
				int(db.DefaultMaxConns)-datamigrations.ConnsBesidesWorkers),
			OptType:     types.Int,
			ConfigKey:   &workers,
			FlagDefault: 1,
			Required:    false,
		},
	}
	cfgOpts = append(cfgOpts, utils.HistoryLedgerBackendOptions(&rpcURL, &ledgerBackendType)...)
	cfgOpts = append(cfgOpts, utils.GetLedgersLimitOption(&getLedgersLimit))
	cfgOpts = append(cfgOpts, utils.DatastoreOptions(&datastore)...)

	cmd := &cobra.Command{
		Use:   "run <name> [<name>...]",
		Short: "Run one or more data migrations to completion",
		Long: "Runs the named migrations while ingestion and the API keep running. `data-migrate status` lists the names. " +
			"Dated migrations and a protocol's history (<protocol>-history) rewrite the ledgers below their boundaries, newest first; several of them in one run read each ledger once, and only one such run goes at a time. " +
			"A protocol's current state (<protocol>-current-state) is built from --start-ledger forward until live ingestion takes over; it runs in a command of its own, which can go at the same time as the other kind. " +
			"The first run for a protocol classifies its contracts, and a run with --redo classifies them again; both need --rpc-url. " +
			"An interrupted run resumes when it is started again.",
		Args: cobra.MinimumNArgs(1),
		PersistentPreRunE: func(_ *cobra.Command, _ []string) error {
			if err := cfgOpts.RequireE(); err != nil {
				return fmt.Errorf("requiring values of config options: %w", err)
			}
			if err := cfgOpts.SetValues(); err != nil {
				return fmt.Errorf("setting values of config options: %w", err)
			}
			log.DefaultLogger.SetLevel(logLevel)

			return utils.ValidateHistoryLedgerBackend(ledgerBackendType, rpcURL, datastore) //nolint:wrapcheck // the error names the flag to fix
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := validateDataMigrateWorkers(workers); err != nil {
				return err
			}
			var currentStateFlags []string
			for _, flag := range []string{"start-ledger", "window-size"} {
				if cmd.Flags().Changed(flag) {
					currentStateFlags = append(currentStateFlags, "--"+flag)
				}
			}
			names, err := checkRunNames(args, redo, currentStateFlags)
			if err != nil {
				return err
			}

			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()

			dbPool, err := db.OpenDBConnectionPool(ctx, databaseURL)
			if err != nil {
				return fmt.Errorf("opening database connection: %w", err)
			}
			defer dbPool.Close()

			m := metrics.NewMetrics(prometheus.NewRegistry())
			models, err := data.NewModels(dbPool, m.DB)
			if err != nil {
				return fmt.Errorf("creating models: %w", err)
			}

			if metricsPort > 0 {
				metricsServer := startMigrationMetricsServer(metricsPort, m.Registry())
				defer func() {
					shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					if shErr := metricsServer.Shutdown(shutdownCtx); shErr != nil {
						log.Ctx(ctx).Warnf("error shutting down metrics server: %v", shErr)
					}
				}()
			}

			protocols := protocolRun{dbPool: dbPool, models: models, metrics: m, networkPassphrase: networkPassphrase, rpcURL: rpcURL}
			backendConfig := ingest.Configs{
				LedgerBackendType: ingest.LedgerBackendType(ledgerBackendType),
				Datastore:         datastore,
				NetworkPassphrase: networkPassphrase,
				RPCURL:            rpcURL,
				GetLedgersLimit:   getLedgersLimit,
			}
			if len(names.currentStateProtocols) > 0 {
				return runCurrentState(ctx, currentStateRun{
					protocolRun:   protocols,
					protocolIDs:   names.currentStateProtocols,
					startLedger:   startLedger,
					windowSize:    windowSize,
					redo:          redo,
					ledgerBackend: backendConfig,
				})
			}
			// Running a protocol's history turns the protocol on, which starts with
			// classifying its contracts. A redo classifies them again.
			if err = ensureClassified(ctx, protocols, names.historyProtocols, redo); err != nil {
				return err
			}

			pool := pond.NewPool(runtime.GOMAXPROCS(0))
			defer pool.StopAndWait()

			// The workers read at the same time, so they share the configured buffer and
			// download workers instead of each taking all of it.
			workerBackendConfig := backendConfig
			workerBackendConfig.Datastore = datastore.SplitAcross(workers)

			runner := &datamigrations.Runner{
				Deps: datamigrations.Deps{
					Models:            models,
					NetworkPassphrase: networkPassphrase,
					Pool:              pool,
				},
				BackendFactory: func(ctx context.Context) (ledgerbackend.LedgerBackend, error) {
					backend, err := ingest.NewLedgerBackend(ctx, workerBackendConfig)
					if err != nil {
						return nil, fmt.Errorf("creating ledger backend: %w", err)
					}
					return backend, nil
				},
				Metrics: m.DataMigration,
				Workers: workers,
				Redo:    redo,
			}
			if err := runner.Run(ctx, names.walk...); err != nil {
				return fmt.Errorf("running data migration %s: %w", strings.Join(names.walk, ", "), err)
			}
			return nil
		},
	}

	if err := cfgOpts.Init(cmd); err != nil {
		log.Fatalf("Error initializing a config option: %s", err.Error())
	}
	cmd.Flags().IntVar(&metricsPort, "metrics-port", 0, "Port to expose Prometheus /metrics on. 0 disables (default).")
	cmd.Flags().BoolVar(&redo, "redo", false, "Write the named migrations again, and classify the named protocols' contracts again (needs --rpc-url). For a protocol's history: every ledger ingested so far once it is done; a history that is not done continues from its cursor. For a protocol's current state: delete its rows and build them again from --start-ledger. Not for dated migrations.")
	cmd.Flags().Uint32Var(&startLedger, "start-ledger", 0, "Ledger to build a protocol's current state from. Required for <protocol>-current-state names and refused with the others.")
	cmd.Flags().Uint32Var(&windowSize, "window-size", 100, "Ledgers a current-state run commits together (0 or 1 commits every ledger). Only for <protocol>-current-state names; refused with the others.")

	return cmd
}

func (c *dataMigrateCmd) statusCommand() *cobra.Command {
	var databaseURL string

	cfgOpts := config.ConfigOptions{
		utils.DatabaseURLOption(&databaseURL),
	}

	cmd := &cobra.Command{
		Use:   "status",
		Short: "Show every migration this binary knows, its progress and the command that runs it",
		Args:  cobra.NoArgs,
		PersistentPreRunE: func(_ *cobra.Command, _ []string) error {
			if err := cfgOpts.RequireE(); err != nil {
				return fmt.Errorf("requiring values of config options: %w", err)
			}
			if err := cfgOpts.SetValues(); err != nil {
				return fmt.Errorf("setting values of config options: %w", err)
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx := cmd.Context()

			dbPool, err := db.OpenDBConnectionPool(ctx, databaseURL)
			if err != nil {
				return fmt.Errorf("opening database connection: %w", err)
			}
			defer dbPool.Close()

			models, err := data.NewModels(dbPool, metrics.NewMetrics(prometheus.NewRegistry()).DB)
			if err != nil {
				return fmt.Errorf("creating models: %w", err)
			}
			rows, err := models.DataMigrations.List(ctx)
			if err != nil {
				return fmt.Errorf("listing data migrations: %w", err)
			}
			floor, err := models.IngestStore.Get(ctx, data.OldestLedgerCursorName)
			if err != nil {
				return fmt.Errorf("reading oldest ingested ledger: %w", err)
			}

			recorded := make(map[string]data.DataMigration, len(rows))
			for _, row := range rows {
				recorded[row.Name] = row
			}

			lines := []string{"NAME\tSTATUS\tBOUNDARY\tCURSOR\tFLOOR\tSTARTED\tFINISHED\tLAST ERROR\tTO RUN"}
			for _, m := range knownDataMigrations() {
				row, ok := recorded[m.Name()]
				if !ok {
					// A dated migration is recorded by the live ingester. One that is
					// turned on by running it has no row until its first run.
					status := "not recorded"
					toRun := "restart the live ingester on this release"
					if datamigrations.IsOnRequest(m.Name()) {
						status, toRun = "off", "data-migrate run "+m.Name()
					}
					lines = append(lines, fmt.Sprintf("%s\t%s\t-\t-\t%d\t-\t-\t-\t%s", m.Name(), status, floor, toRun))
					continue
				}
				if row.BoundaryLedger == 0 {
					lines = append(lines, fmt.Sprintf("%s\twaiting for the live ingester\t-\t-\t%d\t-\t-\t-\tdata-migrate run %s", m.Name(), floor, m.Name()))
					continue
				}
				lastError := "-"
				if row.LastError != nil {
					lastError = *row.LastError
				}
				toRun := "-"
				if row.Status != data.DataMigrationDone {
					toRun = "data-migrate run " + row.Name
				}
				lines = append(lines, fmt.Sprintf("%s\t%s\t%d\t%d\t%d\t%s\t%s\t%s\t%s",
					row.Name, row.Status, row.BoundaryLedger, row.CursorLedger, floor,
					formatOptionalTime(row.StartedAt), formatOptionalTime(row.FinishedAt), lastError, toRun))
			}

			// A protocol's current state keeps its status in the protocols table and its
			// cursor in ingest_store, where live ingestion takes the cursor over.
			protocolIDs := services.GetAllProcessorIDs()
			protocols, err := models.Protocols.GetByIDs(ctx, protocolIDs)
			if err != nil {
				return fmt.Errorf("reading protocols: %w", err)
			}
			currentState := make(map[string]string, len(protocols))
			for _, p := range protocols {
				currentState[p.ID] = p.CurrentStateMigrationStatus
			}
			for _, protocolID := range protocolIDs {
				name := services.ProtocolCurrentStateMigrationName(protocolID)
				status, lastError, toRun := currentStateStatus(currentState[protocolID], name)
				cursor := "-"
				if status != "off" {
					value, cursorErr := models.IngestStore.Get(ctx, ingestutils.ProtocolCurrentStateCursorName(protocolID))
					if cursorErr != nil {
						return fmt.Errorf("reading the cursor of %s: %w", name, cursorErr)
					}
					cursor = fmt.Sprint(value)
				}
				lines = append(lines, fmt.Sprintf("%s\t%s\t-\t%s\t-\t-\t-\t%s\t%s", name, status, cursor, lastError, toRun))
			}

			w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 0, 2, ' ', 0)
			for _, line := range lines {
				if _, err := fmt.Fprintln(w, line); err != nil {
					return fmt.Errorf("writing status: %w", err)
				}
			}
			if err := w.Flush(); err != nil {
				return fmt.Errorf("writing status: %w", err)
			}
			return nil
		},
	}

	if err := cfgOpts.Init(cmd); err != nil {
		log.Fatalf("Error initializing a config option: %s", err.Error())
	}

	return cmd
}

// validateDataMigrateWorkers checks --data-migration-workers against the run's database
// pool, which has db.DefaultMaxConns connections: one writer per worker plus the
// connections the run holds besides its workers. A worker beyond that waits for a
// connection and only adds a reader on the ledger source.
func validateDataMigrateWorkers(workers int) error {
	if workers < 1 {
		return fmt.Errorf("--data-migration-workers must be at least 1, got %d", workers)
	}
	if maxWorkers := int(db.DefaultMaxConns) - datamigrations.ConnsBesidesWorkers; workers > maxWorkers {
		return fmt.Errorf("--data-migration-workers must be at most %d: the run's database pool has %d connections, one per worker plus %d the run holds, got %d",
			maxWorkers, db.DefaultMaxConns, datamigrations.ConnsBesidesWorkers, workers)
	}
	return nil
}

// formatOptionalTime renders t in RFC 3339, or "-" when it is unset.
func formatOptionalTime(t *time.Time) string {
	if t == nil {
		return "-"
	}
	return t.UTC().Format(time.RFC3339)
}

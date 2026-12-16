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

// knownDataMigrations lists every migration name the binary knows: the release migrations,
// then the ones that are turned on by running them.
func knownDataMigrations() []datamigrations.Migration {
	return append(append([]datamigrations.Migration{}, datamigrations.All...), datamigrations.OnRequest()...)
}

type dataMigrateCmd struct{}

func (c *dataMigrateCmd) Command() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "data-migrate",
		Short: "Run data migrations and show their status",
		Long: "A data migration changes data that is already in the database.\n" +
			"There are two groups of data migrations:\n" +
			"  - Release migrations come with a release. Each deployment runs them one time after the upgrade.\n" +
			"  - Protocol migrations turn on a protocol. Run them only if you want that protocol.\n" +
			"\n" +
			"Run `data-migrate status` to see each migration and the command for it.\n" +
			"Run `data-migrate run <name>` to run a migration. Nothing runs if you do not name it.",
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
			Usage: fmt.Sprintf("The number of workers that write history at the same time, from 1 to %d. Each worker adds one reader on the ledger source and one writer on the database. A <protocol>-current-state run does not use workers.",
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
		Short: "Run the data migrations that you name",
		Long: "This command runs the data migrations that you name. Live ingestion and the API continue during the run.\n" +
			"Run `data-migrate status` to see each migration and the command for it.\n" +
			"\n" +
			"Release migrations:\n" +
			"  Run them after an upgrade. Give their names, for example 2026-11-10-transactions-memo.\n" +
			"  You can give many names in one command.\n" +
			"\n" +
			"Protocol migrations:\n" +
			"  Run them only to turn on a protocol. Each protocol has two:\n" +
			"    <protocol>-history                               the history of the protocol\n" +
			"    <protocol>-current-state --start-ledger <LEDGER> the current state of the protocol\n" +
			"  Run the two in separate commands. The two commands can run at the same time.\n" +
			"  The first run for a protocol finds the contracts of the protocol, so --rpc-url is necessary.\n" +
			"  A run with --redo finds the contracts again, so --rpc-url is necessary for it too.\n" +
			"\n" +
			"If a run stops, start the same command again. The run continues from where it stopped.",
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
	cmd.Flags().IntVar(&metricsPort, "metrics-port", 0, "The port for the Prometheus /metrics endpoint. 0 is the default and turns off the endpoint.")
	cmd.Flags().BoolVar(&redo, "redo", false, "Write the named protocol migrations again. The run first finds the contracts of each protocol again, so --rpc-url is necessary. For a <protocol>-history that is done, the run writes all ledgers again. For a <protocol>-history that is not done, the run continues from where it stopped. For a <protocol>-current-state, the run deletes the current state and builds it again from --start-ledger. You cannot use --redo with release migrations.")
	cmd.Flags().Uint32Var(&startLedger, "start-ledger", 0, "The ledger from which a <protocol>-current-state run builds the current state. It is necessary for <protocol>-current-state names. You cannot use it with other names.")
	cmd.Flags().Uint32Var(&windowSize, "window-size", 100, "The number of ledgers that a <protocol>-current-state run commits in one transaction. 0 and 1 commit each ledger in its own transaction. You cannot use it with other names.")

	return cmd
}

func (c *dataMigrateCmd) statusCommand() *cobra.Command {
	var databaseURL string

	cfgOpts := config.ConfigOptions{
		utils.DatabaseURLOption(&databaseURL),
	}

	cmd := &cobra.Command{
		Use:   "status",
		Short: "Show each data migration, its status, and the command to run for it",
		Long: "This command shows each data migration that this release knows. One line is one migration.\n" +
			"For a migration that is not done, the TO RUN column shows what to do.",
		Args: cobra.NoArgs,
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
					// A release migration is recorded by the live ingester. One that is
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

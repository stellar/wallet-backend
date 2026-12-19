# Data migrations

For an operator upgrading to a release that changes what wallet-backend writes for history rows. After it, rows ingested by an earlier release hold the same values the release writes for new ledgers.

## Contents

- [What a data migration is](#what-a-data-migration-is)
- [Which command fixes which data](#which-command-fixes-which-data)
- [Order of operations](#order-of-operations)
- [data-migrate run](#data-migrate-run)
- [Protecting live ingestion](#protecting-live-ingestion)
- [data-migrate status](#data-migrate-status)
- [Monitoring](#monitoring)
- [Resuming and failures](#resuming-and-failures)
- [Troubleshooting](#troubleshooting)
- [Where in the code](#where-in-the-code)

## What a data migration is

A release can add a column to a history table or correct a value the indexer wrote. Live ingestion writes the new form from the ledger it resumes at. A data migration rewrites the rows below that ledger. It re-reads each ledger from a ledger source and updates the rows in place.

| Term | Meaning |
| --- | --- |
| Boundary ledger | The first ledger the upgraded ingester writes. Rows from it on are already correct. The live ingester records it the first time it starts with a binary that knows the migration |
| Cursor | The lowest ledger rewritten so far. It starts at the boundary and walks down to `oldest_ingest_ledger` |
| Status | `pending`, `in_progress`, or `done` |

On a database that a binary bootstrapped from a checkpoint, that binary records every data migration it knows as `done`. No older rows exist to rewrite.

The data migrations this release knows:

| Name | Rewrites | Until it reaches a row |
| --- | --- | --- |
| `2026-11-10-transactions-memo` | `memo_type` and `memo` on `transactions`. See [Transaction memos](upgrading.md#transaction-memos) | `Transaction.memoType` and `Transaction.memo` are `null`, and a memo filter does not match the transaction |
| `2026-12-01-operations-successful` | `successful` on `operations`: `false` on every operation of a failed transaction. See [Operations of failed transactions](upgrading.md#operations-of-failed-transactions) | `Operation.successful` is `true` on an operation of a failed transaction whose own result code is `op_success` |

## Which command fixes which data

A data migration rewrites each ledger from that ledger alone. Data that depends on earlier ledgers needs a different command.

| Data | Fixed by |
| --- | --- |
| History rows: `transactions`, `operations`, `state_changes`, `transactions_accounts`, `operations_accounts` | `data-migrate run <name>` |
| Protocol current state that is a running total: SEP-41 balances and allowances, Blend positions, pools, and claimed totals | `protocol-migrate current-state --rebuild`. It truncates the tables, then replays from `--start-ledger`, so the API serves empty or partial data for them until it finishes. See [protocols](protocols.md#protocol-migrate-current-state) |
| Protocol state changes | `protocol-migrate history --rebuild`. It deletes the protocol's rows, then migrates again, so the API serves partial history for the protocol until it finishes. See [protocols](protocols.md#protocol-migrate-history) |
| Classic balance tables: `native_balances`, `trustline_balances`, `sac_balances`, `liquidity_pools`, `liquidity_pool_balances` | No command. These tables copy ledger entries, so a reload from a history archive checkpoint could rebuild them, but wallet-backend has no command for it |

## Order of operations

1. Apply migrations with the release binary.

   ```bash
   DATABASE_URL=<DATABASE_URL> wallet-backend migrate up
   ```

2. Stop every backfill process (`wallet-backend ingest --ingestion-mode=backfill`) that runs an earlier release, or restart it on the release binary.

   The boundary assumes that only the upgraded live ingester writes history rows. A backfill on an earlier release writes rows without the migrated values below the boundary. The walk never rewrites such rows when they land on ledgers it has already passed, or after the status is `done`, because `done` is final.

3. Restart the live ingester on the release binary. On start it records each data migration it knows, with the boundary set to `latest_ingest_ledger + 1`.

   Verify: `data-migrate status` shows the migration as `pending` with a `BOUNDARY`.

4. Run the data migration as a one-off process.

   ```bash
   DATABASE_URL=<DATABASE_URL> NETWORK_PASSPHRASE=<NETWORK_PASSPHRASE> \
     LEDGER_BACKEND_TYPE=datastore DATASTORE_BUCKET_PATH=<DATASTORE_BUCKET_PATH> \
     wallet-backend data-migrate run 2026-11-10-transactions-memo
   ```

   Verify: the process exits with status 0 and `data-migrate status` shows `done`.

   When more than one migration is `pending`, name them all in one run. See [Several migrations in one run](#several-migrations-in-one-run).

Live ingestion and the API keep running through all four steps. Rows the walk has not reached yet keep their old values. Running step 4 before step 3 fails with `data migration is not recorded yet: start the upgraded ingester first, then run it again`.

## data-migrate run

Rewrites the named migrations for every ledger below their boundaries. Pass one or more names: `data-migrate run <name> [<name>...]`. `--data-migration-workers` is the only tuning option.

| Setting | Default | Notes |
| --- | --- | --- |
| `DATABASE_URL`, `NETWORK_PASSPHRASE`, `LOG_LEVEL` | | Same as `ingest` |
| `LEDGER_BACKEND_TYPE` | `rpc` | Use `datastore` when retained history is older than the RPC retention window |
| `RPC_URL` | none | Required with `rpc` |
| `DATASTORE_*` | | Same as `ingest`. `DATASTORE_BUCKET_PATH` is required with `datastore`. See [ledger source](configuration.md#ledger-source) |
| `GET_LEDGERS_LIMIT` | `10` | RPC backend only |
| `--metrics-port` | `0` | Port for `/metrics`. `0` turns it off. No environment variable |
| `DATA_MIGRATION_WORKERS` | `1` | Workers that rewrite history at the same time, from 1 to 10. Each worker adds one reader on the ledger source and one writer on the database. The run's database pool has 12 connections: one per worker, one for the lock, and one for recompression. Raise it one step at a time and watch live ingestion. Flag: `--data-migration-workers` |

A run goes through these steps:

| Step | Behavior |
| --- | --- |
| Name check | An unknown name, or a name given twice, exits with an error before anything starts |
| Lock | Takes an advisory lock shared by all data migrations. Only one `data-migrate run` runs at a time per database, whatever names it is given. A second `run`, of any names, exits at once with `another data migration is running` |
| Done check | A named migration with status `done` logs `data migration <NAME> is already done` and is skipped. When every named migration is `done`, the run exits with status 0 |
| Source check | Reads `oldest_ingest_ledger` from the ledger source before it writes anything. If the source cannot serve it, the run exits. See [Troubleshooting](#troubleshooting) |
| Walk | Newest first, from the highest cursor among the named migrations down to `oldest_ingest_ledger`, in slices of 10,000 ledgers for each worker. The workers split a slice between them and rewrite their ledger ranges at the same time. Each worker opens its own ledger source, reads the next 1,000-ledger batch while it writes one, and writes each batch in its own transaction. Before a batch is written, its worker locks the chunks the batch falls in, so two workers never write the same chunk at the same time and workers on different chunks do not wait. After each slice it reads `oldest_ingest_ledger` again, so retention or a backfill that moves it during the run is followed |
| Commit | The cursors move once every worker of the slice has committed, so a stopped run does at most one slice again |
| Compressed chunks | Rows in compressed chunks are updated in place. A background task takes each compressed chunk once the walk has passed it, one at a time, while the walk goes on. It compresses the chunk again only if the walk wrote to it. It rebuilds that chunk's indexes after the next chunk is compressed, and the last chunk's 30 s later. A compressed chunk the walk did not write to is left as it is: one above the boundary, one below `oldest_ingest_ledger`, or one an earlier run already compressed again. Expect extra disk I/O and some temporary extra disk use while it runs |
| Finish | Sets the status of every named migration to `done` |

Live ingestion writes only ledgers from the boundary on, and the walk writes only ledgers below it. The two never write the same rows.

The run logs:

```text
data migration <NAME>: rewriting ledgers [<OLDEST>, <HIGH>] newest-first, <N> compressed chunks to check
data migration <NAME>: ledgers [<LO>, <HI>] done in <DURATION>
data migration <NAME>: done down to ledger <OLDEST>
```

With several names, `<NAME>` is the list of names, separated by commas.

### Several migrations in one run

A deployment with more than one migration `pending` can walk its history once instead of once per migration:

```bash
wallet-backend data-migrate run <name> <name>
```

| Behavior | Detail |
| --- | --- |
| One read per ledger | Each ledger is read from the ledger source once and handed to every named migration |
| Own row and cursor | Each migration keeps its own row and cursor in `data_migrations` |
| Different cursors | The walk starts at the highest cursor. A ledger is rewritten for a migration only while it is below that migration's cursor, so a migration that an earlier run took part of the way joins the walk when it reaches its cursor |
| One transaction per batch | Each batch is written for all the migrations in one transaction. If one migration's write fails, the batch is rolled back for all of them and no cursor moves |

## Protecting live ingestion

The walk writes heavily for its whole run. Scheduled TimescaleDB jobs add a short burst of writes of their own. When a burst meets the walk and autovacuum, the disk can stall and live ingestion slows for several minutes. On a test run on a mainnet-sized database, ingestion slowed for about 11 minutes, with a p99 of 4.4 to 9.8 s per ledger against a 245 ms baseline.

Pause these jobs for the length of the run:

| Job | `proc_name` | Schedule | While paused |
| --- | --- | --- | --- |
| Hash table maintenance | `transaction_hashes_maintenance` | `--tx-hash-maintenance-interval`, default `1 day`. One job per `--tx-hash-maintenance-workers` | The lookup table's cleanup and recompression wait |
| Compression policy on the migrated table | `policy_compression` | TimescaleDB's own schedule, or `--compression-schedule-interval` | The newest closed chunk stays uncompressed |

| When | Do |
| --- | --- |
| Before the run | Run the statement below |
| After any ingester restart during the run | Run it again. The live ingester sets `transaction_hashes_maintenance` back to scheduled when it starts. It leaves the compression policy as it is |
| After the run | Run it with `scheduled => true` |

```sql
SELECT alter_job(job_id, scheduled => false)
FROM timescaledb_information.jobs
WHERE proc_name = 'transaction_hashes_maintenance'
   OR (proc_name = 'policy_compression' AND hypertable_name IN ('transactions', 'operations'));
```

`hypertable_name` lists the tables the run writes: `2026-11-10-transactions-memo` writes `transactions`, and `2026-12-01-operations-successful` writes `operations`. Keep only the tables of the migrations you run. This advice follows from the timeline of one observed slowdown. It was not tested in a second run.

### Workers

Live ingestion duration per ledger (`wallet_ingestion_duration_seconds`), measured on a mainnet-sized database with 1-day chunks:

| `--data-migration-workers` | Median | p99 |
| --- | --- | --- |
| No migration | 94 ms | 245 ms |
| 1 | about 113 ms | about 355 ms |
| 2 | about 160 ms | about 500 ms |

Start at 1. Raise it one step at a time.

The workers share `DATASTORE_BUFFER_SIZE` and `DATASTORE_NUM_WORKERS`: each worker gets the total divided by the worker count. Memory follows the ledger files each worker holds. On a mainnet-sized database, 4 workers that each held 60 files used up to 6.5 GiB, and 4 workers that each held 150 files reached 18 GiB and ran out of memory in a 20 GiB container.

### When to stop

| Metric on the live ingester | Stop when |
| --- | --- |
| `wallet_ingestion_lag_ledgers` | It keeps growing |
| `wallet_ingestion_duration_seconds` | Its p99 stays far above the baseline |

Stop the `data-migrate run` process. A later run continues from the cursor. See [Resuming and failures](#resuming-and-failures).

### Chunk interval

The ingester's `--chunk-interval` (default `1 day`) applies to future chunks only, so one database can hold chunks of different sizes. The run handles any size. The measurements above and these fixed limits of the run come from 1-day chunks:

| Limit | Value |
| --- | --- |
| Recompression backlog | 4 × `--data-migration-workers` chunks. A full backlog holds the walk until a chunk is recompressed |
| Lock wait for an index rebuild | 5 s |

With a larger interval, expect longer recompression bursts and more temporary disk use. Start with `--data-migration-workers 1`. Other intervals were not tested.

## data-migrate status

Prints one line per data migration the binary knows. It takes only `DATABASE_URL`.

```bash
DATABASE_URL=<DATABASE_URL> wallet-backend data-migrate status
```

```text
NAME                          STATUS       BOUNDARY    CURSOR    FLOOR     STARTED                 FINISHED  LAST ERROR
2026-11-10-transactions-memo  in_progress  <BOUNDARY>  <CURSOR>  <FLOOR>   <YYYY-MM-DDTHH:MM:SSZ>  -         -
```

| Column | Meaning |
| --- | --- |
| `NAME` | The migration name, as passed to `run` |
| `STATUS` | `not recorded` until the upgraded live ingester starts, then `pending`, `in_progress`, or `done` |
| `BOUNDARY` | First ledger the upgraded ingester wrote |
| `CURSOR` | Lowest ledger rewritten so far. `CURSOR` minus `FLOOR` is the ledgers left |
| `FLOOR` | Current `oldest_ingest_ledger`, where the walk ends |
| `STARTED` | When the first `run` started, in UTC. A resumed run keeps it |
| `FINISHED` | When the status became `done`, in UTC |
| `LAST ERROR` | Why the last run failed. A run stopped by SIGTERM or an interrupt does not set it. A new run clears it |

`-` marks an empty value. The status is for operators only. Nothing else in wallet-backend reads it, and the API serves rows whatever it says.

## Monitoring

Start the run with `--metrics-port <PORT>` and scrape `http://<HOST>:<PORT>/metrics`.

| Metric | Labels | Meaning |
| --- | --- | --- |
| `wallet_data_migration_cursor` | `name` | Lowest ledger rewritten. It falls toward `wallet_ingestion_oldest_ledger` |
| `wallet_data_migration_errors_total` | `name` | Failed slice attempts |

Without metrics, follow the log or run `data-migrate status`.

## Resuming and failures

Each slice is tried 3 times, 10 seconds apart. Each failed attempt logs `data migration <NAME>: ledgers [<LO>, <HI>], attempt <N> of 3: <ERROR>`. After the third failure the run stores the error in `last_error` of every migration it was walking and exits with a non-zero status. The status stays `in_progress`. Any other error that stops a run, such as a failed source check or a failed recompression, is stored the same way. A run that cannot take the lock, or finds the migration not recorded yet, exits without storing an error.

To resume, fix the cause and run the same command again. The run starts from the highest cursor among the named migrations. When one migration of a several-name run keeps failing, run the others alone, each by its own name, until the cause is fixed. A run stopped by SIGTERM or a crash resumes the same way and redoes at most one slice. Rewriting a ledger twice gives the same rows.

`done` is final. Running a `done` migration again does nothing. When a later release fixes the same data again, it ships a migration with a new name.

## Troubleshooting

| Message | Cause | Fix |
| --- | --- | --- |
| `data migration is not recorded yet: start the upgraded ingester first, then run it again` | The live ingester has not started on the release binary | Start it, check `data-migrate status` shows `pending`, then run again |
| `another data migration is running` | Another `data-migrate run` holds the lock | Wait for it, or stop it and run again |
| `unknown data migration "<NAME>", known: <NAMES>` | A typo, or a binary older than the migration | Use a name from `data-migrate status` |
| `data migration "<NAME>" is named twice` | The same name appears twice on the command line | Pass each name once |
| `the ledger backend cannot serve the oldest ingested ledger <N> (history older than the RPC retention window needs --ledger-backend-type=datastore)` | The ledger is outside the RPC retention window | Run with `LEDGER_BACKEND_TYPE=datastore` and `DATASTORE_BUCKET_PATH` set |
| `ledgers [<LO>, <HI>] failed 3 times: <ERROR>` | `<ERROR>` names the cause, often the ledger source | Fix the cause and run again |
| `interrupted at ledgers [<LO>, <HI>]` | The process got SIGTERM or an interrupt | Run again |
| `--rpc-url is required when --ledger-backend-type=rpc` | `RPC_URL` is not set | Set it, or use the `datastore` backend |
| `data migration: reindexing chunk <CHUNK>: rebuilding indexes: <ERROR>; its indexes keep their grown size`, or no message | The index rebuild after recompression lost its 5 s lock wait, or overlapped an older open snapshot, or the run stopped after it compressed the chunk again but before the rebuild. A later run does not rebuild that chunk. Each leaves the chunk's indexes large. Only the lock case is logged | Find the chunks with the query below and run `REINDEX TABLE <CHUNK>` on each. It briefly blocks queries on that chunk |

A chunk whose index size is far above the others of its table is one to rebuild. Keep only the tables of the migrations that ran. On a test run on a mainnet-sized database, 4 of 1,001 chunks were left at 145 to 216 MB each.

```sql
SELECT hypertable_name,
       format('%I.%I', chunk_schema, chunk_name) AS chunk,
       pg_size_pretty(pg_indexes_size(format('%I.%I', chunk_schema, chunk_name)::regclass)) AS index_size
FROM timescaledb_information.chunks
WHERE hypertable_name IN ('transactions', 'operations') AND is_compressed
ORDER BY pg_indexes_size(format('%I.%I', chunk_schema, chunk_name)::regclass) DESC
LIMIT 20;
```

## Where in the code

| Path | Role |
| --- | --- |
| `cmd/data_migrate.go` | `data-migrate run` and `data-migrate status` options and output |
| `internal/datamigrations/runner.go` | Lock, source check, shared walk, retries, recompression |
| `internal/datamigrations/migration.go` | `Migration` interface and the list of known migrations |
| `internal/datamigrations/transactions_memo.go` | `2026-11-10-transactions-memo` |
| `internal/datamigrations/operations_successful.go` | `2026-12-01-operations-successful` |
| `internal/data/data_migrations.go` | `data_migrations` reads and writes |
| `internal/services/ingest_live.go` | Records each migration's boundary on start |
| `internal/metrics/data_migration.go` | Data migration metrics |

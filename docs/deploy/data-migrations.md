# Data migrations

For an operator upgrading to a release that changes what wallet-backend writes for history rows, or turning on a protocol. After it, rows ingested by an earlier release hold the same values the release writes for new ledgers, and a protocol's history and current state cover the ledgers already in the database.

## Contents

- [What a data migration is](#what-a-data-migration-is)
- [Which command fixes which data](#which-command-fixes-which-data)
- [Order of operations](#order-of-operations)
- [Turning on a protocol](#turning-on-a-protocol)
  - [Protocol history](#protocol-history)
  - [Protocol current state](#protocol-current-state)
- [data-migrate run](#data-migrate-run)
  - [Several migrations in one run](#several-migrations-in-one-run)
  - [Writing a protocol again with --redo](#writing-a-protocol-again-with---redo)
- [The lock](#the-lock)
- [Protecting live ingestion](#protecting-live-ingestion)
- [data-migrate status](#data-migrate-status)
- [Monitoring](#monitoring)
- [Resuming and failures](#resuming-and-failures)
- [Upgrading from protocol-migrate and protocol-setup](#upgrading-from-protocol-migrate-and-protocol-setup)
- [Troubleshooting](#troubleshooting)
- [Where in the code](#where-in-the-code)

## What a data migration is

A release can add a column to a history table or correct a value the indexer wrote. Live ingestion writes the new form from the ledger it resumes at. A data migration rewrites the rows below that ledger. It re-reads each ledger from a ledger source and updates the rows in place.

| Term | Meaning |
| --- | --- |
| Boundary ledger | The first ledger the live ingester writes in the new form. Rows from it on are already correct |
| Cursor | The lowest ledger rewritten so far. It starts at the boundary and goes down to `oldest_ingest_ledger` |
| Status | `pending`, `in_progress`, or `done` |

There are three kinds of data migration. All of them run with `data-migrate run <name>`.

| Kind | Names | Turned on by | Writes |
| --- | --- | --- | --- |
| Dated | `2026-11-10-transactions-memo`, `2026-12-01-operations-successful` | The live ingester, the first time it starts with a binary that knows the migration. It records the boundary | The ledgers below the boundary, newest first |
| Protocol history | `<protocol>-history`: `sep41-history`, `blend-history` | Running it. See [Protocol history](#protocol-history) | The protocol's `state_changes` rows for the ledgers below the boundary, newest first |
| Protocol current state | `<protocol>-current-state`: `sep41-current-state`, `blend-current-state` | Running it. See [Protocol current state](#protocol-current-state) | The protocol's current-state tables, oldest first from `--start-ledger`, until the live ingester takes over |

On a database that a binary bootstrapped from a checkpoint, that binary records every dated migration it knows as `done`. No older rows exist to rewrite.

The dated migrations this release knows:

| Name | Rewrites | Until it reaches a row |
| --- | --- | --- |
| `2026-11-10-transactions-memo` | `memo_type` and `memo` on `transactions`. See [Transaction memos](upgrading.md#transaction-memos) | `Transaction.memoType` and `Transaction.memo` are `null`, and a memo filter does not match the transaction |
| `2026-12-01-operations-successful` | `successful` on `operations`: `false` on every operation of a failed transaction. See [Operations of failed transactions](upgrading.md#operations-of-failed-transactions) | `Operation.successful` is `true` on an operation of a failed transaction whose own result code is `op_success` |

## Which command fixes which data

A dated migration and a protocol's history rewrite each ledger from that ledger alone. Data that depends on earlier ledgers needs a different run.

| Data | Fixed by |
| --- | --- |
| History rows: `transactions`, `operations`, `state_changes`, `transactions_accounts`, `operations_accounts` | `data-migrate run <name>` with a dated name |
| A protocol's state changes | `data-migrate run <protocol>-history --redo`. Each batch deletes the protocol's rows for its ledgers and writes them again in one transaction, so a query never sees the batch's ledgers empty. See [Writing a protocol again with --redo](#writing-a-protocol-again-with---redo) |
| A protocol's current state, which is a running total: SEP-41 balances and allowances, Blend positions, pools, and claimed totals | `data-migrate run <protocol>-current-state --redo --start-ledger <LEDGER>`. It truncates the tables, then builds them again from `--start-ledger`, so the API serves empty or partial data for them until it finishes |
| Classic balance tables: `native_balances`, `trustline_balances`, `sac_balances`, `liquidity_pools`, `liquidity_pool_balances` | No command. These tables copy ledger entries, so a reload from a history archive checkpoint could rebuild them, but wallet-backend has no command for it |

## Order of operations

For a release that ships a dated migration.

1. Apply migrations with the release binary.

   ```bash
   DATABASE_URL=<DATABASE_URL> wallet-backend migrate up
   ```

2. Stop every backfill process (`wallet-backend ingest --ingestion-mode=backfill`) that runs an earlier release, or restart it on the release binary.

   The boundary assumes that only the upgraded live ingester writes history rows. A backfill on an earlier release writes rows without the migrated values below the boundary. The run never rewrites such rows when they land on ledgers it has already passed, or after the status is `done`, because `done` is final.

3. Restart the live ingester on the release binary. On start it records each dated migration it knows, with the boundary set to `latest_ingest_ledger + 1`.

   Verify: `data-migrate status` shows the migration as `pending` with a `BOUNDARY`.

4. Run the data migration as a one-off process.

   ```bash
   DATABASE_URL=<DATABASE_URL> NETWORK_PASSPHRASE=<NETWORK_PASSPHRASE> \
     LEDGER_BACKEND_TYPE=datastore DATASTORE_BUCKET_PATH=<DATASTORE_BUCKET_PATH> \
     wallet-backend data-migrate run 2026-11-10-transactions-memo
   ```

   Verify: the process exits with status 0 and `data-migrate status` shows `done`.

   When more than one migration is `pending`, name them all in one run. See [Several migrations in one run](#several-migrations-in-one-run).

Live ingestion and the API keep running through all four steps. Rows the run has not reached yet keep their old values. Running step 4 before step 3 fails with `data migration is not recorded yet: start the upgraded ingester first, then run it again`.

## Turning on a protocol

A protocol is a family of Soroban contracts that wallet-backend decodes into rows. This release knows `SEP41` and `BLEND`. See [protocols](protocols.md). Live ingestion writes nothing for a protocol until it is turned on. A protocol has two migrations, and each turns on its own part:

| Migration | Turns on | Live ingester needed |
| --- | --- | --- |
| `<protocol>-history` | The protocol's rows in `state_changes` | Yes. It sets the boundary |
| `<protocol>-current-state` | The protocol's current-state tables, such as `sep41_balances` | Yes. It takes over the cursor at the tip |

Run them as two commands. They can run at the same time. Naming both kinds in one command fails with `a protocol's current state runs on its own: run <names> in one command and <names> in another (the two can run at the same time)`.

```bash
DATABASE_URL=<DATABASE_URL> NETWORK_PASSPHRASE=<NETWORK_PASSPHRASE> RPC_URL=<RPC_URL> \
  LEDGER_BACKEND_TYPE=datastore DATASTORE_BUCKET_PATH=<DATASTORE_BUCKET_PATH> \
  wallet-backend data-migrate run sep41-history

DATABASE_URL=<DATABASE_URL> NETWORK_PASSPHRASE=<NETWORK_PASSPHRASE> RPC_URL=<RPC_URL> \
  LEDGER_BACKEND_TYPE=datastore DATASTORE_BUCKET_PATH=<DATASTORE_BUCKET_PATH> \
  wallet-backend data-migrate run sep41-current-state --start-ledger <LEDGER>
```

Before either migration starts, the first run for a protocol classifies the protocol's contracts. It reads the WASM hashes that `protocol_wasms` holds without a protocol, fetches their bytecode from `RPC_URL` with `getLedgerEntries`, and runs the protocol's validator over them. Hashes the RPC cannot return, because their entries expired or were evicted, are skipped. The run logs `classifying the contracts of <ID>` and then `Protocol setup completed successfully for protocols: [<ID>]`. Classification needs `RPC_URL`, also with the `datastore` backend. Once `classification_status` is `success`, later runs skip this step. Live ingestion classifies contracts deployed after it starts on a binary that knows the protocol.

### Protocol history

1. The run records a request for the migration. `data-migrate status` shows it as `waiting for the live ingester`. The run takes the lock only after the boundary is set, so a backfill or another run can go while it waits.
2. The live ingester gives the migration its boundary: the next ledger it writes. It looks for requests when it starts and after each batch of ledgers it writes, so the wait is one batch, usually one ledger. A run that names several history migrations records all their requests first and waits once. The run checks for the boundary every second and logs `data migration <NAME>: waiting for the live ingester to set its boundary ledger (it does so when it starts and after each batch of ledgers it writes)` while it waits.
3. From the boundary on, the live ingester writes the protocol's history rows itself.
4. The run writes the ledgers below the boundary, newest first, down to `oldest_ingest_ledger`. It goes through the same steps as a dated migration: lock, source check, workers, retries and recompression. For each batch it deletes the protocol's rows for those ledgers and inserts the rows it extracted, in one transaction.

A history migration can share a run with dated migrations and other protocols' history. See [Several migrations in one run](#several-migrations-in-one-run).

Once a protocol's history has a boundary, a backfill writes that protocol's history rows for the ledgers it ingests. A backfill that lowers `oldest_ingest_ledger` after the migration is `done` needs no second run.

### Protocol current state

Current-state values are running totals, so a current-state run starts from a ledger and goes forward:

1. The run takes a lock for each protocol it builds, marks the protocol `in_progress`, and creates the protocol's cursor at `--start-ledger - 1`. The live ingester sees the cursor after the next batch of ledgers it writes and logs `protocol <ID> current-state cursor initialized; production enabled`.
2. It reads each ledger once for all the protocols it was given, and commits every `--window-size` ledgers.
3. Near the tip it waits for live ingestion and logs `migration gated on live ingestion's classification frontier`. With the live ingester stopped, it waits here and does not finish.
4. When the live ingester takes over the cursor, the run logs `Protocol <ID>: CAS failed at window [<A>,<B>], handoff to live ingestion detected`, then `current state migration completed successfully for protocols: [<ID>]`, and marks the protocol `done`.

Pick a start ledger at or before the first ledger in which any of the protocol's contracts changed state. A later start gives wrong totals. The ledger source must serve that ledger, which usually means `LEDGER_BACKEND_TYPE=datastore`. `--start-ledger` is used only when the cursor does not exist yet, and by `--redo`.

Several current-state names can share one run, for example `data-migrate run sep41-current-state blend-current-state --start-ledger <LEDGER>`. Each ledger is then read once for all of them.

Without `RPC_URL`, a current-state run on the `datastore` backend works once the protocol is classified. It goes without contract metadata and the chain-tip gauge.

## data-migrate run

Runs the named migrations: `data-migrate run <name> [<name>...]`. `data-migrate status` lists every name.

| Setting | Default | Notes |
| --- | --- | --- |
| `DATABASE_URL`, `NETWORK_PASSPHRASE`, `LOG_LEVEL` | | Same as `ingest` |
| `LEDGER_BACKEND_TYPE` | `rpc` | Use `datastore` when retained history is older than the RPC retention window |
| `RPC_URL` | none | Required with `rpc`. Also required for the first run for a protocol, which classifies its contracts |
| `DATASTORE_*` | | Same as `ingest`. `DATASTORE_BUCKET_PATH` is required with `datastore`. See [ledger source](configuration.md#ledger-source) |
| `GET_LEDGERS_LIMIT` | `10` | RPC backend only |
| `--metrics-port` | `0` | Port for `/metrics`. `0` turns it off. No environment variable |
| `DATA_MIGRATION_WORKERS` | `1` | Dated and history migrations only. Workers that rewrite history at the same time, from 1 to 10. Each worker adds one reader on the ledger source and one writer on the database. The run's database pool has 12 connections: one per worker, one for the lock, and one for recompression. Raise it one step at a time and watch live ingestion. Flag: `--data-migration-workers` |
| `--redo` | `false` | Protocol migrations only. See [Writing a protocol again with --redo](#writing-a-protocol-again-with---redo). No environment variable |
| `--start-ledger` | none | Required for `<protocol>-current-state` names, above 0. Not used by the others. No environment variable |
| `--window-size` | `100` | Current-state names only. Ledgers per commit. `0` or `1` commits every ledger. No environment variable |

A run of dated and history migrations goes through these steps:

| Step | Behavior |
| --- | --- |
| Name check | An unknown name, or a name given twice, exits with an error before anything starts |
| Lock | Takes the lock shared with every such run and every backfill. See [The lock](#the-lock) |
| Boundary | A dated migration must be recorded by the live ingester. A protocol's history waits for its boundary. See [Protocol history](#protocol-history) |
| Done check | A named migration with status `done` logs `data migration <NAME> is already done` and is skipped. When every named migration is `done`, the run exits with status 0 |
| Source check | Reads `oldest_ingest_ledger` from the ledger source before it writes anything. If the source cannot serve it, the run exits. See [Troubleshooting](#troubleshooting) |
| Rewrite | Newest first, from the highest cursor among the named migrations down to `oldest_ingest_ledger`, in slices of 10,000 ledgers for each worker. The workers split a slice between them and rewrite their ledger ranges at the same time. Each worker opens its own ledger source, reads the next 1,000-ledger batch while it writes one, and writes each batch in its own transaction. Before a batch is written, its worker locks the chunks the batch falls in, so two workers never write the same chunk at the same time and workers on different chunks do not wait. After each slice it reads `oldest_ingest_ledger` again, so retention or a backfill that moves it during the run is followed |
| Commit | The cursors move once every worker of the slice has committed, so a stopped run does at most one slice again |
| Compressed chunks | Rows in compressed chunks are updated in place. A background task takes each compressed chunk once the run has passed it, one at a time, while the run goes on. It compresses the chunk again only if the run wrote to it. It rebuilds that chunk's indexes after the next chunk is compressed, and the last chunk's 30 s later. A compressed chunk the run did not write to is left as it is: one above the boundary, one below `oldest_ingest_ledger`, or one an earlier run already compressed again. Expect extra disk I/O and some temporary extra disk use while it runs |
| Finish | Sets the status of every named migration to `done` |

Live ingestion writes only ledgers from the boundary on, and the run writes only ledgers below it. The two never write the same rows.

The run logs:

```text
data migration <NAME>: rewriting ledgers [<OLDEST>, <HIGH>] newest-first, <N> compressed chunks to check
data migration <NAME>: ledgers [<LO>, <HI>] done in <DURATION>
data migration <NAME>: done down to ledger <OLDEST>
```

With several names, `<NAME>` is the list of names, separated by commas.

A current-state run follows the steps in [Protocol current state](#protocol-current-state). It does not take the shared lock, and `--data-migration-workers` does not apply to it.

### Several migrations in one run

Dated migrations and protocols' history can share a run, so history is read once instead of once per migration:

```bash
wallet-backend data-migrate run 2026-12-01-operations-successful sep41-history blend-history
```

| Behavior | Detail |
| --- | --- |
| One read per ledger | Each ledger is read from the ledger source once and handed to every named migration |
| Own row and cursor | Each migration keeps its own row and cursor in `data_migrations` |
| Different cursors | The run starts at the highest cursor. A ledger is rewritten for a migration only while it is below that migration's cursor, so a migration that an earlier run took part of the way joins when the run reaches its cursor |
| One transaction per batch | Each batch is written for all the migrations in one transaction. If one migration's write fails, the batch is rolled back for all of them and no cursor moves |

Current-state names run in a command of their own. See [Turning on a protocol](#turning-on-a-protocol).

### Writing a protocol again with --redo

`--redo` writes a protocol migration again, also when it is `done`. Use it when a release fixes how a protocol's rows are derived, or when a protocol's rows are wrong.

| Name | What `--redo` does |
| --- | --- |
| `<protocol>-history` | Sets the cursor above `latest_ingest_ledger` and the status to `pending`, then writes every ledger ingested so far, newest first: also the ones the live ingester wrote from the boundary on. The live ingester goes on writing the ledgers after them |
| `<protocol>-current-state` | One transaction truncates the protocol's current-state tables, resets the cursor to `--start-ledger - 1`, and resets the status. Then a normal current-state run builds them again. `contract_tokens` is kept. It refuses to start while the status is `in_progress`: find out why the last run stopped first |

The current-state truncate holds the cursor row that every live ledger transaction needs, so live ingestion stalls for every protocol until it commits. The transaction gives up after waiting 5 seconds for a table lock. Run it again if that happens. The API returns empty or partial current state for the protocol until the run reaches live ingestion.

`--redo` with a dated name fails with `data migration <NAME> cannot be redone: a correction to it is a new data migration`.

## The lock

Every run of dated and history migrations, and every backfill, takes one advisory lock. Only one of them runs at a time per database: a second one exits with `another data migration or a backfill is running`. Two backfill processes never run at the same time either. A backfill takes the lock only when it has gaps to fill. A history run that is waiting for its boundary does not hold the lock yet.

A current-state run takes a lock of its own for each protocol it builds. A second current-state run for the same protocol exits with `current-state lock for protocol "<ID>" is held: another migration or rebuild is running`. A current-state run and a run of the other kind can run at the same time.

## Protecting live ingestion

A dated or history run writes heavily for its whole length. Scheduled TimescaleDB jobs add a short burst of writes of their own. When a burst meets the run and autovacuum, the disk can stall and live ingestion slows for several minutes. On a test run on a mainnet-sized database, ingestion slowed for about 11 minutes, with a p99 of 4.4 to 9.8 s per ledger against a 245 ms baseline.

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
   OR (proc_name = 'policy_compression' AND hypertable_name IN ('transactions', 'operations', 'state_changes'));
```

`hypertable_name` lists the tables the run writes: `2026-11-10-transactions-memo` writes `transactions`, `2026-12-01-operations-successful` writes `operations`, and a protocol's history writes `state_changes`. Keep only the tables of the migrations you run. This advice follows from the timeline of one observed slowdown. It was not tested in a second run.

### Workers

Live ingestion duration per ledger (`wallet_ingestion_duration_seconds`), measured on a mainnet-sized database with 1-day chunks:

| `--data-migration-workers` | Median | p99 |
| --- | --- | --- |
| No migration | 94 ms | 245 ms |
| 1 | about 113 ms | about 355 ms |
| 2 | about 160 ms | about 500 ms |

Start at 1. Raise it one step at a time.

The workers share `DATASTORE_BUFFER_SIZE` and `DATASTORE_NUM_WORKERS`: each worker gets the total divided by the worker count. Memory follows the ledger files each worker holds. On a mainnet-sized database, 4 workers that each held 60 files used up to 6.5 GiB, and 4 workers that each held 150 files reached 18 GiB and ran out of memory in a 20 GiB container.

For a protocol's history, workers that write the same chunk take turns, and workers on different chunks do not wait. On a mainnet-sized database, one run of `2026-12-01-operations-successful` with the history of two protocols covered about 14.8 million ledgers in about 65 hours with 4 workers, and live ingestion kept its normal rate. Most of that time the run waited for the chunks it wrote to be compressed again, so more workers would not have made it faster.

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
| Recompression backlog | 4 × `--data-migration-workers` chunks. A full backlog holds the run until a chunk is recompressed |
| Lock wait for an index rebuild | 5 s |

With a larger interval, expect longer recompression bursts and more temporary disk use. Start with `--data-migration-workers 1`. Other intervals were not tested.

## data-migrate status

Prints one line for every migration the binary knows, of all three kinds. It takes only `DATABASE_URL`.

```bash
DATABASE_URL=<DATABASE_URL> wallet-backend data-migrate status
```

Example output, with placeholders for the values:

```text
NAME                              STATUS                         BOUNDARY    CURSOR    FLOOR    STARTED                 FINISHED                LAST ERROR  TO RUN
2026-11-10-transactions-memo      done                           <BOUNDARY>  <FLOOR>   <FLOOR>  <YYYY-MM-DDTHH:MM:SSZ>  <YYYY-MM-DDTHH:MM:SSZ>  -           -
2026-12-01-operations-successful  in_progress                    <BOUNDARY>  <CURSOR>  <FLOOR>  <YYYY-MM-DDTHH:MM:SSZ>  -                       -           data-migrate run 2026-12-01-operations-successful
blend-history                     off                            -           -         <FLOOR>  -                       -                       -           data-migrate run blend-history
sep41-history                     waiting for the live ingester  -           -         <FLOOR>  -                       -                       -           data-migrate run sep41-history
blend-current-state               off                            -           -         -        -                       -                       -           data-migrate run blend-current-state --start-ledger <LEDGER>
sep41-current-state               done                           -           <CURSOR>  -        -                       -                       -           -
```

| Column | Meaning |
| --- | --- |
| `NAME` | The migration name, as passed to `run` |
| `STATUS` | See the table below |
| `BOUNDARY` | First ledger the live ingester wrote in the new form. `-` for current state |
| `CURSOR` | For dated and history migrations, the lowest ledger rewritten so far: `CURSOR` minus `FLOOR` is the ledgers left. For current state, the protocol's cursor: the last ledger written |
| `FLOOR` | Current `oldest_ingest_ledger`, where a dated or history run ends |
| `STARTED` | When the first `run` started, in UTC. A resumed run keeps it |
| `FINISHED` | When the status became `done`, in UTC |
| `LAST ERROR` | Why the last run failed. A run stopped by SIGTERM or an interrupt does not set it. A new run clears it. A current-state run that stopped before it finished shows `the last run stopped before it finished` |
| `TO RUN` | The command that runs the migration, or `-` when it is `done` |

| Status | Meaning |
| --- | --- |
| `off` | A protocol migration that has never run |
| `not recorded` | A dated migration before the upgraded live ingester started. `TO RUN` says `restart the live ingester on this release` |
| `waiting for the live ingester` | A protocol's history that a run asked for, with no boundary yet |
| `pending` | Recorded, with a boundary, not started |
| `in_progress` | Started and not finished. For a current-state migration the `TO RUN` column says whether a run stopped with an error, in which case `--redo` starts over, or a run is going or was killed, in which case `--redo` is refused |
| `done` | Finished. For a dated migration this is final |

`-` marks an empty value. The status is for operators only. Nothing in the API reads it, and the API serves rows whatever it says.

## Monitoring

Start the run with `--metrics-port <PORT>` and scrape `http://<HOST>:<PORT>/metrics`.

Dated and history migrations:

| Metric | Labels | Meaning |
| --- | --- | --- |
| `wallet_data_migration_cursor` | `name` | Lowest ledger rewritten. It falls toward `wallet_ingestion_oldest_ledger` |
| `wallet_data_migration_errors_total` | `name` | Failed slice attempts |

Current state:

| Metric | Labels | Meaning |
| --- | --- | --- |
| `wallet_data_migration_current_state_current_ledger` | | Last ledger the run processed |
| `wallet_data_migration_current_state_ledgers_total` | | Ledgers processed. `rate()` gives ledgers per second |
| `wallet_data_migration_current_state_phase_duration_seconds` | `phase` | Time per phase. See [observability](observability.md#current-state-migration) |
| `wallet_data_migration_current_state_target_tip` | | RPC chain tip. `0` without `RPC_URL` |
| `wallet_data_migration_current_state_cursor` | `protocol_id` | Committed cursor |
| `wallet_data_migration_current_state_start_ledger` | `protocol_id` | Cursor when the run began. `cursor - start_ledger` is ledgers built |
| `wallet_data_migration_current_state_handoffs_total` | `protocol_id` | Handoffs to live ingestion |
| `wallet_data_migration_current_state_status` | `protocol_id` | `0` in progress, `1` done, `2` failed |

Without metrics, follow the log or run `data-migrate status`. A current-state run logs every 1,000 ledgers:

```text
Progress: processed ledger <LEDGER> | <N> ledgers in <DURATION> (<RATE> l/s) | gate-wait=<P>% fetch-wait=<P>% extract=<P>% process=<P>% flush=<P>%
```

## Resuming and failures

For dated and history migrations, each slice is tried 3 times, 10 seconds apart. Each failed attempt logs `data migration <NAME>: ledgers [<LO>, <HI>], attempt <N> of 3: <ERROR>`. After the third failure the run stores the error in `last_error` of every migration it was running and exits with a non-zero status. The status stays `in_progress`. Any other error that stops a run, such as a failed source check or a failed recompression, is stored the same way. A run that cannot take the lock, or finds the migration not recorded yet, exits without storing an error.

To resume, fix the cause and run the same command again. The run starts from the highest cursor among the named migrations. When one migration of a several-name run keeps failing, run the others alone, each by its own name, until the cause is fixed. A run stopped by SIGTERM or a crash resumes the same way and redoes at most one slice. Rewriting a ledger twice gives the same rows.

A current-state run resumes from its cursor, which moves one window at a time. A run that fails or is stopped by SIGTERM marks the protocol as stopped, and `data-migrate status` shows `the last run stopped before it finished`. Run the same command again.

`done` is final for a dated migration. Running a `done` migration again does nothing. When a later release fixes the same data again, it ships a migration with a new name. A protocol migration that is `done` runs again only with `--redo`.

## Upgrading from protocol-migrate and protocol-setup

The `protocol-setup` and `protocol-migrate` commands are removed. Change every script and job definition that calls them:

| Earlier command | Replacement |
| --- | --- |
| `protocol-setup --protocol-id SEP41` | None. The first `data-migrate run` for the protocol classifies its contracts. Set `RPC_URL` for it |
| `protocol-migrate history --protocol-id SEP41` | `data-migrate run sep41-history` |
| `protocol-migrate history --protocol-id SEP41 --rebuild` | `data-migrate run sep41-history --redo` |
| `protocol-migrate current-state --protocol-id SEP41 --start-ledger <LEDGER>` | `data-migrate run sep41-current-state --start-ledger <LEDGER>` |
| `protocol-migrate current-state --protocol-id SEP41 --start-ledger <LEDGER> --rebuild` | `data-migrate run sep41-current-state --start-ledger <LEDGER> --redo` |
| `--protocol-id SEP41,BLEND` | One name for each protocol: `data-migrate run sep41-history blend-history` |

Stop any `protocol-migrate` or `protocol-setup` process of the earlier release before the upgraded live ingester starts. When it first starts, the live ingester turns each protocol's earlier history status into a history migration:

| Earlier `history_migration_status` | `data-migrate status` shows | Do |
| --- | --- | --- |
| `success` | `<protocol>-history` as `done`, with `oldest_ingest_ledger` as its boundary | Nothing. The live ingester writes the protocol's history from here on |
| `in_progress` or `failed` | `<protocol>-history` as `pending`, with the next ledger the live ingester writes as its boundary | Run `data-migrate run <protocol>-history`. It writes every ledger below the boundary again |
| `not_started` | `<protocol>-history` as `off` | Run it when you want the protocol's history |

Current state needs nothing. Its status column and its `protocol_<ID>_current_state_cursor` are kept as they are, and `data-migrate status` shows them as `<protocol>-current-state`. The `ingest_store` key `protocol_<ID>_history_cursor` is not read. The current-state metrics are named `wallet_data_migration_current_state_*`. See [upgrading](upgrading.md#protocol-migrations-run-through-data-migrate).

## Troubleshooting

| Message | Cause | Fix |
| --- | --- | --- |
| `data migration is not recorded yet: start the upgraded ingester first, then run it again` | The live ingester has not started on the release binary | Start it, check `data-migrate status` shows `pending`, then run again |
| `another data migration or a backfill is running` | Another `data-migrate run` of dated or history migrations, or a backfill, holds the lock | Wait for it, or stop it and run again |
| `current-state lock for protocol "<ID>" is held: another migration or rebuild is running` | Another current-state run for the same protocol is active | Wait for it, or stop it |
| `unknown data migration "<NAME>", known: <NAMES>` | A typo, or a binary older than the migration | Use a name from `data-migrate status` |
| `data migration "<NAME>" is named twice` | The same name appears twice on the command line | Pass each name once |
| `a protocol's current state runs on its own: ...` | A current-state name and another kind in one command | Run them as two commands |
| `--start-ledger is required for <NAMES> and must be above 0` | A current-state name without `--start-ledger` | Set it. See [Protocol current state](#protocol-current-state) |
| `classifying the contracts of <ID> reads WASM bytecode over RPC: --rpc-url is not set` | The first run for a protocol without `RPC_URL` | Set `RPC_URL` |
| `the contracts of protocol <ID> are not classified (status <STATUS>): run this migration with --rpc-url set so its contracts can be classified` | Classification did not finish | Run again with `RPC_URL` set |
| `data migration <NAME> cannot be redone: a correction to it is a new data migration` | `--redo` with a dated name | Run without `--redo` |
| `protocol "<ID>" current state migration is marked in_progress; investigate the dead run before rebuilding` | `--redo` while a current-state run is active or died without marking itself stopped | Make sure no run for the protocol is active, then find out why the last one died |
| The current-state run sits at `migration gated on live ingestion's classification frontier` | The live ingester is stopped or behind | Start or fix live ingestion. The run cannot finish without it |
| The history run sits at `waiting for the live ingester to set its boundary ledger` | The live ingester is stopped, or runs an earlier release | Start the live ingester on the release binary |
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
WHERE hypertable_name IN ('transactions', 'operations', 'state_changes') AND is_compressed
ORDER BY pg_indexes_size(format('%I.%I', chunk_schema, chunk_name)::regclass) DESC
LIMIT 20;
```

## Where in the code

| Path | Role |
| --- | --- |
| `cmd/data_migrate.go` | `data-migrate run` and `data-migrate status` options and output |
| `cmd/data_migrate_protocols.go` | Name check, classification on the first run, current-state runs |
| `internal/datamigrations/runner.go` | Lock, boundary wait, source check, shared rewrite, retries, recompression, `--redo` for history |
| `internal/datamigrations/migration.go` | `Migration` interface and the list of known migrations |
| `internal/datamigrations/transactions_memo.go` | `2026-11-10-transactions-memo` |
| `internal/datamigrations/operations_successful.go` | `2026-12-01-operations-successful` |
| `internal/services/protocol_history.go` | `<protocol>-history` |
| `internal/services/protocol_migrate.go`, `protocol_migrate_current_state.go` | `<protocol>-current-state`: loop, gating, handoff |
| `internal/services/protocol_migrate_current_state_rebuild.go` | `--redo` for current state |
| `internal/services/protocol_setup.go` | Classification |
| `internal/data/data_migrations.go` | `data_migrations` reads and writes |
| `internal/services/ingest_live.go` | Records each boundary, and carries an earlier history status over |
| `internal/services/ingest_backfill.go` | Backfill's lock and its protocol history rows |
| `internal/metrics/data_migration.go`, `migration.go` | Data migration and current-state metrics |

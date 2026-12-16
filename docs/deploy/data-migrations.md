# Data migrations

This page is for an operator. It tells you which data migrations to run, how to run them, and what to do if a run stops. You do not have to know how the code works.

## Contents

- [What a data migration is](#what-a-data-migration-is)
  - [Release migrations in this release](#release-migrations-in-this-release)
- [What you run](#what-you-run)
  - [Complete an upgrade](#complete-an-upgrade)
- [The migrations side by side](#the-migrations-side-by-side)
- [Settings](#settings)
- [What occurs during a run](#what-occurs-during-a-run)
  - [The effects of --redo](#the-effects-of---redo)
  - [Protect live ingestion](#protect-live-ingestion)
  - [Workers](#workers)
  - [When to stop a run](#when-to-stop-a-run)
  - [Chunk interval](#chunk-interval)
- [data-migrate status](#data-migrate-status)
- [Metrics and logs](#metrics-and-logs)
- [If a run stops](#if-a-run-stops)
  - [Messages](#messages)
  - [Indexes that stay large](#indexes-that-stay-large)
- [How it works inside](#how-it-works-inside)
- [Where in the code](#where-in-the-code)

## What a data migration is

A data migration changes data that is already in the database. One command, `data-migrate`, shows all data migrations and runs them.

There are two groups of data migrations. The group tells you when to run a migration.

|  | Release migrations | Protocol migrations |
| --- | --- | --- |
| Why you run it | A release changed how the service stores data. The migration corrects the rows that are already in the database | You want to turn on a protocol, for example SEP-41 or Blend |
| Who runs it | Each deployment, one time, after the upgrade | Only a deployment that wants the protocol |
| Names | A date and a subject, for example `2026-11-10-transactions-memo` | Two for each protocol. The protocol history is `<protocol>-history`, for example `sep41-history`. The protocol current state is `<protocol>-current-state`, for example `sep41-current-state` |

This release knows two protocols: `sep41` and `blend`. See [protocols](protocols.md).

You use two commands:

| Command | Function |
| --- | --- |
| `data-migrate status` | Shows each migration, its status, and the command to run for it |
| `data-migrate run <name> [<name>...]` | Runs the migrations that you name. Nothing runs if you do not name it |

> **Rule:** One line in `data-migrate status` is one migration. Run the command that the line shows.

### Release migrations in this release

| Name | What it corrects | Until the run gets to a row |
| --- | --- | --- |
| `2026-11-10-transactions-memo` | `memo_type` and `memo` on `transactions`. See [Transaction memos](upgrading.md#transaction-memos) | `Transaction.memoType` and `Transaction.memo` are `null`, and a memo filter does not match the transaction |
| `2026-12-01-operations-successful` | `successful` on `operations`: `false` on each operation of a failed transaction. See [Operations of failed transactions](upgrading.md#operations-of-failed-transactions) | `Operation.successful` is `true` on an operation of a failed transaction whose own result code is `op_success` |

A binary that bootstraps a database from a checkpoint records each release migration that it knows as `done`. That database has no older rows to correct.

## What you run

| You want to | Run |
| --- | --- |
| See what is not done | `data-migrate status` |
| Complete an upgrade | `data-migrate run 2026-11-10-transactions-memo 2026-12-01-operations-successful`, with the names of the release migrations that are not done. See [Complete an upgrade](#complete-an-upgrade) |
| Turn on a protocol | `data-migrate run sep41-history`, and in a second process `data-migrate run sep41-current-state --start-ledger <LEDGER>`. See [Turn on a protocol](protocols.md#turn-on-a-protocol) |
| Write the data of a protocol again | `data-migrate run sep41-history --redo`, and in a second process `data-migrate run sep41-current-state --redo --start-ledger <LEDGER>`. See [Write the data of a protocol again](protocols.md#write-the-data-of-a-protocol-again) |

No data migration writes the classic balance tables: `native_balances`, `trustline_balances`, `sac_balances`, `liquidity_pools`, and `liquidity_pool_balances`. These tables copy ledger entries. A reload from a history archive checkpoint can build them again, but wallet-backend has no command for it.

### Complete an upgrade

Do this procedure for a release that has a release migration. The [release notes](upgrading.md#release-notes) name each release migration.

> **CAUTION:** Stop each backfill of a previous release before step 3. After step 3, a backfill of a previous release writes rows with the old values below the boundary ledger. The run does not correct rows on ledgers that it already passed. It also does not correct rows after the status is `done`.

1. Stop each backfill process that uses a previous release: `wallet-backend ingest --ingestion-mode=backfill`. You can start it again on the release binary.

2. Apply the schema migrations with the release binary.

   ```bash
   DATABASE_URL=<DATABASE_URL> wallet-backend migrate up
   ```

3. Start the live ingester on the release binary. When it starts, it records each release migration that it knows. The boundary ledger is `latest_ingest_ledger + 1`.

4. Run `data-migrate status`. Make sure that each release migration that is not done shows `pending` and a `BOUNDARY` value. The status `not recorded` tells you that the live ingester did not start on this release.

5. Run the release migrations that are not done. Give all their names in one command. The run then reads each ledger one time for all of them.

   ```bash
   DATABASE_URL=<DATABASE_URL> NETWORK_PASSPHRASE=<NETWORK_PASSPHRASE> \
     LEDGER_BACKEND_TYPE=datastore DATASTORE_BUCKET_PATH=<DATASTORE_BUCKET_PATH> \
     wallet-backend data-migrate run 2026-11-10-transactions-memo 2026-12-01-operations-successful
   ```

6. Make sure that the process stops with exit status 0. Run `data-migrate status` again. Make sure that each release migration shows `done`.

Live ingestion and the API continue during all steps. Rows that the run did not get to yet keep their old values. If you do step 5 before step 3, the run stops with `data migration is not recorded yet: start the upgraded ingester first, then run it again`.

## The migrations side by side

A protocol has two migrations because the two write different data. The history is a list of events. The current state is a total, for example a balance.

|  | Release migration | Protocol history | Protocol current state |
| --- | --- | --- | --- |
| Name | `YYYY-MM-DD-<subject>` | `<protocol>-history` | `<protocol>-current-state` |
| What it writes | Corrections to history rows that are in the database. Examples: the memo of a transaction, the result of an operation | The `state_changes` rows of the protocol, for the ledgers that are in the database | The current-state tables of the protocol: balances, allowances, positions, pools |
| How it starts | The live ingester records it at its first start on the release | The run asks for it. The live ingester then sets the boundary ledger | The run sets the cursor of the protocol to `--start-ledger` minus 1 |
| Sequence of ledgers | Newest first, from the boundary ledger down to the oldest ledger in the database | Newest first, from the boundary ledger down to the oldest ledger in the database | Oldest first, from the start ledger to the latest ledger |
| What you must give | The name | The name | The name and `--start-ledger` |
| Where it reads the ledgers | The ledger source. Use `LEDGER_BACKEND_TYPE=datastore`, because the run goes to the oldest ledger in the database | The ledger source. Use `LEDGER_BACKEND_TYPE=datastore`, because the run goes to the oldest ledger in the database | The ledger source. It must have the start ledger. Usually this makes `LEDGER_BACKEND_TYPE=datastore` necessary |
| What it uses RPC for | Nothing, with the `datastore` backend | Only to find the contracts of the protocol: the first run for the protocol, and each `--redo`. It does not read ledgers from RPC with the `datastore` backend | Only to find the contracts of the protocol: the first run for the protocol, and each `--redo`. It does not read ledgers from RPC with the `datastore` backend |
| Workers | 1 to 10 | 1 to 10 | 1. `--data-migration-workers` does not apply |
| Many names in one command | Yes. Release migrations and protocol histories can be together in one command | Yes. Release migrations and protocol histories can be together in one command | Yes, but only with other current-state names |
| At the same time as the other type | Yes, as two processes | Yes, as two processes | Yes, as two processes |
| Lock | One lock for all these runs and for backfill | One lock for all these runs and for backfill | One lock for each protocol |
| If the live ingester is stopped | The run continues | The run waits for the boundary ledger | The run waits at the latest ledger and does not finish |
| When the data is available in the API | Ledger by ledger, during the run | New ledgers from the boundary ledger. Old ledgers during the run | The totals are correct when the run is complete |
| How it ends | It gets to the oldest ledger in the database | It gets to the oldest ledger in the database | It gets to the latest ledger. The live ingester then continues the work |
| `--redo` | Not available | Writes all ledgers again. The API continues to give rows | Deletes the current state and builds it again. The API gives empty or incomplete totals until the run is complete |

The sequence of ledgers is different for one reason. A total uses all the ledgers before it, so current state must go from old to new. The history rows of a ledger come from that ledger only, so history can go in any sequence.

## Settings

The table gives the settings that an operator sets for `data-migrate run`. The full list of flags is in [configuration](configuration.md#data-migrate).

| Flag or variable | Default | Notes |
| --- | --- | --- |
| `DATABASE_URL`, `NETWORK_PASSPHRASE`, `LOG_LEVEL` | | The same as for `ingest` |
| `LEDGER_BACKEND_TYPE` | `rpc` | Set `datastore` if the history in the database is older than the RPC retention window |
| `RPC_URL` | none | Necessary with `rpc`. Also necessary for the first run for a protocol and for `--redo`, because these runs find the contracts of the protocol |
| `DATASTORE_*` | | The same as for `ingest`. `DATASTORE_BUCKET_PATH` is necessary with `datastore`. See [ledger source](configuration.md#ledger-source) |
| `GET_LEDGERS_LIMIT` | `10` | For the `rpc` backend only |
| `--metrics-port` | `0` | The port for `/metrics`. `0` turns it off. It has no environment variable |
| `DATA_MIGRATION_WORKERS` | `1` | For release migrations and protocol history only. The flag is `--data-migration-workers`. The number of workers that write history at the same time, from 1 to 10. See [Workers](#workers) |
| `--redo` | `false` | For protocol migrations only. It has no environment variable. See [The effects of --redo](#the-effects-of---redo) |
| `--start-ledger` | none | Necessary for `<protocol>-current-state` names, and it must be above 0. You cannot use it with other names. It has no environment variable |
| `--window-size` | `100` | For `<protocol>-current-state` names only. The number of ledgers that the run commits in one transaction. `0` or `1` commits each ledger. It has no environment variable |

A current-state run uses `--start-ledger` only if the cursor of the protocol does not exist, and with `--redo`. A current-state run on the `datastore` backend can run without `RPC_URL` after the contracts of the protocol are found. It then has no contract metadata and no chain tip metric.

## What occurs during a run

| Subject | Behavior |
| --- | --- |
| Live ingestion | It continues. Live ingestion writes the ledgers from the boundary ledger on, and the run writes the ledgers below it. On a mainnet-size database, live ingestion kept its normal rate during a full run with 4 workers |
| The API | It continues to answer queries. Rows that the run did not get to yet keep their old values |
| A run that stops | Start the same command again. The run continues from the ledger where it stopped. See [If a run stops](#if-a-run-stops) |
| Two runs of release migrations or history | Only one can run at a time. The second run stops immediately with `another data migration or a backfill is running` |
| Two current-state runs for the same protocol | Only one can run at a time. The second run stops with `current-state lock for protocol "<ID>" is held: another migration or rebuild is running` |
| A backfill | A backfill and a run of release migrations or history cannot run at the same time. The second one stops immediately with an error. A backfill gets the lock only when it has gaps to fill. Two backfill processes also do not run at the same time |
| A backfill after a history is `done` | A backfill writes the history of each protocol that has a boundary ledger. Thus a history that is `done` stays complete. You do not have to run it again |
| A history run that waits | It does not hold the lock while it waits for the boundary ledger. A backfill or a different run can start during the wait |
| A command with an incorrect name or flag | The command stops before it changes anything |
| A migration that is `done` | The run logs `data migration <NAME> is already done` and skips it. If each named migration is `done`, the run stops with exit status 0 |
| Compressed chunks | The run updates rows in compressed chunks. After the run goes past a chunk that it wrote to, it compresses the chunk again. Expect more disk I/O and some temporary disk use |
| Time | On a mainnet-size database, 1 run of `2026-12-01-operations-successful` with the history of 2 protocols did approximately 14.8 million ledgers. It took approximately 65 hours with 4 workers |
| Memory | On a mainnet-size database, 4 workers that each held 60 ledger files used up to 6.5 GiB |

### The effects of --redo

`--redo` writes a protocol migration again. You cannot use it with a release migration, because a correction to a release migration comes as a new release migration. The procedure is in [Write the data of a protocol again](protocols.md#write-the-data-of-a-protocol-again).

| Condition | Result |
| --- | --- |
| Each `--redo` | The run first finds the contracts of the protocol again. Thus `RPC_URL` is necessary. It examines only the WASM hashes that are not part of a protocol |
| `<protocol>-history` that is `done` | The run sets the cursor above `latest_ingest_ledger` and the status to `pending`. It then writes all ledgers again, newest first, also the ledgers that the live ingester wrote. The live ingester continues with the subsequent ledgers |
| `<protocol>-history` that is `pending` or `in_progress` | The run continues from the cursor, as without `--redo`. It does not start again from the top. It does not write the ledgers above the cursor again |
| `<protocol>-current-state` | One transaction deletes the current-state tables of the protocol, sets the cursor to `--start-ledger` minus 1, and resets the status. A normal current-state run then builds the tables again. `contract_tokens` stays |
| `<protocol>-current-state` with a run in operation, or a run that was killed | The run refuses to start. Find out why the last run stopped first |
| A contract left the protocol after the first run | The run removes the history of that contract. A run uses the list of contracts that is correct at the time of the run |
| A contract joined the protocol after the first run | The run writes the rows of that contract, also for the ledgers before the change |

To write again the ledgers above the cursor of a history that is not done, let the run get to `done`. Then run it with `--redo`.

The current-state delete holds the cursor row that each transaction of live ingestion uses. Live ingestion waits, for all protocols, until the delete commits. The transaction stops if it waits more than 5 seconds for a table lock. If that occurs, run the command again.

### Protect live ingestion

A run of release migrations or history writes much data for its full time. Scheduled TimescaleDB jobs add a short period of writes of their own. When this period occurs at the same time as the run and autovacuum, the disk can become very slow for a short time. Live ingestion then also becomes slow for some minutes. On a test run on a mainnet-size database, live ingestion was slow for approximately 11 minutes. The p99 was 4.4 s to 9.8 s for each ledger, against a baseline of 245 ms.

Pause these jobs for the full time of the run:

| Job | `proc_name` | Schedule | While it is paused |
| --- | --- | --- | --- |
| Hash table maintenance | `transaction_hashes_maintenance` | `--tx-hash-maintenance-interval`, default `1 day`. One job for each `--tx-hash-maintenance-workers` | The cleanup and recompression of the lookup table wait |
| Compression policy on the table that the run writes | `policy_compression` | The schedule of TimescaleDB, or `--compression-schedule-interval` | The newest closed chunk stays uncompressed |
| Retention policy, only with `RETENTION_PERIOD` | `policy_retention` | The schedule of TimescaleDB | The database keeps the chunks that are older than the retention period |
| Oldest ledger job, only with `RETENTION_PERIOD` | `reconcile_oldest_cursor` | 1 hour | `oldest_ingest_ledger` does not move up. No chunk is dropped, so it stays correct |

| When | Do |
| --- | --- |
| Before the run | Run the statement below |
| After each restart of the ingester during the run | Run the statement again. The live ingester sets `transaction_hashes_maintenance` back to scheduled when it starts. It does not change the schedule of the other jobs |
| After the run | Run the statement with `scheduled => true` |

```sql
SELECT alter_job(job_id, scheduled => false)
FROM timescaledb_information.jobs
WHERE proc_name IN ('transaction_hashes_maintenance', 'policy_retention', 'reconcile_oldest_cursor')
   OR (proc_name = 'policy_compression' AND hypertable_name IN ('transactions', 'operations', 'state_changes'));
```

The `hypertable_name` list gives the tables that the run writes. `2026-11-10-transactions-memo` writes `transactions`, `2026-12-01-operations-successful` writes `operations`, and a protocol history writes `state_changes`. Keep only the tables of the migrations that you run. This advice comes from the timeline of one slowdown. It was not tested in a second run.

With `RETENTION_PERIOD`, pause the retention policy and the oldest ledger job for a second reason. Then no chunk is dropped during the run, and the oldest ledger in the database does not change. If the retention policy drops a chunk during a run of a protocol history, the run can write the rows of the protocol for ledgers that the database dropped. Those rows stay until the retention policy drops their chunk again.

A run writes only the ledgers that are in the database. Thus, with `RETENTION_PERIOD`, a release migration and a protocol history go back as far as the retention period. The protocol current state is not in the retention policy. It must start from the first change of state of the protocol.

### Workers

Each worker adds one reader on the ledger source and one writer on the database. The database pool of a run has 12 connections: 1 for each worker, 1 for the lock, and 1 for recompression.

The table gives the time for each ledger in live ingestion, `wallet_ingestion_duration_seconds`. The measurements are from a mainnet-size database with 1-day chunks.

| `--data-migration-workers` | Median | p99 |
| --- | --- | --- |
| No migration | 94 ms | 245 ms |
| 1 | approximately 113 ms | approximately 355 ms |
| 2 | approximately 160 ms | approximately 500 ms |

Start at 1. Increase it one step at a time, and look at live ingestion after each step.

The workers share `DATASTORE_BUFFER_SIZE` and `DATASTORE_NUM_WORKERS`. Each worker gets the total divided by the number of workers. The memory of a run follows the number of ledger files that each worker holds. On a mainnet-size database, 4 workers that each held 60 files used up to 6.5 GiB. With 150 files for each worker, 4 workers used 18 GiB and stopped because the memory limit of 20 GiB was full.

For a protocol history, workers that write the same chunk write one after the other. Workers on different chunks do not wait. In the 65-hour run, the run waited most of the time for recompression of the chunks that it wrote. More workers would not have made it faster.

### When to stop a run

| Metric on the live ingester | Stop the run when |
| --- | --- |
| `wallet_ingestion_lag_ledgers` | It continues to increase |
| `wallet_ingestion_duration_seconds` | Its p99 stays far above the baseline |

Stop the `data-migrate run` process. A subsequent run continues from the cursor. See [If a run stops](#if-a-run-stops).

### Chunk interval

The `--chunk-interval` of the ingester, default `1 day`, applies to future chunks only. Thus one database can have chunks of different sizes. The run can use chunks of all sizes. The measurements on this page and these fixed limits of the run come from 1-day chunks:

| Limit | Value |
| --- | --- |
| Recompression backlog | 4 × `--data-migration-workers` chunks. When the backlog is full, the run waits until a chunk is compressed again |
| Lock wait for an index rebuild | 5 s |

With a larger interval, expect longer periods of recompression and more temporary disk use. Start with `--data-migration-workers 1`. Other intervals were not tested.

## data-migrate status

`data-migrate status` shows one line for each migration that the binary knows, of the two groups. It uses only `DATABASE_URL`.

```bash
DATABASE_URL=<DATABASE_URL> wallet-backend data-migrate status
```

An example output, with placeholders for the values:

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
| `NAME` | The name of the migration, as you give it to `run` |
| `STATUS` | See the table below |
| `BOUNDARY` | The first ledger that the live ingester wrote for the migration. `-` for current state |
| `CURSOR` | For a release migration or a history, the lowest ledger that the run wrote. `CURSOR` minus `FLOOR` is the number of ledgers that are not done. For current state, the cursor of the protocol: the last ledger that was written |
| `FLOOR` | The oldest ledger in the database, `oldest_ingest_ledger`. A run of a release migration or a history stops there |
| `STARTED` | The time in UTC when the first run started. A run that continues keeps this time |
| `FINISHED` | The time in UTC when the status became `done` |
| `LAST ERROR` | Why the last run failed. A run that stopped on SIGTERM or an interrupt does not set it. A new run clears it. For a current-state run that stopped before it finished, it shows `the last run stopped before it finished` |
| `TO RUN` | The command that runs the migration, or `-` when it is `done` |

| Status | Meaning |
| --- | --- |
| `off` | A protocol migration that did not run yet |
| `not recorded` | A release migration before the upgraded live ingester started. `TO RUN` shows `restart the live ingester on this release` |
| `waiting for the live ingester` | A protocol history that a run asked for. It has no boundary ledger yet |
| `pending` | The migration has a boundary ledger. A run did not start yet |
| `in_progress` | A run started and did not finish. For a current-state migration, `TO RUN` tells you more. If the last run stopped with an error, `--redo` starts again from the start ledger. If a run is in operation or was killed, `--redo` is refused |
| `done` | The migration is complete. For a release migration, this is final |

`-` shows an empty value. The status is for operators only. The API does not read it, and the API gives rows for all statuses.

## Metrics and logs

Start the run with `--metrics-port <PORT>`. Scrape `http://<HOST>:<PORT>/metrics`.

Release migrations and protocol history:

| Metric | Labels | Meaning |
| --- | --- | --- |
| `wallet_data_migration_cursor` | `name` | The lowest ledger that the run wrote. It goes down to `wallet_ingestion_oldest_ledger` |
| `wallet_data_migration_errors_total` | `name` | The number of slice attempts that failed |

Protocol current state:

| Metric | Labels | Meaning |
| --- | --- | --- |
| `wallet_data_migration_current_state_current_ledger` | | The last ledger that the run processed |
| `wallet_data_migration_current_state_ledgers_total` | | The number of ledgers that the run processed. `rate()` gives the ledgers for each second |
| `wallet_data_migration_current_state_phase_duration_seconds` | `phase` | The time for each phase. See [observability](observability.md#current-state-migration) |
| `wallet_data_migration_current_state_target_tip` | | The chain tip from RPC. `0` without `RPC_URL` |
| `wallet_data_migration_current_state_cursor` | `protocol_id` | The committed cursor |
| `wallet_data_migration_current_state_start_ledger` | `protocol_id` | The cursor when the run started. `cursor - start_ledger` is the number of ledgers that the run built |
| `wallet_data_migration_current_state_handoffs_total` | `protocol_id` | The number of times that live ingestion continued the work of the run |
| `wallet_data_migration_current_state_status` | `protocol_id` | `0` in progress, `1` done, `2` failed |

Without metrics, look at the log or run `data-migrate status`. A run of release migrations or history writes these log lines:

```text
data migration <NAME>: rewriting ledgers [<OLDEST>, <HIGH>] newest-first, <N> compressed chunks to check
data migration <NAME>: ledgers [<LO>, <HI>] done in <DURATION>
data migration <NAME>: done down to ledger <OLDEST>
```

With many names, `<NAME>` is the list of names with commas between them.

A current-state run writes this log line for each 1,000 ledgers:

```text
Progress: processed ledger <LEDGER> | <N> ledgers in <DURATION> (<RATE> l/s) | gate-wait=<P>% fetch-wait=<P>% extract=<P>% process=<P>% flush=<P>%
```

## If a run stops

Correct the cause, and then start the same command again. The run continues from the cursor.

| Subject | Behavior |
| --- | --- |
| Retries | A run of release migrations or history tries each slice 3 times, with 10 seconds between the attempts. Each failed attempt logs `data migration <NAME>: ledgers [<LO>, <HI>], attempt <N> of 3: <ERROR>` |
| After the third failure | The run writes the error in `LAST ERROR` of each migration in the run. It stops with an exit status that is not 0. The status stays `in_progress` |
| Other errors | The run writes each other error that stops it in the same way, for example a failed source check or a failed recompression |
| Errors that the run does not write | A run that cannot get the lock, or that finds a migration that is not recorded, stops and writes no error |
| A run with many names | The run starts from the highest cursor of the named migrations. If one migration continues to fail, run each of the other migrations with its own name until you correct the cause |
| SIGTERM or a crash | The run continues in the same way. It writes at most 1 slice again. A ledger that is written 2 times gives the same rows |
| A current-state run | It continues from its cursor, which moves one window at a time. A run that fails or gets SIGTERM marks the protocol as stopped. `data-migrate status` then shows `the last run stopped before it finished` |
| A migration that is `done` | A run of it does nothing. For a release migration, `done` is final. A correction comes in a later release as a release migration with a new name. A protocol migration that is `done` runs again only with `--redo` |

### Messages

The command adds `running data migration <NAMES>:` before each error from a run of release migrations or history. The table gives the part after it.

| Message | Cause | What to do |
| --- | --- | --- |
| `--data-migration-workers must be at least 1, got <N>` | The number of workers is below 1 | Set a value from 1 to 10 |
| `--data-migration-workers must be at most 10: the run's database pool has 12 connections, one per worker plus 2 the run holds, got <N>` | The number of workers is above 10 | Set a value from 1 to 10 |
| `unknown data migration "<NAME>", known: <NAMES>` | An incorrect name, or a binary that is older than the migration | Use a name from `data-migrate status` |
| `data migration "<NAME>" is named twice` | The same name is 2 times in the command | Give each name one time |
| `a protocol's current state runs on its own: run <NAMES> in one command and <NAMES> in another (the two can run at the same time)` | A current-state name and a different type of name are in one command | Run them as two commands |
| `--start-ledger only applies to <protocol>-current-state names`, or the same message for `--window-size` or for the two flags | The flag is for current state only | Remove the flag, or name a current-state migration |
| `--start-ledger is required for <NAMES> and must be above 0` | A current-state name has no `--start-ledger` | Set it. See [Turn on a protocol](protocols.md#turn-on-a-protocol) |
| `classifying the contracts of <IDS> reads WASM bytecode over RPC: --rpc-url is not set` | The first run for a protocol must read bytecode from RPC | Set `RPC_URL`. Start the command again |
| `--redo classifies the contracts of <IDS> again, which reads WASM bytecode over RPC: --rpc-url is not set` | A run with `--redo` must read bytecode from RPC | Set `RPC_URL`. Start the command again |
| `classifying the contracts of <IDS>: <ERROR>` | The run could not find the contracts of the protocol | Read `<ERROR>`. Correct the cause and start the command again |
| `--rpc-url is required when --ledger-backend-type=rpc` | `RPC_URL` is not set | Set it, or use the `datastore` backend |
| `data migration <NAME> cannot be redone: a correction to it is a new data migration` | `--redo` was given with a release migration | Remove `--redo` |
| `another data migration or a backfill is running` | A different run of release migrations or history, or a backfill, has the lock | Wait until it is complete, or stop it. Then start the command again |
| `<NAME>: data migration is not recorded yet: start the upgraded ingester first, then run it again` | The live ingester did not start on the release binary | Start it. Make sure that `data-migrate status` shows `pending`. Then start the command again |
| A history run logs `data migration <NAME>: waiting for the live ingester to set its boundary ledger. The live ingester must be running this release; ...` one time each minute | The run waits for the live ingester. The live ingester is stopped, or it uses a previous release | Start the live ingester on the release binary. The run then continues |
| `waiting for the boundary ledger of <NAME>: <ERROR>` | The process was stopped while it waited for the boundary ledger | Start the live ingester on the release binary. Start the command again |
| `the data migration lock session is no longer alive, so another run may hold the lock: ...` | The database session that held the lock stopped, for example during a database failover | Start the same command again. It continues from the cursor |
| `the ledger backend cannot serve the oldest ingested ledger <N> (history older than the RPC retention window needs --ledger-backend-type=datastore): ...` | The ledger is outside the RPC retention window | Set `LEDGER_BACKEND_TYPE=datastore` and `DATASTORE_BUCKET_PATH`. Start the command again |
| `data migration <NAME>: ledgers [<LO>, <HI>] failed 3 times: <ERROR>` | `<ERROR>` gives the cause. Frequently it is the ledger source | Correct the cause. Start the command again |
| `data migration <NAME> interrupted at ledgers [<LO>, <HI>]: ...` | The process got SIGTERM or an interrupt | Start the command again |
| `current-state lock for protocol "<ID>" is held: another migration or rebuild is running` | A different current-state run for the same protocol is in operation | Wait until it is complete, or stop it |
| `protocol "<ID>" current state migration is marked in_progress; investigate the dead run before rebuilding` | `--redo` was given while a current-state run is in operation, or after a run that stopped and did not mark itself as stopped | Make sure that no run for the protocol is in operation. Then find out why the last run stopped |
| A current-state run stays at `migration gated on live ingestion's classification frontier` | The live ingester is stopped or slow | Start or repair live ingestion. The run cannot finish without it |
| The live ingester stops with `the protocol history boundary is unknown: ...` | The live ingester could not save a boundary ledger 2 times | Start the live ingester again. It reads the boundary ledger when it starts |
| `data migration: reindexing chunk <CHUNK>: <ERROR>; its indexes keep their grown size`, or no message | The index rebuild after recompression did not finish. See [Indexes that stay large](#indexes-that-stay-large) | Find the chunks with the query below. Run `REINDEX TABLE <CHUNK>` on each |

### Indexes that stay large

After the run compresses a chunk again, it rebuilds the indexes of that chunk. Three conditions leave the indexes of a chunk large:

- The rebuild did not get its lock in 5 s. Only this condition writes a log line.
- The rebuild occurred at the same time as an older open snapshot.
- The run stopped after it compressed the chunk again and before the rebuild. A subsequent run does not rebuild that chunk.

A chunk with an index size far above the other chunks of its table is a chunk to rebuild. `REINDEX TABLE` stops queries on that chunk for a short time. Keep only the tables of the migrations that ran. On a test run on a mainnet-size database, 4 of 1,001 chunks stayed at 145 MB to 216 MB each.

```sql
SELECT hypertable_name,
       format('%I.%I', chunk_schema, chunk_name) AS chunk,
       pg_size_pretty(pg_indexes_size(format('%I.%I', chunk_schema, chunk_name)::regclass)) AS index_size
FROM timescaledb_information.chunks
WHERE hypertable_name IN ('transactions', 'operations', 'state_changes') AND is_compressed
ORDER BY pg_indexes_size(format('%I.%I', chunk_schema, chunk_name)::regclass) DESC
LIMIT 20;
```

## How it works inside

This section is for persons who change the code. An operator does not have to read it. For more data, see [protocols in the architecture docs](../architecture/protocols.md#protocol-migrations), [the database](../architecture/database.md#data-migrations), and [how to add a data migration](../contributing/adding-a-data-migration.md).

The command uses two methods. Release migrations and protocol history use the first method. Protocol current state uses the second method.

| Term | Meaning |
| --- | --- |
| Boundary ledger | The first ledger for which the live ingester writes the rows of a migration. The run writes all ledgers below it |
| Cursor | The ledger that a run got to. A run that starts again continues from the cursor |
| Slice | The ledgers of one step of a run: 10,000 for each worker. The cursor moves after all workers commit |
| Membership | The list of contracts that are part of a protocol |

The first method:

| Rule | Detail |
| --- | --- |
| The boundary ledger of a release migration | The live ingester records the migration at its first start on the release. It sets the boundary ledger to `latest_ingest_ledger + 1` |
| The boundary ledger of a protocol history | The run adds a row for the migration with no boundary ledger. The live ingester looks for these rows when it starts and after each batch of ledgers that it saves. It sets the boundary ledger to the subsequent ledger that it writes |
| One run at a time | A run holds one advisory lock on one database session. A backfill gets the same lock. Before each slice, the run makes sure that the session is alive |
| Newest first, in slices | The workers divide a slice and write their ledger ranges at the same time. Each worker reads the subsequent batch of 1,000 ledgers while it writes one batch |
| One transaction for each batch | A worker writes a batch for all migrations in the run in one transaction. If one migration fails, the batch rolls back for all of them and no cursor moves |
| Different cursors | The run starts at the highest cursor. A migration joins the run when the run gets to its cursor |
| Workers do not write the same chunk together | Before a worker writes, it locks the chunks of the batch. Live ingestion and the API do not use this lock |
| History: delete, then insert | In the transaction, the run deletes the rows of the protocol for the ledgers of the batch. It then inserts the new rows. The delete stays in the `state_change_id` range of the protocol |
| The oldest ledger can move | After each slice, the run reads `oldest_ingest_ledger` again. Thus it follows retention and backfill |
| Compression | A background task compresses again each chunk that the run went past and wrote to. It rebuilds the indexes of that chunk after the subsequent chunk is compressed. It rebuilds the indexes of the last chunk 30 s later |
| A boundary write that fails | The live ingester writes the same ledger a second time. If the second write also fails, the live ingester stops |
| A backfill | A backfill writes the history of each protocol that has a boundary ledger |

The second method applies each ledger in sequence from the start ledger and keeps a cursor. It commits each `--window-size` ledgers. Near the latest ledger, it waits for live ingestion. When live ingestion gets to the cursor, live ingestion continues from the cursor, and the run marks the protocol `done`. With `--redo`, one transaction empties the tables of the protocol and sets the cursor back.

The second method writes these log lines:

| Log line | When |
| --- | --- |
| `protocol <ID> current-state cursor initialized; production enabled` | The live ingester saw the new cursor, after its subsequent batch |
| `migration gated on live ingestion's classification frontier` | The run waits for live ingestion near the latest ledger |
| `Protocol <ID>: CAS failed at window [<A>,<B>], handoff to live ingestion detected` | Live ingestion continues the work of the run |
| `current state migration completed successfully for protocols: [<ID>]` | The run is complete |

## Where in the code

| Path | Role |
| --- | --- |
| `cmd/data_migrate.go` | `data-migrate run` and `data-migrate status`: flags and output |
| `cmd/data_migrate_protocols.go` | Name checks, the search for contracts on the first run, current-state runs |
| `internal/datamigrations/runner.go` | The first method: lock, boundary wait, source check, slices, retries, recompression, `--redo` for history |
| `internal/datamigrations/migration.go` | The `Migration` interface and the list of known migrations |
| `internal/datamigrations/transactions_memo.go` | `2026-11-10-transactions-memo` |
| `internal/datamigrations/operations_successful.go` | `2026-12-01-operations-successful` |
| `internal/services/protocol_history.go` | `<protocol>-history` |
| `internal/services/protocol_migrate.go`, `protocol_migrate_current_state.go` | `<protocol>-current-state`: the second method, the wait for live ingestion, the handoff |
| `internal/services/protocol_migrate_current_state_rebuild.go` | `--redo` for current state |
| `internal/services/protocol_setup.go` | The search for the contracts of a protocol |
| `internal/data/data_migrations.go` | Reads and writes of `data_migrations` |
| `internal/services/ingest_live.go` | Records each boundary ledger |
| `internal/services/ingest_backfill.go` | The lock of a backfill and its protocol history rows |
| `internal/metrics/data_migration.go`, `migration.go` | Data migration and current-state metrics |

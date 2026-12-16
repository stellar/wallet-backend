# Database

For operators tuning PostgreSQL and contributors writing queries or migrations. After reading it you know which tables are hypertables, why they are shaped the way they are, what the live ingester changes at runtime, and what the API needs from the connection.

## Contents

- [One database, two kinds of table](#one-database-two-kinds-of-table)
- [Hypertable layout](#hypertable-layout)
- [Indexes](#indexes)
- [Runtime policies](#runtime-policies)
- [Cursors](#cursors)
  - [Data migrations](#data-migrations)
- [Writes](#writes)
- [Connections](#connections)
- [Requirements the migrations assume](#requirements-the-migrations-assume)
- [Where in the code](#where-in-the-code)

Table-by-table columns and keys are in the [data model](data-model.md).

## One database, two kinds of table

```mermaid
flowchart LR
    I[ingest] -->|one commit set per batch| H[(hypertables)]
    I -->|upserts| S[(current-state tables)]
    C[checkpoint bootstrap] -->|first start| S
    A[serve] -->|reads| H
    A -->|reads| S
    J[TimescaleDB jobs] -->|compress, drop| H
```

Ingest writes every ledger into the history hypertables and upserts balances into plain tables. The API only reads. TimescaleDB background jobs compress and, when retention is on, drop old chunks. The lookup table has `transaction_hashes_maintenance` jobs, not policies. They recompress every chunk and remove the rows of transactions that retention dropped.

| Kind | Tables | Grows with | Written by |
|---|---|---|---|
| History hypertables | `transactions`, `transactions_accounts`, `operations`, `operations_accounts`, `state_changes` | ledgers retained | live ingest, backfill; `data-migrate` rewrites older rows |
| Current state from ledger entries | `native_balances`, `trustline_balances`, `sac_balances`, `liquidity_pools`, `liquidity_pool_balances`, `trustline_assets`, `contract_tokens`, `protocol_wasms`, `protocol_contracts` | accounts and tokens on the network | checkpoint bootstrap once, then live ingest; the first `data-migrate run` for a protocol, and one with `--redo`, also classifies `protocol_wasms` and writes `contract_tokens` metadata |
| Current state from protocol events | `sep41_balances`, `sep41_allowances` | SEP-41 holders | `data-migrate run sep41-current-state` for ledgers already ingested, then live ingest once the protocol cursor exists |
| Hash lookup hypertable | `transaction_hashes` | retained transactions, plus up to 30 days of dropped ones, about 8.5 bytes per row today, 6.14 at 10k tx/s; see [Scaling by transaction rate](data-model.md#scaling-by-transaction-rate) | live ingest, backfill |
| Bookkeeping | `ingest_store`, `protocols`, `data_migrations`, `gorp_migrations` | constant | ingest and `data-migrate` (cursors), `migrate up` and `data-migrate` (`protocols`), ingest and `data-migrate` (`data_migrations`), sql-migrate (`gorp_migrations`) |

## Hypertable layout

Every hypertable is partitioned on `ledger_created_at` with 1-day chunks and uses the TimescaleDB columnstore. The settings are chosen so the API's queries touch one compressed segment and read it in the order it needs.

| Table | `orderby` | `segmentby` | Sparse index | Chunk skipping on |
|---|---|---|---|---|
| `transactions` | `ledger_created_at DESC, to_id DESC` | none | `bloom(hash)` | `to_id`, `ledger_number` |
| `transactions_accounts` | `ledger_created_at DESC, tx_to_id DESC` | `account_id` | none | `tx_to_id` |
| `operations` | `ledger_created_at DESC, id DESC` | none | `bloom(operation_type)` | `id` |
| `operations_accounts` | `ledger_created_at DESC, operation_id DESC` | `account_id` | none | `operation_id` |
| `state_changes` | `ledger_created_at DESC, to_id DESC, operation_id DESC, state_change_id DESC` | `account_id` | `bloom(state_change_category)`, `bloom(state_change_reason)` | `to_id`, `operation_id` |

What each setting buys:

| Setting | Effect |
|---|---|
| `segmentby = account_id` on the per-account tables | One account's rows sit in one compressed segment per chunk, so "latest N for account X" reads one segment in `orderby` order with no sort. |
| `orderby` matching the API's `ORDER BY` | Keyset pagination walks compressed data without decompressing whole chunks. |
| Bloom sparse indexes | Compressed chunks skip segments that cannot contain the hash, type, category, or reason being filtered. |
| Chunk skipping on the ID columns | IDs rise with time, so a query bounded by ID excludes whole chunks at plan time. |

`to_id`, `id` and `operation_id` are TOIDs (SEP-35): ledger, transaction and operation packed into one integer, so ID order is ledger order. `state_change_id` orders the changes within one operation.

### Lookup table layout

`transaction_hashes` maps a transaction hash to its ledger close time. It is partitioned on `hash_prefix`, the only column a lookup filters on, in ranges 2^30 wide: 1,024 fixed chunks of 1,024 `hash_bucket` values each. `hash_bucket` is the top 20 bits of the prefix, so there are 1,048,576 buckets. A lookup is planned and run on one chunk however long the history is. A cold lookup reads about 7 pages per cold lookup, 3 of them the compressed index, 4.5 ms median on the dev mainnet database; 0.16 ms warm. The table is segmented by `hash_bucket` and `close_period`, the close time in 30-day periods, and ordered by `hash_prefix`: a compressed batch holds one bucket and one period, so retention deletes whole batches and recompression rewrites only the current period's. It has no columnstore or retention policy; `transaction_hashes_maintenance` jobs recompress its chunks and apply retention. See [Compression and retention](data-model.md#compression-and-retention).

## Indexes

Only the indexes a query uses exist. Hypertables do not get the default time index; chunk skipping and `orderby` cover time-bounded reads.

| Index | Serves |
|---|---|
| `idx_transaction_hashes_bucket_prefix` | `transactionByHash`, through the `transaction_hashes` lookup table, on rows written since a chunk's last recompression |
| `idx_transactions_ledger_created_at` | `transactionByHash`, reading the `transactions` rows of one close second on chunks still in the rowstore (`TransactionModel.GetByHash`) |
| `idx_transactions_accounts_tx_to_id`, `idx_operations_accounts_operation_id`, `idx_state_changes_operation_id` | joins from a transaction or operation to its rows |
| `idx_state_changes_account_id` | an account's state changes, newest first |
| `idx_state_changes_account_category` | an account's state changes filtered by category and reason |

Current-state tables use ordinary B-tree primary keys on the account or contract address plus the asset or contract identifier.

## Runtime policies

The live ingester converges these on every start from its environment. Backfill processes do not touch them.

| Variable | What changes |
|---|---|
| `CHUNK_INTERVAL` | `set_chunk_time_interval` on each of the five bulk hypertables; future chunks only |
| `RETENTION_PERIOD` | A `policy_retention` job per bulk hypertable, added, altered, or removed to match. Empty means no retention. The lookup table follows `transactions` through its maintenance jobs |
| `COMPRESSION_SCHEDULE_INTERVAL`, `COMPRESSION_COMPRESS_AFTER`, `COMPRESSION_MAX_CHUNKS` | `alter_job` on each bulk hypertable's `policy_compression` job. Empty or zero leaves the job as it is. `transaction_hashes` is not affected |
| `TX_HASH_MAINTENANCE_INTERVAL`, `TX_HASH_MAINTENANCE_WORKERS` | The `transaction_hashes_maintenance` jobs: the schedule interval (default `1 day`) and the number of jobs (default 1), added or removed to match |

TimescaleDB creates the compression policy when a table is created with columnstore settings; the ingester only tunes it. The migration creates one `transaction_hashes_maintenance` job, unscheduled; the ingester schedules it, and the two `TX_HASH_MAINTENANCE_*` settings are the only ones it applies to those jobs. If a job is missing, the ingester logs a warning and continues. Check the active values with:

```sql
SELECT hypertable_name, proc_name, schedule_interval, config
FROM timescaledb_information.jobs
WHERE proc_name IN ('policy_compression', 'policy_retention', 'reconcile_oldest_cursor', 'transaction_hashes_maintenance');
```

When retention is on, a `reconcile_oldest_cursor` job runs every hour and moves `ingest_store.oldest_ingest_ledger` up to the real minimum ledger left after chunk drops. With retention off the job is removed.

## Cursors

`ingest_store` is a key-value table.

| Key | Meaning |
|---|---|
| `latest_ingest_ledger` | Last ledger live ingest committed |
| `oldest_ingest_ledger` | Oldest ledger present; backfill lowers it, retention raises it |
| `protocol_<ID>_current_state_cursor` | Progress of a protocol current-state migration |

### Data migrations

`data_migrations` holds one row per [data migration](../deploy/data-migrations.md), keyed on `name`. A data migration rewrites history rows for ledgers below its boundary: rows that an earlier release wrote, or a protocol's history rows.

| Column | Meaning |
|---|---|
| `status` | `pending`, `in_progress`, or `done` |
| `boundary_ledger` | First ledger the live ingester writes in the new form. For a release migration the live ingester sets it to `latest_ingest_ledger + 1` the first time it starts with a binary that knows the migration, and checkpoint bootstrap inserts the row as `done`. A protocol's history migration has `0` until a `data-migrate run` asks for it; the live ingester then sets the next ledger it writes, at startup or after its next batch |
| `cursor_ledger` | Lowest ledger rewritten so far. Starts at `boundary_ledger` and only moves down |
| `started_at`, `finished_at` | When the first run started and when the status became `done` |
| `last_error` | Why the last run failed. A cancelled run does not set it. Cleared when a run starts |

| Step | Behavior |
|---|---|
| Walk | `data-migrate run` walks newest first, down to `oldest_ingest_ledger`. A slice is 10,000 ledgers for each of the `--data-migration-workers` workers, rewritten at the same time. Each worker re-reads its ledgers through its own ledger source and writes every 1,000 ledgers in one transaction, reading the next 1,000 while it writes |
| Compressed chunks | The writes run directly on compressed chunks. TimescaleDB decompresses only the touched batches. A background task takes each chunk compressed before the run once the walk has passed it, one at a time, and compresses it again only if the walk wrote to it. Its backlog holds at most 4 × `--data-migration-workers` chunks, and a full backlog holds the walk. It rebuilds a recompressed chunk's indexes (`REINDEX TABLE`, 5 s lock timeout, a failure is only logged) after the next chunk is recompressed, and the last one after 30 s |
| Commit | The cursor moves, with `LEAST`, once every worker of a slice has committed. An interrupted run redoes at most one slice, and `Apply` is idempotent |
| Failure | A slice is tried 3 times, 10 s apart. Then the run stores `last_error` and exits, and the next run resumes from the cursor. Any other failure after the row is loaded is stored the same way, unless the run was cancelled |

The run holds an advisory lock that every run of release migrations and protocol history and every backfill takes, so only one of them runs at a time, however many migrations a run names. A protocol's current-state migration does not take it. Live ingestion writes only ledgers from the boundary on and the walk writes only ledgers below it, so the two need no coordination. Nothing outside `data-migrate` reads `status`.

## Writes

Live ingest writes each batch of ledgers (one ledger by default, up to `LIVE_PERSIST_MAX_BATCH_SIZE`) through six transactions on separate connections: five siblings stream the bulk tables by `COPY`, and a coordinating transaction writes all current state (contracts, protocol state, every balance table) and the cursor. The siblings commit first without waiting on the WAL flush; the coordinator commits last, synchronously, and its flush covers them. A crash before the first commit loses nothing. A crash between the commits can leave bulk rows above the cursor; startup reconciliation deletes them, and every read query is bounded by the cursor so they are never served. Current state commits with the cursor and is never ahead of it. Details in [ingestion](ingestion.md#live-mode).

Live ingest holds a session-level advisory lock keyed on the network passphrase for its whole life. The lock is what stops two live ingesters from writing the same network. A protocol's current-state run holds its own lock per protocol. Runs of release migrations and protocol history and backfills share one lock, so one of them runs at a time.

## Connections

| Process | Pool | Needs |
|---|---|---|
| `serve` | pgx pool, `QueryExecModeExec` (no server-side prepared statements) | Works behind PgBouncer in transaction pooling. Can target a read replica. |
| `ingest` | pgx pool, at least 7 connections (default 12) | A direct connection or session pooling, because of the advisory lock. Must target the primary. Live persist holds six connections at its commit barrier plus the lock session, and refuses to start with fewer. |

Pool size and lifetimes come from `DB_MAX_CONNS`, `DB_MIN_CONNS`, `DB_MAX_CONN_LIFETIME`, `DB_MAX_CONN_IDLE_TIME`.

## Requirements the migrations assume

| Requirement | Why |
|---|---|
| PostgreSQL 17 | Tested version; CI and the published database image use it |
| TimescaleDB 2.28 or newer, extension already created | Migrations use `CREATE TABLE ... WITH (tsdb.hypertable, ...)` and `enable_chunk_skipping`, and never run `CREATE EXTENSION` |
| `timescaledb.enable_chunk_skipping = on` | `enable_chunk_skipping()` calls fail without it |
| `timescaledb.enable_sparse_index_bloom = on` | `tsdb.sparse_index = 'bloom(...)'` fails without it |

Migrations are forward-only in production. `migrate down` exists for development; see [upgrading](../deploy/upgrading.md).

## Where in the code

| Path | Role |
|---|---|
| `internal/db/migrations/*.sql` | Schema; the hypertable options are in `2025-06-10.2`, `.3`, `.4` |
| `internal/db/migrations/2026-08-21.0-statechanges-account-id-index.sql` | Per-account state-change indexes and the reasoning for them |
| `internal/ingest/timescaledb.go` | Chunk interval, retention, compression tuning, reconcile job |
| `internal/db/migrate.go` | `migrate up` / `down` via sql-migrate |
| `internal/db/utils.go` | Advisory lock helpers |
| `internal/serve/serve.go` (`BuildPoolConfig`) | Exec query mode for PgBouncer |
| `internal/data/ingest_store.go` | Cursor keys |
| `internal/datamigrations/runner.go` | Data migration walk |
| `internal/data/data_migrations.go` | `data_migrations` rows, chunk listing and recompression |

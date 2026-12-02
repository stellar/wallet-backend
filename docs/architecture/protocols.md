# Protocols and protocol migrations

For contributors adding a protocol and operators running a protocol migration. After reading it you can tell how wallet-backend recognizes a protocol's contracts, how it turns their activity into rows, and how a migration fills in history for a protocol added after ingestion started.

## Contents

- [What a protocol is here](#what-a-protocol-is-here)
- [Registration](#registration)
- [Classification](#classification)
- [Processing](#processing)
  - [Processor contract](#processor-contract)
  - [ProtocolDeps](#protocoldeps)
- [Protocol migrations](#protocol-migrations)
  - [History](#history)
  - [Current state](#current-state)
  - [Handoff with live ingestion](#handoff-with-live-ingestion)
  - [Redo](#redo)
- [SEP-41](#sep-41)
- [Where in the code](#where-in-the-code)

## What a protocol is here

A protocol is a family of Soroban contracts that share an interface. wallet-backend identifies the family by the WASM each contract runs, not by a list of addresses. Once a WASM hash belongs to a protocol, every contract deployed with that WASM belongs to it too, and the protocol's code decodes those contracts' events into rows.

Each protocol has two parts:

| Part | Interface | Job |
| --- | --- | --- |
| Validator | `ProtocolValidator` | Decides which WASMs belong to the protocol and writes per-contract metadata. |
| Processor | `ProtocolProcessor` | Turns ledger data for the protocol's contracts into history rows and current-state rows. |

Two protocols ship: SEP-41, the Soroban token interface, with protocol ID `SEP41`, and Blend v2 lending, with protocol ID `BLEND`.

Five tables hold the shared protocol state:

| Table | Holds |
| --- | --- |
| `protocols` | One row per protocol, with `classification_status` and `current_state_migration_status`. Each is `not_started`, `in_progress`, `success` or `failed`. Its `history_migration_status` column is read only when a live ingester first starts on a database whose protocol history an earlier release wrote. |
| `protocol_wasms` | Every WASM hash seen, with `protocol_id` set once classified and NULL otherwise. |
| `protocol_contracts` | Every contract instance seen, with the WASM hash it runs. |
| `ingest_store` | The current-state cursor of each protocol, `protocol_<ID>_current_state_cursor`, next to live ingestion's own cursors. |
| `data_migrations` | The history migration of each protocol, `<protocol>-history`, with its boundary ledger. |

## Registration

A protocol is registered in two places: the database and the binary.

**Database.** Each protocol has an SQL file in `internal/db/migrations/protocols/`. The file inserts the protocol's row and must be idempotent:

```sql
INSERT INTO protocols (id) VALUES ('SEP41') ON CONFLICT (id) DO NOTHING;
```

The files are embedded in the binary. `migrate up` applies the schema migrations first, then runs every protocol file in alphabetical order inside one transaction. The first `data-migrate run` for a protocol runs the same files again before it classifies. There is no tracking table for these files; idempotency is what makes rerunning them safe.

**Binary.** Each protocol lives in its own package. The package's `init()` calls `services.RegisterValidator` and `services.RegisterProcessor` with a factory for each. A blank import of the package runs `init()`. The protocol packages are imported in two places: the ingest service and `data-migrate`. Registering a processor also registers the protocol's history migration, `<protocol>-history`.

The registry is a plain map filled during `init()`. Adding a protocol needs a rebuild and a restart. Live ingestion builds a validator and a processor for every registered protocol at startup, sorted by protocol ID.

## Classification

Classification decides which WASMs belong to which protocol. It runs in two places:

- **Live ingestion**, for every ledger that uploads WASM code or deploys or upgrades a contract.
- **The first `data-migrate run` for a protocol**, for WASMs already stored with a NULL `protocol_id`. It fetches their bytecode from RPC with `getLedgerEntries` in batches of 200. A WASM that RPC cannot return, because it expired or was evicted, is logged and skipped.

```mermaid
flowchart LR
    A[WASM bytecode] --> B[Extract spec]
    B -->|fails| F[Stored unclassified]
    B --> C[Match]
    C --> D[Prefetch via RPC]
    D --> E[Apply in DB tx]
    E --> G[Stamp protocol_id]
```

Legend:

- **Extract spec** compiles the WASM with wazero and decodes its `contractspecv0` custom section. Limits: 2 MiB of bytecode, 10 s to compile, 10,000 spec entries. Spec extraction runs once per WASM, shared by every validator.
- **Stored unclassified** covers a WASM whose spec cannot be read. Its `protocol_wasms` row keeps a NULL `protocol_id`.
- **Match** is a pure signature check against the spec entries. It makes no RPC or database calls.
- **Prefetch** makes the RPC calls the validator needs, such as token metadata. It runs before any database transaction opens. A failed fetch for one contract is logged and left out of the result.
- **Apply** writes the validator's rows inside the batch's coordinating transaction. It gets no RPC handle, so no network call happens while row locks are held.
- **Stamp protocol_id** writes the verdict to `protocol_wasms` in the same transaction.

Validators run in protocol ID order, and the first match wins. A WASM claimed by one protocol is removed from the candidates passed to the next. When two protocols' signatures overlap, the alphabetically earlier ID claims the WASM. Pick an added protocol's ID with that in mind.

Live ingestion builds one plan per persist batch (one ledger by default), before any transaction of the batch opens, and reuses it across retries. A retry never repeats RPC calls. A contract classified in one ledger of a batch is claimed under that binding for every later ledger of the same batch.

Failures increment `wallet_ingestion_wasm_classification_failures_total`. Its `reason` label is `spec_extraction_error` or `validate_error`. Its `protocol_id` label is the validator that was running, or `unknown` when spec extraction failed first. A pass over stored WASMs runs again only while the protocol's `classification_status` is not `success`.

The pass over stored WASMs sets `classification_status` to `in_progress` at the start and to `success` or `failed` at the end. A `data-migrate run` for a protocol runs it while the status is not `success`, and needs `--rpc-url` for it. A protocol migration does not start until classification is `success`.

## Processing

During live ingestion each processor runs inside the batch's coordinating transaction, ledger by ledger in order; its history rows go through the `state_changes` sibling transaction of the same commit set (see [ingestion](ingestion.md#live-mode)).

For each protocol and each ledger `N`, live ingestion:

1. Writes history when the protocol's history has a boundary ledger at or below `N`.
2. Tries a compare-and-swap (CAS) on the protocol's current-state cursor, from `N-1` to `N`.
3. Skips the protocol when it writes neither. That happens while a current-state migration still owns the cursor, or while the protocol is not turned on.
4. Otherwise resets the processor, calls `ProcessLedger`, then calls `PersistHistory` if it writes history and `PersistCurrentState` if the current-state CAS won.

Live ingestion learns history boundaries at startup and after every batch it persists: a history migration that a run asked for gets the next ledger as its boundary. It only tries a CAS on a current-state cursor row that exists. It reads which rows exist at startup and checks the missing ones again after every batch. A protocol that is not turned on costs one small lookup per batch for its history and one for its current state. A cursor row that disappears after it existed is treated as an incident. The batch fails with a permanent error rather than skipping the protocol.

The processor sees the protocol's contracts that emitted events in the ledger, plus contracts classified in the same ledger. A processor that returns true from `RequiresContractData` also gets the ledger's ContractData changes and the protocol's full contract list.

### Processor contract

| Rule | Why |
| --- | --- |
| `StateChangeOrdinalBase` returns a positive multiple of 2^40, unique per processor, never changed. | `state_changes` rows from different writers share an operation. Each writer numbers its rows inside its own range, so IDs never collide. The indexer uses base 0. SEP-41 uses 1 × 2^40. Startup fails on a zero, misaligned or duplicate base. |
| State changes within one transaction-and-operation group come out in the same order on every run. | `state_change_id` must be identical when a ledger is processed again. Sort a group by a deterministic key before assigning IDs if needed. |
| Folding many ledgers then persisting once gives the same rows as persisting each ledger. | A current-state migration commits a window of ledgers at a time. A protocol that cannot meet this must be migrated with `--window-size=1`. |
| `WipeCurrentState` deletes only the protocol's current-state tables. | `contract_tokens`, `protocol_wasms` and `protocol_contracts` belong to classification, and nothing rebuilds them. |

### ProtocolDeps

Factories receive one `ProtocolDeps` value. Adding a protocol needs no extra wiring in `cmd/` or `internal/ingest/`.

| Field | Contents |
| --- | --- |
| `NetworkPassphrase` | The network passphrase. |
| `Models` | All data models. |
| `RPCService` | The RPC client. Nil in `data-migrate` runs, so factories must handle nil. |
| `ContractMetadataService` | Runs read-only contract calls through RPC simulation. Nil in a history migration, and in a current-state migration without `--rpc-url`. |
| `MetricsService` | The Prometheus metrics. |

## Protocol migrations

A protocol turned on after ingestion started has no rows for the ledgers already ingested. Two data migrations fill them, one for each kind of row. An operator runs both with `data-migrate run`. See [data migrations](../deploy/data-migrations.md#turning-on-a-protocol).

| Migration | Builds | Order | Progress kept in |
| --- | --- | --- | --- |
| `<protocol>-history` | `state_changes` rows for the protocol | Newest first, from the boundary ledger down to `oldest_ingest_ledger` | The migration's row in `data_migrations` |
| `<protocol>-current-state` | The protocol's current-state tables, such as balances | Oldest first, from `--start-ledger` until live ingestion takes over | `protocol_<ID>_current_state_cursor` in `ingest_store` |

Current state is a running total of deltas. A current-state migration must start at or before the first ledger that touched any of the protocol's contracts, or the totals are wrong. History rows of a ledger depend on that ledger alone, so history is written like any other data migration.

Order of operations:

1. Run `migrate up` with a binary that contains the protocol. This registers the protocol row.
2. Run live ingestion with that binary. Both migrations depend on it, as explained below.
3. Run `data-migrate run <protocol>-current-state --start-ledger <LEDGER>` and, in a second process, `data-migrate run <protocol>-history`. The first run for the protocol classifies its stored WASMs first.

### History

1. **Request.** The run inserts the migration's row in `data_migrations` with no boundary ledger.
2. **Boundary.** The live ingester looks for requested history migrations at startup and after every batch it persists. It sets the boundary to the next ledger it writes, and from that ledger on writes the protocol's history rows in the same transactions as the rest of the ledger.
3. **Rewrite.** The run waits for the boundary, then goes through the data migration runner: below the boundary, newest first, in slices split between workers, under the lock it shares with dated migrations and backfill. For each batch it deletes the protocol's rows for those ledgers, inside the protocol's `state_change_id` range, and inserts the rows it extracted, in one transaction. A second run over the same ledgers leaves the same rows.
4. **Done.** At `oldest_ingest_ledger` the migration is `done`.

The run reads the protocol's contracts once, at the first ledger with contract events, and processes every ledger against that list. Live ingestion writes only from the boundary on and the run writes only below it, so the two need no cursor. A backfill writes the history rows of every protocol whose history has a boundary, for the ledgers it ingests.

### Current state

1. **Validate.** Every protocol must have a registered processor, exist in `protocols` and have `classification_status = success`. A protocol whose current-state status is already `success` is skipped.
2. **Lock.** The run takes a PostgreSQL advisory lock per protocol, with `pg_try_advisory_lock` on one dedicated connection. If the lock is held, the run exits with an error.
3. **Mark.** The status becomes `in_progress`.
4. **Initialize the cursor.** A missing cursor row is created at the start ledger minus one. Live ingestion sees the row after the next batch it persists.
5. **Fold.** Each ledger is fetched once and handed to every protocol in the run. Contract membership is reread at the start of every window, so contracts that live ingestion classifies during the run are included.
6. **Commit a window.** One transaction does a CAS on the cursor, from the window's start minus one to its end, and persists the folded rows. The transaction uses `synchronous_commit = off`, since a lost commit is replayed from the cursor.
7. **Hand off.** A failed CAS means live ingestion has taken the cursor. The window is discarded and that protocol is done.
8. **Mark.** Status becomes `success`. On error or SIGTERM, protocols that already handed off are marked `success` and the rest `failed`.

A run that stops partway resumes from its cursor on the next run.

### Handoff with live ingestion

The two writers of current state never coordinate directly. The cursor CAS decides which writer lands each ledger. A gate makes the migration wait for live ingestion at the tip.

```mermaid
sequenceDiagram
    participant M as current-state run
    participant DB as ingest_store
    participant L as Live ingest
    M->>DB: CAS cursor, commit window
    M->>DB: Read live cursor
    Note over M: Wait at frontier
    L->>DB: CAS N-1 to N
    DB-->>L: Won
    L->>DB: Persist ledger N
    M->>DB: CAS for ledger N
    DB-->>M: Lost
    Note over M: Handed off, exit
```

Legend:

- **CAS cursor, commit window.** The migration commits its open window before it reads live ingestion's position. The protocol cursor then sits exactly at the last ledger the migration folded.
- **Read live cursor.** The migration folds ledger `N` only after live ingestion's `latest_ingest_ledger` reaches `N`. Live ingestion commits each ledger's contract classifications in the same transaction as that cursor. So the migration never folds a ledger whose classifications are not yet visible.
- **Wait at frontier.** At the tip the migration polls live ingestion's cursor every second. With live ingestion stopped, the migration waits here and does not finish.
- **CAS N-1 to N.** Live ingestion reaches `N`, finds the protocol cursor at `N-1`, and wins. From here on it writes the protocol's current state itself.
- **CAS for ledger N, Lost.** The migration's next commit expects `N-1` and finds `N`. It discards its window and marks the protocol handed off.

While the migration is behind, live ingestion's CAS fails on every ledger and it skips the protocol's current state. Nothing is lost: the migration folds those ledgers later.

### Redo

`--redo` writes a protocol migration again, also when it is done.

| Migration | What it does | Then |
| --- | --- | --- |
| `<protocol>-history` | Sets the cursor above `latest_ingest_ledger` and the status to `pending`. Nothing is deleted up front: each batch replaces its own ledgers. | A normal history run over every ledger ingested so far, also the ones live ingestion wrote. |
| `<protocol>-current-state` | One transaction resets the cursor to `--start-ledger - 1`, resets the status, and truncates the protocol's current-state tables. It refuses to run while the status is `in_progress`, since that points to a run that is still going or died without marking itself. | A normal current-state run from `--start-ledger`. |

The current-state wipe runs on the connection that holds the advisory lock. If that session dies, the wipe cannot commit under a lock another run has since taken.

The current-state wipe holds the cursor row lock that every live ledger transaction needs. Live ingestion stalls for all protocols until it commits. The transaction sets `lock_timeout = 5s`, so a long API read on the tables makes it fail fast. Run it again when that happens. It is safe to run again after a failure.

## SEP-41

**Match.** A WASM is SEP-41 when its spec has every function below with the exact argument names and types.

| Function | Inputs |
| --- | --- |
| `balance` | `id: Address` |
| `allowance` | `from: Address, spender: Address` |
| `decimals`, `name`, `symbol` | none |
| `approve` | `from: Address, spender: Address, amount: i128, expiration_ledger: u32` |
| `transfer` | `from: Address, to: Address, amount: i128`, or `to_muxed: MuxedAddress` in place of `to` |
| `transfer_from` | `spender: Address, from: Address, to: Address, amount: i128` |
| `burn` | `from: Address, amount: i128` |
| `burn_from` | `spender: Address, from: Address, amount: i128` |

Stellar Asset Contracts run no WASM, so they never classify as SEP-41. Their balances live in separate tables.

**Metadata.** Prefetch calls `name()`, `symbol()` and `decimals()` through RPC simulation, 20 contracts per batch with a 2 s pause between batches. Apply writes them to `contract_tokens` with `type = 'sep41'`. A contract whose metadata is already stored is never fetched again. A failed fetch is skipped for 5 minutes. Values are rejected when `decimals` is above 70, `name` is longer than 128 bytes, `symbol` is longer than 32 bytes, or a string is not valid UTF-8 or contains a NUL byte. A rejected or failed fetch still writes a default row, filled on a later classification pass.

**Events.** The processor reads events from contracts classified as SEP-41 and ignores the rest. Events from failed transactions never reach it.

| Event | Topics | Data | State change | Balance effect |
| --- | --- | --- | --- | --- |
| `transfer` | `from, to` | `i128`, or map with `amount` and `to_muxed_id` | `BALANCE` `DEBIT` for `from`, `BALANCE` `CREDIT` for `to` | `from` down, `to` up |
| `mint` | `to`, or `admin, to` | `i128`, or map with `amount` and `to_muxed_id` | `BALANCE` `MINT` | `to` up |
| `burn` | `from` | `i128`, or map with `amount` | `BALANCE` `BURN` | `from` down |
| `clawback` | `from`, or `admin, from` | `i128`, or map with `amount` | `BALANCE` `BURN` | `from` down |
| `approve` | `from, spender` | `[amount, live_until_ledger]`, or map with both | `ALLOWANCE` `UPDATE` | sets the allowance |

Map-form data must use Symbol keys, with no duplicates. Extra keys are allowed. A malformed event is logged and skipped, and the rest of the ledger still processes. Other events from a SEP-41 contract are ignored.

Events are folded in transaction order. That matters for `approve`, where the last write wins.

**Current-state tables.**

| Table | Key | Written as |
| --- | --- | --- |
| `sep41_balances` | `account_id, contract_id` | Deltas added to the stored balance on the server side. |
| `sep41_allowances` | `owner_id, spender_id, contract_id` | The latest `approve` replaces the row. An amount of 0 deletes it. Expired rows are deleted on each persist, and readers hide grants whose `expiration_ledger` has passed. |

Both tables reference `contract_tokens.id`. A current-state redo truncates both and leaves `contract_tokens` alone.

## Where in the code

| Path | Role |
| --- | --- |
| `internal/services/protocol_validator.go` | `ProtocolValidator` interface and `WasmSpecExtractor`. |
| `internal/services/protocol_validation_dispatch.go` | `PrepareClassification` and `ApplyClassificationPlan`: first-match-wins and the RPC/DB split. |
| `internal/services/protocol_processor.go` | `ProtocolProcessor` interface, staging modes, determinism rules. |
| `internal/services/protocol_deps.go` | `ProtocolDeps`. |
| `internal/services/validator_registry.go`, `processor_registry.go` | Registries and the ordinal base check. |
| `internal/db/migrations/protocols/` | Protocol registration SQL and its runner. |
| `internal/db/migrations/2026-03-09.0-protocols.sql`, `2026-03-09.1-protocol_wasms_and_contracts.sql` | Protocol tables. |
| `internal/services/protocol_setup.go` | Classification of stored WASMs on the first run for a protocol. |
| `internal/services/ingest_live.go` | Live classification, history boundaries, and the per-ledger current-state cursor CAS. |
| `internal/services/protocol_history.go` | `<protocol>-history` data migration. |
| `internal/datamigrations/runner.go` | The runner every history migration goes through. |
| `internal/services/protocol_migrate.go`, `protocol_migrate_current_state.go` | Current-state engine: fold loop, frontier gate, window commit, handoff. |
| `internal/services/protocol_migrate_lock.go` | Per-protocol current-state advisory locks. |
| `internal/services/protocol_migrate_current_state_rebuild.go` | `--redo` for current state. |
| `internal/indexer/types/types.go` | `state_change_id` namespace bases. |
| `internal/services/sep41/` | SEP-41 validator, processor, event parsing, metadata fetch. |
| `internal/services/blend/` | Blend validator and processor. |
| `internal/data/sep41/` | SEP-41 balance and allowance models, current-state wipe. |
| `cmd/data_migrate.go`, `cmd/data_migrate_protocols.go` | `data-migrate` and its flags. |
| `internal/metrics/migration.go` | `wallet_data_migration_current_state_*` metrics. |

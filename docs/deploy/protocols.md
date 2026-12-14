# Protocols

Step 3 of [deploying wallet-backend](README.md), and the page to return to when a release adds a protocol. After it a protocol's contracts are classified and its history and current state are filled for the ledgers already in the database. Live ingestion then keeps them current.

## Contents

- [What a protocol is](#what-a-protocol-is)
- [Turning a protocol on](#turning-a-protocol-on)
- [Order of operations](#order-of-operations)
- [Where in the code](#where-in-the-code)

## What a protocol is

A protocol is a family of Soroban contracts that share an interface. wallet-backend recognizes the family by the WASM each contract runs, and decodes those contracts' activity into two kinds of rows:

| Kind | Where | Example |
| --- | --- | --- |
| History | `state_changes` | A SEP-41 transfer as a debit and a credit |
| Current state | The protocol's own tables | `sep41_balances`, `blend_positions` |

This release knows two protocols:

| Protocol ID | Contracts | Current-state tables |
| --- | --- | --- |
| `SEP41` | Soroban tokens that implement the SEP-41 interface and are not Stellar Asset Contracts | `sep41_balances`, `sep41_allowances` |
| `BLEND` | Blend v2 lending pools and the Blend v2 backstop | `blend_pools`, `blend_reserves`, `blend_positions`, `blend_backstop_pools`, `blend_backstop_positions`, `blend_emissions`, `blend_reserve_emissions`, `blend_pool_claimed`, `blend_backstop_claimed`, `blend_auctions`, `blend_oracle_prices` |

Classification decides which WASMs belong to a protocol. Live ingestion classifies the contracts deployed or upgraded in each ledger it writes. Contracts that were on chain before the live ingester knew the protocol are classified by the first `data-migrate run` for that protocol, which reads their WASM over RPC.

## Turning a protocol on

Live ingestion writes nothing for a protocol until it is turned on. Each kind of row is turned on by running its data migration:

| Data migration | Fills | Runs |
| --- | --- | --- |
| `<protocol>-history`, for example `sep41-history` | The protocol's history for the ledgers already ingested | Newest first, below the ledger where the live ingester starts writing the protocol's history |
| `<protocol>-current-state`, for example `sep41-current-state` | The protocol's current-state tables | Oldest first from `--start-ledger`, until the live ingester takes over |

The two run as separate commands and can run at the same time. The commands, settings, monitoring and failures are in [data migrations](data-migrations.md#turning-on-a-protocol).

| You have | You run |
| --- | --- |
| A fresh install | Both migrations for each protocol you serve. [Install](install.md) and [Ingest](ingest.md) already did steps 1 and 2 of [Order of operations](#order-of-operations); start at step 3 |
| A release that adds a protocol to a populated database | Every step in [Order of operations](#order-of-operations) |
| Wrong data for a protocol that already ran, or contracts that classification missed | The matching migration with `--redo` and `RPC_URL`. See [data migrations](data-migrations.md#writing-a-protocol-again-with---redo) |

## Order of operations

1. Apply migrations with the release binary. `migrate up` also inserts the protocol's row into `protocols`.

   ```bash
   DATABASE_URL=<DATABASE_URL> wallet-backend migrate up
   ```

   Verify: `SELECT id, classification_status FROM protocols;` lists the protocol.

2. Restart live ingestion on the release binary. Leave it running: both migrations need it to finish.

3. Turn on the protocol's current state. Pick a start ledger at or before the first ledger in which any of the protocol's contracts changed state.

   ```bash
   DATABASE_URL=<DATABASE_URL> NETWORK_PASSPHRASE=<NETWORK_PASSPHRASE> RPC_URL=<RPC_URL> \
     LEDGER_BACKEND_TYPE=datastore DATASTORE_BUCKET_PATH=<DATASTORE_BUCKET_PATH> \
     wallet-backend data-migrate run sep41-current-state --start-ledger <LEDGER>
   ```

4. Turn on the protocol's history, in a second process. It can run while step 3 runs.

   ```bash
   DATABASE_URL=<DATABASE_URL> NETWORK_PASSPHRASE=<NETWORK_PASSPHRASE> RPC_URL=<RPC_URL> \
     LEDGER_BACKEND_TYPE=datastore DATASTORE_BUCKET_PATH=<DATASTORE_BUCKET_PATH> \
     wallet-backend data-migrate run sep41-history
   ```

   Verify: both processes exit with status 0, and `data-migrate status` shows `sep41-history` and `sep41-current-state` as `done`.

`RPC_URL` is needed by the first run for a protocol and by `--redo`, which classify its contracts. Replace `sep41` with `blend` for Blend.

Next: [start the API](serve.md).

## Where in the code

| Path | Role |
| --- | --- |
| `cmd/data_migrate_protocols.go` | Protocol names, classification on the first run, current-state runs |
| `internal/services/protocol_setup.go` | Classification of contracts already on chain |
| `internal/services/protocol_history.go` | `<protocol>-history` |
| `internal/services/protocol_migrate.go` | `<protocol>-current-state`: loop, gating, handoff |
| `internal/services/ingest_live.go` | Live classification, history boundary, current-state cursor checks |
| `internal/services/sep41/`, `internal/services/blend/` | The two protocols |
| `internal/db/migrations/protocols/` | Protocol registration |

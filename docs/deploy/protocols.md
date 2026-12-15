# Protocols

Step 3 of the [deployment of wallet-backend](README.md). Also use this page when a release adds a protocol. It tells you how to turn on a protocol and how to write the data of a protocol again. The words and the commands are the same as in [data migrations](data-migrations.md).

## Contents

- [What a protocol is](#what-a-protocol-is)
- [Turn on a protocol](#turn-on-a-protocol)
- [Write the data of a protocol again](#write-the-data-of-a-protocol-again)
- [How a run finds the contracts of a protocol](#how-a-run-finds-the-contracts-of-a-protocol)
- [Where in the code](#where-in-the-code)

## What a protocol is

A protocol is a family of Soroban contracts that have the same interface. wallet-backend finds the family from the WASM that each contract runs. It writes the activity of these contracts as two types of rows:

| Type | Where | Example |
| --- | --- | --- |
| History | `state_changes` | A SEP-41 transfer as a debit and a credit |
| Current state | The tables of the protocol | `sep41_balances`, `blend_positions` |

This release knows two protocols:

| Protocol ID | Names of its migrations | Contracts | Current-state tables |
| --- | --- | --- | --- |
| `SEP41` | `sep41-history`, `sep41-current-state` | Soroban tokens that use the SEP-41 interface and are not Stellar Asset Contracts | `sep41_balances`, `sep41_allowances` |
| `BLEND` | `blend-history`, `blend-current-state` | Blend v2 lending pools and the Blend v2 backstop | `blend_pools`, `blend_reserves`, `blend_positions`, `blend_backstop_pools`, `blend_backstop_positions`, `blend_emissions`, `blend_reserve_emissions`, `blend_pool_claimed`, `blend_backstop_claimed`, `blend_auctions`, `blend_oracle_prices` |

Live ingestion writes nothing for a protocol until you turn it on. Each type of row has its own protocol migration. For a comparison of the two, see [The migrations side by side](data-migrations.md#the-migrations-side-by-side).

## Turn on a protocol

A protocol has two migrations. Run the two. You can run them at the same time as two processes.

| You have | Start at |
| --- | --- |
| A new installation. [Install](install.md) and [Ingest](ingest.md) did steps 1 and 2 | Step 3 |
| A database with data, and a release that adds a protocol | Step 1 |

The commands use SEP-41. For Blend, use `blend` in place of `sep41`.

1. Apply the schema migrations with the release binary. `migrate up` also adds the row of the protocol to `protocols`.

   ```bash
   DATABASE_URL=<DATABASE_URL> wallet-backend migrate up
   ```

   Make sure that `SELECT id, classification_status FROM protocols;` shows the protocol.

2. Start the live ingester on the release binary. Keep it in operation. The two migrations cannot finish without it.

3. Set `RPC_URL`. The first run for a protocol finds the contracts of the protocol, and it reads their bytecode from RPC. The run reads the ledgers from the datastore, not from RPC.

4. Run the protocol history.

   ```bash
   DATABASE_URL=<DATABASE_URL> NETWORK_PASSPHRASE=<NETWORK_PASSPHRASE> RPC_URL=<RPC_URL> \
     LEDGER_BACKEND_TYPE=datastore DATASTORE_BUCKET_PATH=<DATASTORE_BUCKET_PATH> \
     wallet-backend data-migrate run sep41-history
   ```

   > **CAUTION:** Do not use a start ledger that is after the first change of state. The balances and the positions will then be incorrect.

5. Find the first ledger in which a contract of the protocol changed state. Use that ledger or a ledger before it as the start ledger. The ledger source must have the start ledger. Usually this makes `LEDGER_BACKEND_TYPE=datastore` necessary.

6. In a second process, run the protocol current state. It can run while the history run continues.

   ```bash
   DATABASE_URL=<DATABASE_URL> NETWORK_PASSPHRASE=<NETWORK_PASSPHRASE> RPC_URL=<RPC_URL> \
     LEDGER_BACKEND_TYPE=datastore DATASTORE_BUCKET_PATH=<DATASTORE_BUCKET_PATH> \
     wallet-backend data-migrate run sep41-current-state --start-ledger <LEDGER>
   ```

7. Make sure that the two processes stop with exit status 0. Run `data-migrate status`. Make sure that `sep41-history` and `sep41-current-state` show `done`.

To turn on two protocols, you can give the two history names in one command: `data-migrate run sep41-history blend-history`. You can give the two current-state names in a different command: `data-migrate run sep41-current-state blend-current-state --start-ledger <LEDGER>`. Each run then reads each ledger one time for all of its names.

If a run stops, start the same command again. For the messages and what to do, see [If a run stops](data-migrations.md#if-a-run-stops).

Subsequent step: [start the API](serve.md).

## Write the data of a protocol again

Use `--redo` in these conditions:

- A release corrects how the service calculates the rows of a protocol.
- The rows of a protocol are incorrect.
- The first run did not find some contracts, because RPC did not give their bytecode or the validator failed on them.

`--redo` is not available for release migrations. A correction to a release migration comes as a new release migration. For each effect of `--redo`, see [The effects of --redo](data-migrations.md#the-effects-of---redo).

1. Set `RPC_URL`. Each `--redo` finds the contracts of the protocol again, and it reads their bytecode from RPC.

2. Run `data-migrate status`. If `sep41-history` is not `done`, run `data-migrate run sep41-history` until it is `done`. A `--redo` of a history that is not done continues from the cursor. It does not write the ledgers above the cursor again.

3. Run the protocol history again.

   ```bash
   wallet-backend data-migrate run sep41-history --redo
   ```

   > **CAUTION:** Expect empty or incomplete current state for the protocol in the API until step 4 is complete. Live ingestion also waits, for all protocols, until the delete of the current state commits.

4. In a second process, run the protocol current state again.

   ```bash
   wallet-backend data-migrate run sep41-current-state --redo --start-ledger <LEDGER>
   ```

5. Run `data-migrate status`. Make sure that the two migrations show `done`.

The two commands use the same settings as in [Turn on a protocol](#turn-on-a-protocol). You can run only one of them if only one type of row is incorrect.

A `--redo` of a history that is `done` reads and writes all ledgers in the database again. It is the same quantity of work as the first history run. The search for contracts always comes with a `--redo`. Thus, to get the contracts that the first run did not find, you must do a full `--redo`.

## How a run finds the contracts of a protocol

The search for contracts decides which WASM hashes are part of a protocol. Live ingestion examines the contracts that are deployed or upgraded in each ledger that it writes. The first `data-migrate run` for a protocol examines the contracts that were on the chain before that.

| Subject | Behavior |
| --- | --- |
| When it occurs | Before the migration starts, if the search for the protocol did not succeed before. With `--redo`, each time |
| What it reads | The WASM hashes in `protocol_wasms` that are not part of a protocol. It gets their bytecode from `RPC_URL` with `getLedgerEntries`, and runs the validator of the protocol on them |
| Bytecode that RPC cannot give | The run skips it. This occurs when the entry expired or was evicted |
| `RPC_URL` | Necessary, also with the `datastore` backend |
| Log lines | `classifying the contracts of <ID>`, and then `Protocol setup completed successfully for protocols: [<ID>]` |
| After it succeeds | `classification_status` is `success`. A subsequent run without `--redo` does not do the search again |

## Where in the code

| Path | Role |
| --- | --- |
| `cmd/data_migrate_protocols.go` | Protocol names, the search for contracts on the first run, current-state runs |
| `internal/services/protocol_setup.go` | The search for contracts that were on the chain before |
| `internal/services/protocol_history.go` | `<protocol>-history` |
| `internal/services/protocol_migrate.go` | `<protocol>-current-state`: the run, the wait for live ingestion, the handoff |
| `internal/services/ingest_live.go` | Live search for contracts, the history boundary ledger, current-state cursor checks |
| `internal/services/sep41/`, `internal/services/blend/` | The two protocols |
| `internal/db/migrations/protocols/` | Registration of protocols |

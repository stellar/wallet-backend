-- +migrate Up notransaction

-- Index on the transactions partition column. Two queries read the oldest
-- ingested ledger with ORDER BY ledger_created_at ASC LIMIT 1: backfill gap
-- detection and the hourly reconcile_oldest_cursor job. They consume this
-- index's ordering: with it the planner walks the chunks in time order and
-- stops at the first row; without it, it reads the first row of every chunk.
--
-- The index is built one chunk at a time, each in its own transaction, so
-- writes to transactions wait only while their own chunk is indexed. That
-- cannot run inside a transaction, hence notransaction.
--
-- A build that stops partway leaves the index marked invalid, and IF NOT
-- EXISTS would then keep it. Drop an invalid index first so a rerun of this
-- migration rebuilds it on every chunk.

-- +migrate StatementBegin
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_index
        WHERE indexrelid = to_regclass('transactions_ledger_created_at_idx')
          AND NOT indisvalid
    ) THEN
        DROP INDEX transactions_ledger_created_at_idx;
    END IF;
END
$$;
-- +migrate StatementEnd

CREATE INDEX IF NOT EXISTS transactions_ledger_created_at_idx
    ON transactions (ledger_created_at DESC)
    WITH (timescaledb.transaction_per_chunk);

-- +migrate Down

DROP INDEX IF EXISTS transactions_ledger_created_at_idx;

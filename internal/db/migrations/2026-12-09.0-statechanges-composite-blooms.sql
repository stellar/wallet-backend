-- +migrate Up

-- Two lookups on state_changes carry no account_id and so cannot use the
-- segment index: BatchGetByToID matches (ledger_created_at, to_id) and
-- BatchGetByOperationID matches (ledger_created_at, operation_id). A composite
-- bloom per lookup lets a compressed chunk skip the batches that cannot hold
-- the key. They must be composite: a single-column bloom is rejected on an
-- orderby column, and to_id and operation_id stay in orderby so a top-N
-- account page reads the first batch of a segment without a sort.
--
-- The setting applies to chunks compressed from here on. Chunks compressed
-- earlier keep the filters they have until they are recompressed.
--
-- The change is instant but takes an ACCESS EXCLUSIVE lock on state_changes.
-- While it waits for an open transaction on the table, every later read and
-- every ingest COPY waits behind it. The lock timeout bounds that wait: the
-- migration fails instead, and the next run tries again.
SET LOCAL lock_timeout = '5s';

ALTER TABLE state_changes SET (
    timescaledb.sparse_index = 'bloom(ledger_created_at, to_id),bloom(ledger_created_at, operation_id),bloom(state_change_category),bloom(state_change_reason)'
);

-- +migrate Down

SET LOCAL lock_timeout = '5s';

ALTER TABLE state_changes SET (
    timescaledb.sparse_index = 'bloom(state_change_category),bloom(state_change_reason)'
);

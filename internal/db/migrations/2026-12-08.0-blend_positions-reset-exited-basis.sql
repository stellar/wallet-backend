-- +migrate Up

-- Ingestion resets a Blend position's cost basis when that side of the position
-- is fully exited at the end of a ledger: net_supplied when the account holds no
-- supply and no collateral bTokens in the reserve, net_borrowed when it holds no
-- liability dTokens. Rows written before that reset existed can still carry the
-- basis of an exited position; this clears it. Data only, safe to re-run, and a
-- no-op on a database with no Blend rows.
UPDATE blend_positions SET net_supplied = '0'
    WHERE supply_b_tokens = '0' AND collateral_b_tokens = '0' AND net_supplied <> '0';

UPDATE blend_positions SET net_borrowed = '0'
    WHERE liability_d_tokens = '0' AND net_borrowed <> '0';

-- +migrate Down

-- Nothing to do: the cleared basis values cannot be restored.

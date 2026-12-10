-- +migrate Up

-- A fully exited side of a Blend position has a cost basis of 0: net_supplied
-- when the account holds no supply and no collateral bTokens in the reserve,
-- net_borrowed when it holds no liability dTokens. Rows written by an earlier
-- release can still carry a basis on an exited side; this clears it. Rows with
-- past partial withdrawals or repayments are only corrected by rebuilding Blend
-- current state. Data only, safe to re-run, and a no-op on a database with no
-- Blend rows.
UPDATE blend_positions SET net_supplied = '0'
    WHERE supply_b_tokens = '0' AND collateral_b_tokens = '0' AND net_supplied <> '0';

UPDATE blend_positions SET net_borrowed = '0'
    WHERE liability_d_tokens = '0' AND net_borrowed <> '0';

-- +migrate Down

-- Nothing to do: the cleared basis values cannot be restored.

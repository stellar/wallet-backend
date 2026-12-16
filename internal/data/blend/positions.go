// Package blend provides data access for Blend v2 lending protocol state:
// per-pool-per-user positions, reserve config/rates, backstop positions, and
// emissions. This file covers the positions model.
package blend

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/stellar/wallet-backend/internal/indexer/types"
	"github.com/stellar/wallet-backend/internal/metrics"
	"github.com/stellar/wallet-backend/internal/utils"
)

// positionsTable is the metrics label for blend_positions queries.
const positionsTable = "blend_positions"

// rateScalar is Blend v2's 12-decimal fixed-point base for b_rate/d_rate,
// inlined into SQL that converts protocol-token amounts to underlying.
// Pinned against blend-contracts-v2 in Task 3.0.
const rateScalar = "1000000000000"

// PoolUserKey identifies a single (pool, user) position group for deletion.
type PoolUserKey struct {
	Pool, User string // Pool: C-address, User: G-address
}

// Position is a full row of blend_positions, mirroring every column. Writers
// operate on the narrower structs below instead; this type exists for PR5
// readers to scan a full row into.
type Position struct {
	PoolContractID     types.AddressBytea
	UserAccountID      types.AddressBytea
	ReserveIndex       int32
	SupplyBTokens      string
	CollateralBTokens  string
	LiabilityDTokens   string
	NetSupplied        string
	NetBorrowed        string
	LastModifiedLedger uint32
}

// PositionPresence carries the set of reserve indexes still present in a user's
// Positions entry for a pool, so absent indexes can be zeroed (leaving one
// reserve keeps its row, with zero token columns, while the entry exists).
type PositionPresence struct {
	Pool, User     string
	PresentIndexes []int32
	LedgerNumber   uint32
}

// PositionSnapshot is a last-write-wins snapshot of current token holdings for
// one (pool, user, reserve_index). It never touches the net_supplied/net_borrowed
// cost-basis columns.
type PositionSnapshot struct {
	Pool, User        string
	ReserveIndex      int32
	SupplyBTokens     string
	CollateralBTokens string
	LiabilityDTokens  string
	LedgerNumber      uint32
}

// BasisChange is what one batch does to one cost-basis column:
//
//	new = old × Factor + Add + AddTokens × rate
//
// Factor is the share of the stored cost basis that stays (1 when nothing left
// the position, 0 after a full exit). Add is underlying that came in. AddTokens
// is protocol tokens that came in without an underlying amount of their own (a
// liquidator's fill), valued at the reserve's rate when the batch is written.
// All three are decimal strings; the result is rounded to a whole number.
type BasisChange struct {
	Factor    string
	Add       string
	AddTokens string
}

// PositionBasisUpdate is one batch's change to both cost-basis columns of one
// (pool, user, asset): Supplied for net_supplied (valued at b_rate), Borrowed
// for net_borrowed (valued at d_rate).
type PositionBasisUpdate struct {
	Pool, User, Asset string
	Supplied          BasisChange
	Borrowed          BasisChange
	LedgerNumber      uint32
}

// PositionModelInterface exposes Blend v2 position storage operations.
type PositionModelInterface interface {
	// DeleteByPoolUser removes every reserve row for the given (pool, user) pairs.
	// Used when a Positions entry is removed entirely (full exit).
	DeleteByPoolUser(ctx context.Context, dbTx pgx.Tx, keys []PoolUserKey) error
	// ZeroAbsentReserves zeroes the token columns (supply/collateral/liability) of
	// any existing row whose reserve_index is not present in PresentIndexes. Cost
	// basis (net_supplied/net_borrowed) is left untouched.
	ZeroAbsentReserves(ctx context.Context, dbTx pgx.Tx, presences []PositionPresence) error
	// BatchUpsertSnapshots upserts current token holdings. Cost-basis columns are
	// left at their existing (or default) value.
	BatchUpsertSnapshots(ctx context.Context, dbTx pgx.Tx, rows []PositionSnapshot) error
	// BatchApplyCostBasis applies each update's change to net_supplied and
	// net_borrowed server-side, resolving the update's asset to a reserve_index
	// via blend_reserves.
	BatchApplyCostBasis(ctx context.Context, dbTx pgx.Tx, updates []PositionBasisUpdate) error
}

// PositionModel implements PositionModelInterface against blend_positions.
type PositionModel struct {
	DB      *pgxpool.Pool
	Metrics *metrics.DBMetrics
}

var _ PositionModelInterface = (*PositionModel)(nil)

// addressToBytes converts a strkey address (G... or C...) to the 33-byte BYTEA
// representation used by the address columns, identically to how sep41 models
// convert AddressBytea at the write boundary.
func addressToBytes(addr string) ([]byte, error) {
	raw, err := types.AddressBytea(addr).Value()
	if err != nil {
		return nil, fmt.Errorf("converting address %s to bytes: %w", addr, err)
	}
	b, ok := raw.([]byte)
	if !ok {
		return nil, fmt.Errorf("converting address %s to bytes: expected []byte, got %T", addr, raw)
	}
	return b, nil
}

// presentIndexesCSV joins reserve indexes into a comma-separated string for the
// ZeroAbsentReserves query, which unpacks it server-side via string_to_array.
// An empty slice yields "", and string_to_array(”, ',') yields an empty array
// — i.e. every reserve_index is considered absent.
func presentIndexesCSV(indexes []int32) string {
	if len(indexes) == 0 {
		return ""
	}
	parts := make([]string, len(indexes))
	for i, idx := range indexes {
		parts[i] = strconv.FormatInt(int64(idx), 10)
	}
	return strings.Join(parts, ",")
}

// DeleteByPoolUser removes every blend_positions row for the given (pool, user) pairs.
func (m *PositionModel) DeleteByPoolUser(ctx context.Context, dbTx pgx.Tx, keys []PoolUserKey) error {
	if len(keys) == 0 {
		return nil
	}

	start := time.Now()

	pools := make([][]byte, len(keys))
	users := make([][]byte, len(keys))
	for i, k := range keys {
		poolBytes, err := addressToBytes(k.Pool)
		if err != nil {
			return fmt.Errorf("converting pool address for delete: %w", err)
		}
		userBytes, err := addressToBytes(k.User)
		if err != nil {
			return fmt.Errorf("converting user address for delete: %w", err)
		}
		pools[i] = poolBytes
		users[i] = userBytes
	}

	const deleteQuery = `
		DELETE FROM blend_positions
		WHERE (pool_contract_id, user_account_id) IN (SELECT * FROM UNNEST($1::bytea[], $2::bytea[]))`
	if _, err := dbTx.Exec(ctx, deleteQuery, pools, users); err != nil {
		m.Metrics.QueryErrors.WithLabelValues("DeleteByPoolUser", positionsTable, utils.GetDBErrorType(err)).Inc()
		return fmt.Errorf("deleting blend positions: %w", err)
	}

	duration := time.Since(start).Seconds()
	m.Metrics.QueryDuration.WithLabelValues("DeleteByPoolUser", positionsTable).Observe(duration)
	m.Metrics.QueriesTotal.WithLabelValues("DeleteByPoolUser", positionsTable).Inc()
	m.Metrics.BatchSize.WithLabelValues("DeleteByPoolUser", positionsTable).Observe(float64(len(keys)))
	return nil
}

// ZeroAbsentReserves zeroes token columns for any reserve_index not present in
// each presence's PresentIndexes list. Cost-basis columns are untouched.
func (m *PositionModel) ZeroAbsentReserves(ctx context.Context, dbTx pgx.Tx, presences []PositionPresence) error {
	if len(presences) == 0 {
		return nil
	}

	start := time.Now()

	pools := make([][]byte, len(presences))
	users := make([][]byte, len(presences))
	presentCSVs := make([]string, len(presences))
	ledgers := make([]int32, len(presences))
	for i, p := range presences {
		poolBytes, err := addressToBytes(p.Pool)
		if err != nil {
			return fmt.Errorf("converting pool address for zero-absent-reserves: %w", err)
		}
		userBytes, err := addressToBytes(p.User)
		if err != nil {
			return fmt.Errorf("converting user address for zero-absent-reserves: %w", err)
		}
		pools[i] = poolBytes
		users[i] = userBytes
		presentCSVs[i] = presentIndexesCSV(p.PresentIndexes)
		ledgers[i] = int32(p.LedgerNumber)
	}

	const zeroQuery = `
		UPDATE blend_positions p SET
			supply_b_tokens = '0', collateral_b_tokens = '0', liability_d_tokens = '0',
			last_modified_ledger = GREATEST(p.last_modified_ledger, u.ledger)
		FROM UNNEST($1::bytea[], $2::bytea[], $3::text[], $4::integer[]) AS u(pool, usr, present_csv, ledger)
		WHERE p.pool_contract_id = u.pool AND p.user_account_id = u.usr
		  AND NOT (p.reserve_index = ANY (string_to_array(u.present_csv, ',')::integer[]))`
	if _, err := dbTx.Exec(ctx, zeroQuery, pools, users, presentCSVs, ledgers); err != nil {
		m.Metrics.QueryErrors.WithLabelValues("ZeroAbsentReserves", positionsTable, utils.GetDBErrorType(err)).Inc()
		return fmt.Errorf("zeroing absent blend reserves: %w", err)
	}

	duration := time.Since(start).Seconds()
	m.Metrics.QueryDuration.WithLabelValues("ZeroAbsentReserves", positionsTable).Observe(duration)
	m.Metrics.QueriesTotal.WithLabelValues("ZeroAbsentReserves", positionsTable).Inc()
	m.Metrics.BatchSize.WithLabelValues("ZeroAbsentReserves", positionsTable).Observe(float64(len(presences)))
	return nil
}

// BatchUpsertSnapshots upserts current token holdings (supply/collateral/liability)
// as absolute, last-write-wins values. Cost-basis columns (net_supplied/net_borrowed)
// are left at their existing or default value.
func (m *PositionModel) BatchUpsertSnapshots(ctx context.Context, dbTx pgx.Tx, rows []PositionSnapshot) error {
	if len(rows) == 0 {
		return nil
	}

	start := time.Now()

	pools := make([][]byte, len(rows))
	users := make([][]byte, len(rows))
	indexes := make([]int32, len(rows))
	supplyBTokens := make([]string, len(rows))
	collateralBTokens := make([]string, len(rows))
	liabilityDTokens := make([]string, len(rows))
	ledgers := make([]int32, len(rows))
	for i, r := range rows {
		poolBytes, err := addressToBytes(r.Pool)
		if err != nil {
			return fmt.Errorf("converting pool address for snapshot upsert: %w", err)
		}
		userBytes, err := addressToBytes(r.User)
		if err != nil {
			return fmt.Errorf("converting user address for snapshot upsert: %w", err)
		}
		pools[i] = poolBytes
		users[i] = userBytes
		indexes[i] = r.ReserveIndex
		supplyBTokens[i] = r.SupplyBTokens
		collateralBTokens[i] = r.CollateralBTokens
		liabilityDTokens[i] = r.LiabilityDTokens
		ledgers[i] = int32(r.LedgerNumber)
	}

	const upsertQuery = `
		INSERT INTO blend_positions (pool_contract_id, user_account_id, reserve_index,
			supply_b_tokens, collateral_b_tokens, liability_d_tokens, last_modified_ledger)
		SELECT * FROM UNNEST($1::bytea[], $2::bytea[], $3::integer[], $4::text[], $5::text[], $6::text[], $7::integer[])
		ON CONFLICT (pool_contract_id, user_account_id, reserve_index) DO UPDATE SET
			supply_b_tokens = EXCLUDED.supply_b_tokens,
			collateral_b_tokens = EXCLUDED.collateral_b_tokens,
			liability_d_tokens = EXCLUDED.liability_d_tokens,
			last_modified_ledger = GREATEST(blend_positions.last_modified_ledger, EXCLUDED.last_modified_ledger)`
	if _, err := dbTx.Exec(ctx, upsertQuery, pools, users, indexes, supplyBTokens, collateralBTokens, liabilityDTokens, ledgers); err != nil {
		m.Metrics.QueryErrors.WithLabelValues("BatchUpsertSnapshots", positionsTable, utils.GetDBErrorType(err)).Inc()
		return fmt.Errorf("upserting blend position snapshots: %w", err)
	}

	duration := time.Since(start).Seconds()
	m.Metrics.QueryDuration.WithLabelValues("BatchUpsertSnapshots", positionsTable).Observe(duration)
	m.Metrics.QueriesTotal.WithLabelValues("BatchUpsertSnapshots", positionsTable).Inc()
	m.Metrics.BatchSize.WithLabelValues("BatchUpsertSnapshots", positionsTable).Observe(float64(len(rows)))
	return nil
}

// applyCostBasisSQL divides by rateScalar to convert protocol tokens (scaled by
// b_rate/d_rate) to underlying. The whole expression is rounded to the nearest
// whole number, so the stored cost basis stays a whole number of the asset's
// smallest unit and repeated updates do not drift in one direction.
var applyCostBasisSQL = fmt.Sprintf(`
	UPDATE blend_positions p SET
		net_supplied = round(p.net_supplied::numeric * u.s_factor::numeric + u.s_add::numeric
			+ u.s_tokens::numeric * r.b_rate::numeric / %[1]s)::text,
		net_borrowed = round(p.net_borrowed::numeric * u.b_factor::numeric + u.b_add::numeric
			+ u.b_tokens::numeric * r.d_rate::numeric / %[1]s)::text,
		last_modified_ledger = GREATEST(p.last_modified_ledger, u.ledger)
	FROM UNNEST($1::bytea[], $2::bytea[], $3::bytea[], $4::text[], $5::text[], $6::text[], $7::text[], $8::text[], $9::text[], $10::integer[])
		AS u(pool, usr, asset, s_factor, s_add, s_tokens, b_factor, b_add, b_tokens, ledger)
	JOIN blend_reserves r ON r.pool_contract_id = u.pool AND r.asset_contract_id = u.asset
	WHERE p.pool_contract_id = u.pool AND p.user_account_id = u.usr AND p.reserve_index = r.reserve_index`,
	rateScalar,
)

// BatchApplyCostBasis applies each update's BasisChange to net_supplied and
// net_borrowed (new = old × Factor + Add + AddTokens × rate), resolving the
// update's asset to a reserve_index via blend_reserves. Updates whose asset has
// no matching blend_reserves row for the pool are silently skipped (0 rows
// affected).
//
// This is UPDATE-only: it mutates existing rows and never inserts. An update
// for a (pool, user, reserve) with no row yet is a no-op, so callers must
// persist the Positions snapshot (BatchUpsertSnapshots) and the reserves it
// joins against before this in the same transaction. PersistCurrentState
// enforces this ordering (reserves -> snapshots -> cost basis).
//
// AddTokens is valued at the rate blend_reserves holds when this runs, i.e. the
// rate as of the end of the batch. A batch that spans several ledgers values a
// fill at the end-of-batch rate rather than the fill's own. The difference is
// bounded by the interest accruing in between: relative error at most borrow
// APR × (batch duration / year). Live ingestion writes every ledger, where the
// rate read here is the fill's own.
//
// Each (Pool, User, Asset) key must appear at most once per batch: Postgres's
// UPDATE ... FROM applies only ONE matching source row per target row, so a
// duplicate key would silently drop a change. Changes do not commute, and the
// batch carries no ordering, so the caller must combine them per key (the
// processor does) and duplicates are rejected with an error.
func (m *PositionModel) BatchApplyCostBasis(ctx context.Context, dbTx pgx.Tx, updates []PositionBasisUpdate) error {
	if len(updates) == 0 {
		return nil
	}

	start := time.Now()

	n := len(updates)
	pools, users, assets := make([][]byte, n), make([][]byte, n), make([][]byte, n)
	sFactors, sAdds, sTokens := make([]string, n), make([]string, n), make([]string, n)
	bFactors, bAdds, bTokens := make([]string, n), make([]string, n), make([]string, n)
	ledgers := make([]int32, n)
	seen := make(map[PoolUserKey]map[string]struct{}, n)
	for i, u := range updates {
		poolBytes, err := addressToBytes(u.Pool)
		if err != nil {
			return fmt.Errorf("converting pool address for cost-basis update: %w", err)
		}
		userBytes, err := addressToBytes(u.User)
		if err != nil {
			return fmt.Errorf("converting user address for cost-basis update: %w", err)
		}
		assetBytes, err := addressToBytes(u.Asset)
		if err != nil {
			return fmt.Errorf("converting asset address for cost-basis update: %w", err)
		}
		groupKey := PoolUserKey{Pool: u.Pool, User: u.User}
		if _, dup := seen[groupKey][u.Asset]; dup {
			return fmt.Errorf("duplicate cost-basis update for pool=%s user=%s asset=%s: updates must be combined per key", u.Pool, u.User, u.Asset)
		}
		if seen[groupKey] == nil {
			seen[groupKey] = make(map[string]struct{})
		}
		seen[groupKey][u.Asset] = struct{}{}
		pools[i], users[i], assets[i] = poolBytes, userBytes, assetBytes
		sFactors[i], sAdds[i], sTokens[i] = u.Supplied.Factor, u.Supplied.Add, u.Supplied.AddTokens
		bFactors[i], bAdds[i], bTokens[i] = u.Borrowed.Factor, u.Borrowed.Add, u.Borrowed.AddTokens
		ledgers[i] = int32(u.LedgerNumber)
	}

	if _, err := dbTx.Exec(ctx, applyCostBasisSQL, pools, users, assets, sFactors, sAdds, sTokens, bFactors, bAdds, bTokens, ledgers); err != nil {
		m.Metrics.QueryErrors.WithLabelValues("BatchApplyCostBasis", positionsTable, utils.GetDBErrorType(err)).Inc()
		return fmt.Errorf("applying blend position cost basis: %w", err)
	}

	duration := time.Since(start).Seconds()
	m.Metrics.QueryDuration.WithLabelValues("BatchApplyCostBasis", positionsTable).Observe(duration)
	m.Metrics.QueriesTotal.WithLabelValues("BatchApplyCostBasis", positionsTable).Inc()
	m.Metrics.BatchSize.WithLabelValues("BatchApplyCostBasis", positionsTable).Observe(float64(n))
	return nil
}

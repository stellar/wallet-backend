// Per-pool reserve config/rate storage for Blend v2 (blend_reserves).
package blend

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stellar/go-stellar-sdk/support/log"

	"github.com/stellar/wallet-backend/internal/indexer/types"
	"github.com/stellar/wallet-backend/internal/metrics"
	"github.com/stellar/wallet-backend/internal/utils"
)

// reservesTable is the metrics label for blend_reserves queries.
const reservesTable = "blend_reserves"

// Reserve is a full row of blend_reserves (ResConfig + ResData + the reserve's
// asset/index identity), mirroring every column.
type Reserve struct {
	PoolContractID     types.AddressBytea
	ReserveIndex       int32
	AssetContractID    types.AddressBytea
	BRate              string
	DRate              string
	BSupply            string
	DSupply            string
	IRMod              string
	BackstopCredit     string
	LastTime           int64
	Decimals           int32
	CFactor            int32
	LFactor            int32
	Util               int32
	MaxUtil            int32
	RBase              int32
	ROne               int32
	RTwo               int32
	RThree             int32
	Reactivity         int32
	SupplyCap          string
	Enabled            bool
	LastModifiedLedger uint32
}

// ReserveDataUpdate carries only the ResData columns (live rates/accrual state
// that change on every pool interaction), keyed by (Pool, Asset). It is
// narrower than the full-row Reserve so per-interaction rate refreshes don't
// need to know or preserve ResConfig (decimals/factors/caps), which only
// changes on admin config updates.
type ReserveDataUpdate struct {
	Pool, Asset    string
	BRate          string
	DRate          string
	IRMod          string
	BSupply        string
	DSupply        string
	BackstopCredit string
	LastTime       int64
	LedgerNumber   uint32
}

// ReserveConfigUpdate carries only the ResConfig columns (admin-set risk
// parameters), keyed by (Pool, Asset). It is the config-side mirror of
// ReserveDataUpdate: applying one never touches the live ResData columns, so
// a window that decoded a reserve's config without its data degrades to a
// stale data half instead of overwriting it. Identity columns (reserve_index)
// are not modified.
type ReserveConfigUpdate struct {
	Pool, Asset  string
	Decimals     int32
	CFactor      int32
	LFactor      int32
	Util         int32
	MaxUtil      int32
	RBase        int32
	ROne         int32
	RTwo         int32
	RThree       int32
	Reactivity   int32
	SupplyCap    string
	Enabled      bool
	LedgerNumber uint32
}

// poolAssetKey identifies a single reserve by its (pool, asset) address pair.
type poolAssetKey struct {
	Pool, Asset string
}

// poolIndexKey identifies a single reserve by its pool and reserve index.
type poolIndexKey struct {
	Pool  string
	Index int32
}

// ReserveModelInterface exposes Blend v2 reserve storage operations.
type ReserveModelInterface interface {
	// BatchUpsert inserts reserve rows keyed by (pool_contract_id,
	// reserve_index) and, for a row already stored with the same asset,
	// overwrites every ResConfig and ResData column. Callers must supply the
	// reserve's full current ResConfig+ResData together.
	//
	// A reserve's index and asset are fixed once its row exists. A row that
	// would move an asset to another index, put another asset on a taken
	// index, or that shares its index or asset with another row of the same
	// pool in the batch is skipped without an error.
	BatchUpsert(ctx context.Context, dbTx pgx.Tx, rows []Reserve) error
	// BatchUpdateData updates only the ResData columns of existing rows, keyed
	// by (pool_contract_id, asset_contract_id). Rows with no matching (pool,
	// asset) are silently skipped (0 rows affected, no error). Each (pool, asset)
	// key must be unique within a batch; duplicates are rejected with an error.
	BatchUpdateData(ctx context.Context, dbTx pgx.Tx, rows []ReserveDataUpdate) error
	// BatchUpdateConfig updates only the ResConfig columns of existing rows,
	// keyed by (pool_contract_id, asset_contract_id) — the config-side mirror
	// of BatchUpdateData with the same skip-on-missing and unique-key rules.
	BatchUpdateConfig(ctx context.Context, dbTx pgx.Tx, rows []ReserveConfigUpdate) error
	// GetAssetIndexes returns the (pool, asset, reserve_index) of every reserve
	// of the given pools, read inside dbTx so reserves written earlier in the
	// same transaction are included.
	GetAssetIndexes(ctx context.Context, dbTx pgx.Tx, poolIDs []string) ([]ReserveAssetIndex, error)
}

// ReserveAssetIndex ties a reserve's asset to its index within a pool. Position
// balances are keyed by the index and cost-basis deltas by the asset.
type ReserveAssetIndex struct {
	Pool, Asset  string
	ReserveIndex int32
}

// ReserveModel implements ReserveModelInterface against blend_reserves.
type ReserveModel struct {
	DB      *pgxpool.Pool
	Metrics *metrics.DBMetrics
}

var _ ReserveModelInterface = (*ReserveModel)(nil)

// GetAssetIndexes returns the asset and index of every reserve of the given
// pools. See ReserveModelInterface.
func (m *ReserveModel) GetAssetIndexes(ctx context.Context, dbTx pgx.Tx, poolIDs []string) ([]ReserveAssetIndex, error) {
	if len(poolIDs) == 0 {
		return nil, nil
	}
	pools, err := addressesToBytes(poolIDs)
	if err != nil {
		return nil, fmt.Errorf("converting pool addresses for reserve index lookup: %w", err)
	}

	start := time.Now()
	const query = `
		SELECT pool_contract_id, asset_contract_id, reserve_index
		FROM blend_reserves
		WHERE pool_contract_id = ANY($1::bytea[])`
	rows, err := dbTx.Query(ctx, query, pools)
	if err != nil {
		m.Metrics.QueryErrors.WithLabelValues("GetAssetIndexes", reservesTable, utils.GetDBErrorType(err)).Inc()
		return nil, fmt.Errorf("querying blend reserve indexes: %w", err)
	}
	defer rows.Close()

	var result []ReserveAssetIndex
	for rows.Next() {
		var pool, asset types.AddressBytea
		var index int32
		if err := rows.Scan(&pool, &asset, &index); err != nil {
			m.Metrics.QueryErrors.WithLabelValues("GetAssetIndexes", reservesTable, utils.GetDBErrorType(err)).Inc()
			return nil, fmt.Errorf("scanning blend reserve index: %w", err)
		}
		result = append(result, ReserveAssetIndex{Pool: string(pool), Asset: string(asset), ReserveIndex: index})
	}
	if err := rows.Err(); err != nil {
		m.Metrics.QueryErrors.WithLabelValues("GetAssetIndexes", reservesTable, utils.GetDBErrorType(err)).Inc()
		return nil, fmt.Errorf("iterating blend reserve indexes: %w", err)
	}

	m.Metrics.QueryDuration.WithLabelValues("GetAssetIndexes", reservesTable).Observe(time.Since(start).Seconds())
	m.Metrics.QueriesTotal.WithLabelValues("GetAssetIndexes", reservesTable).Inc()
	return result, nil
}

// BatchUpsert inserts or fully replaces blend_reserves rows. See ReserveModelInterface.
func (m *ReserveModel) BatchUpsert(ctx context.Context, dbTx pgx.Tx, rows []Reserve) error {
	if len(rows) == 0 {
		return nil
	}

	start := time.Now()

	// Rows that share an index or an asset within one pool cannot all be
	// stored, and the batch carries no order to pick a winner by, so none of
	// them is written. The counts key on the stored bytes, since more than
	// one address string can reduce to the same key.
	poolKeys := make([][]byte, len(rows))
	assetKeys := make([][]byte, len(rows))
	indexCount := make(map[poolIndexKey]int, len(rows))
	assetCount := make(map[poolAssetKey]int, len(rows))
	for i, r := range rows {
		poolBytes, err := addressToBytes(string(r.PoolContractID))
		if err != nil {
			return fmt.Errorf("converting pool address for reserve upsert: %w", err)
		}
		assetBytes, err := addressToBytes(string(r.AssetContractID))
		if err != nil {
			return fmt.Errorf("converting asset address for reserve upsert: %w", err)
		}
		poolKeys[i] = poolBytes
		assetKeys[i] = assetBytes
		indexCount[poolIndexKey{Pool: string(poolBytes), Index: r.ReserveIndex}]++
		assetCount[poolAssetKey{Pool: string(poolBytes), Asset: string(assetBytes)}]++
	}
	kept := make([]Reserve, 0, len(rows))
	pools := make([][]byte, 0, len(rows))
	assets := make([][]byte, 0, len(rows))
	var skipped []Reserve
	for i, r := range rows {
		if indexCount[poolIndexKey{Pool: string(poolKeys[i]), Index: r.ReserveIndex}] > 1 ||
			assetCount[poolAssetKey{Pool: string(poolKeys[i]), Asset: string(assetKeys[i])}] > 1 {
			skipped = append(skipped, r)
			continue
		}
		kept = append(kept, r)
		pools = append(pools, poolKeys[i])
		assets = append(assets, assetKeys[i])
	}
	rows = kept
	if len(rows) == 0 {
		logSkippedReserves(ctx, skipped)
		return nil
	}

	indexes := make([]int32, len(rows))
	bRates := make([]string, len(rows))
	dRates := make([]string, len(rows))
	bSupplies := make([]string, len(rows))
	dSupplies := make([]string, len(rows))
	irMods := make([]string, len(rows))
	backstopCredits := make([]string, len(rows))
	lastTimes := make([]int64, len(rows))
	decimals := make([]int32, len(rows))
	cFactors := make([]int32, len(rows))
	lFactors := make([]int32, len(rows))
	utils_ := make([]int32, len(rows))
	maxUtils := make([]int32, len(rows))
	rBases := make([]int32, len(rows))
	rOnes := make([]int32, len(rows))
	rTwos := make([]int32, len(rows))
	rThrees := make([]int32, len(rows))
	reactivities := make([]int32, len(rows))
	supplyCaps := make([]string, len(rows))
	enableds := make([]bool, len(rows))
	ledgers := make([]int32, len(rows))
	for i, r := range rows {
		indexes[i] = r.ReserveIndex
		bRates[i] = r.BRate
		dRates[i] = r.DRate
		bSupplies[i] = r.BSupply
		dSupplies[i] = r.DSupply
		irMods[i] = r.IRMod
		backstopCredits[i] = r.BackstopCredit
		lastTimes[i] = r.LastTime
		decimals[i] = r.Decimals
		cFactors[i] = r.CFactor
		lFactors[i] = r.LFactor
		utils_[i] = r.Util
		maxUtils[i] = r.MaxUtil
		rBases[i] = r.RBase
		rOnes[i] = r.ROne
		rTwos[i] = r.RTwo
		rThrees[i] = r.RThree
		reactivities[i] = r.Reactivity
		supplyCaps[i] = r.SupplyCap
		enableds[i] = r.Enabled
		ledgers[i] = int32(r.LastModifiedLedger)
	}

	const upsertQuery = `
		INSERT INTO blend_reserves (
			pool_contract_id, reserve_index, asset_contract_id,
			b_rate, d_rate, b_supply, d_supply, ir_mod, backstop_credit, last_time,
			decimals, c_factor, l_factor, util, max_util,
			r_base, r_one, r_two, r_three, reactivity, supply_cap, enabled,
			last_modified_ledger
		)
		SELECT u.* FROM UNNEST(
			$1::bytea[], $2::integer[], $3::bytea[],
			$4::text[], $5::text[], $6::text[], $7::text[], $8::text[], $9::text[], $10::bigint[],
			$11::integer[], $12::integer[], $13::integer[], $14::integer[], $15::integer[],
			$16::integer[], $17::integer[], $18::integer[], $19::integer[], $20::integer[], $21::text[], $22::boolean[],
			$23::integer[]
		) AS u(
			pool_contract_id, reserve_index, asset_contract_id,
			b_rate, d_rate, b_supply, d_supply, ir_mod, backstop_credit, last_time,
			decimals, c_factor, l_factor, util, max_util,
			r_base, r_one, r_two, r_three, reactivity, supply_cap, enabled,
			last_modified_ledger
		)
		-- Skip a row that matches a stored reserve on only one of index and
		-- asset: writing it would break one of the table's two unique keys.
		WHERE NOT EXISTS (
			SELECT 1 FROM blend_reserves r
			WHERE r.pool_contract_id = u.pool_contract_id
				AND (r.reserve_index = u.reserve_index) <> (r.asset_contract_id = u.asset_contract_id)
		)
		ON CONFLICT (pool_contract_id, reserve_index) DO UPDATE SET
			b_rate               = EXCLUDED.b_rate,
			d_rate               = EXCLUDED.d_rate,
			b_supply             = EXCLUDED.b_supply,
			d_supply             = EXCLUDED.d_supply,
			ir_mod               = EXCLUDED.ir_mod,
			backstop_credit      = EXCLUDED.backstop_credit,
			last_time            = EXCLUDED.last_time,
			decimals             = EXCLUDED.decimals,
			c_factor             = EXCLUDED.c_factor,
			l_factor             = EXCLUDED.l_factor,
			util                 = EXCLUDED.util,
			max_util             = EXCLUDED.max_util,
			r_base               = EXCLUDED.r_base,
			r_one                = EXCLUDED.r_one,
			r_two                = EXCLUDED.r_two,
			r_three              = EXCLUDED.r_three,
			reactivity           = EXCLUDED.reactivity,
			supply_cap           = EXCLUDED.supply_cap,
			enabled              = EXCLUDED.enabled,
			last_modified_ledger = GREATEST(blend_reserves.last_modified_ledger, EXCLUDED.last_modified_ledger)
		WHERE blend_reserves.asset_contract_id = EXCLUDED.asset_contract_id
		RETURNING pool_contract_id, reserve_index`
	written := make(map[poolIndexKey]struct{}, len(rows))
	var writtenPool []byte
	var writtenIndex int32
	result, err := dbTx.Query(ctx, upsertQuery,
		pools, indexes, assets,
		bRates, dRates, bSupplies, dSupplies, irMods, backstopCredits, lastTimes,
		decimals, cFactors, lFactors, utils_, maxUtils,
		rBases, rOnes, rTwos, rThrees, reactivities, supplyCaps, enableds,
		ledgers,
	)
	if err == nil {
		_, err = pgx.ForEachRow(result, []any{&writtenPool, &writtenIndex}, func() error {
			written[poolIndexKey{Pool: string(writtenPool), Index: writtenIndex}] = struct{}{}
			return nil
		})
	}
	if err != nil {
		m.Metrics.QueryErrors.WithLabelValues("BatchUpsert", reservesTable, utils.GetDBErrorType(err)).Inc()
		return fmt.Errorf("upserting blend reserves: %w", err)
	}
	for i, r := range rows {
		if _, ok := written[poolIndexKey{Pool: string(pools[i]), Index: r.ReserveIndex}]; !ok {
			skipped = append(skipped, r)
		}
	}
	logSkippedReserves(ctx, skipped)

	duration := time.Since(start).Seconds()
	m.Metrics.QueryDuration.WithLabelValues("BatchUpsert", reservesTable).Observe(duration)
	m.Metrics.QueriesTotal.WithLabelValues("BatchUpsert", reservesTable).Inc()
	m.Metrics.BatchSize.WithLabelValues("BatchUpsert", reservesTable).Observe(float64(len(rows)))
	return nil
}

// maxLoggedSkippedReserves bounds how many skipped reserves one log line names.
const maxLoggedSkippedReserves = 10

// logSkippedReserves reports the reserves BatchUpsert left unwritten, in one
// line per batch.
func logSkippedReserves(ctx context.Context, skipped []Reserve) {
	if len(skipped) == 0 {
		return
	}
	named := make([]string, 0, min(len(skipped), maxLoggedSkippedReserves))
	for _, r := range skipped[:cap(named)] {
		named = append(named, fmt.Sprintf("pool=%s asset=%s index=%d", r.PoolContractID, r.AssetContractID, r.ReserveIndex))
	}
	log.Ctx(ctx).Warnf("blend: skipped %d reserve(s) whose index or asset conflicts with another reserve of the same pool (showing %d): %s",
		len(skipped), len(named), strings.Join(named, "; "))
}

// BatchUpdateData updates only the ResData columns of existing blend_reserves
// rows, keyed by (pool_contract_id, asset_contract_id). See ReserveModelInterface.
//
// Each (Pool, Asset) key must appear at most once per batch: Postgres's
// UPDATE ... FROM applies only ONE matching source row per target row, so a
// duplicate key would silently pick an arbitrary update and drop the rest.
// Duplicates can't be merged here either — the ResData columns are absolute
// state, not deltas, so the winner depends on an ordering the batch doesn't
// carry — so the caller must pre-aggregate per key and duplicates are
// rejected with an error.
func (m *ReserveModel) BatchUpdateData(ctx context.Context, dbTx pgx.Tx, rows []ReserveDataUpdate) error {
	if len(rows) == 0 {
		return nil
	}

	start := time.Now()

	pools := make([][]byte, len(rows))
	assets := make([][]byte, len(rows))
	bRates := make([]string, len(rows))
	dRates := make([]string, len(rows))
	irMods := make([]string, len(rows))
	bSupplies := make([]string, len(rows))
	dSupplies := make([]string, len(rows))
	backstopCredits := make([]string, len(rows))
	lastTimes := make([]int64, len(rows))
	ledgers := make([]int32, len(rows))
	seen := make(map[poolAssetKey]struct{}, len(rows))
	for i, r := range rows {
		poolBytes, err := addressToBytes(r.Pool)
		if err != nil {
			return fmt.Errorf("converting pool address for reserve data update: %w", err)
		}
		assetBytes, err := addressToBytes(r.Asset)
		if err != nil {
			return fmt.Errorf("converting asset address for reserve data update: %w", err)
		}
		key := poolAssetKey{Pool: r.Pool, Asset: r.Asset}
		if _, dup := seen[key]; dup {
			return fmt.Errorf("duplicate reserve data update for pool=%s asset=%s: rows must be pre-aggregated per key", r.Pool, r.Asset)
		}
		seen[key] = struct{}{}
		pools[i] = poolBytes
		assets[i] = assetBytes
		bRates[i] = r.BRate
		dRates[i] = r.DRate
		irMods[i] = r.IRMod
		bSupplies[i] = r.BSupply
		dSupplies[i] = r.DSupply
		backstopCredits[i] = r.BackstopCredit
		lastTimes[i] = r.LastTime
		ledgers[i] = int32(r.LedgerNumber)
	}

	const updateQuery = `
		UPDATE blend_reserves r SET
			b_rate               = u.b_rate,
			d_rate               = u.d_rate,
			ir_mod               = u.ir_mod,
			b_supply             = u.b_supply,
			d_supply             = u.d_supply,
			backstop_credit      = u.backstop_credit,
			last_time            = u.last_time,
			last_modified_ledger = GREATEST(r.last_modified_ledger, u.ledger)
		FROM UNNEST(
			$1::bytea[], $2::bytea[], $3::text[], $4::text[], $5::text[],
			$6::text[], $7::text[], $8::text[], $9::bigint[], $10::integer[]
		) AS u(pool, asset, b_rate, d_rate, ir_mod, b_supply, d_supply, backstop_credit, last_time, ledger)
		WHERE r.pool_contract_id = u.pool AND r.asset_contract_id = u.asset`
	if _, err := dbTx.Exec(ctx, updateQuery,
		pools, assets, bRates, dRates, irMods, bSupplies, dSupplies, backstopCredits, lastTimes, ledgers,
	); err != nil {
		m.Metrics.QueryErrors.WithLabelValues("BatchUpdateData", reservesTable, utils.GetDBErrorType(err)).Inc()
		return fmt.Errorf("updating blend reserve data: %w", err)
	}

	duration := time.Since(start).Seconds()
	m.Metrics.QueryDuration.WithLabelValues("BatchUpdateData", reservesTable).Observe(duration)
	m.Metrics.QueriesTotal.WithLabelValues("BatchUpdateData", reservesTable).Inc()
	m.Metrics.BatchSize.WithLabelValues("BatchUpdateData", reservesTable).Observe(float64(len(rows)))
	return nil
}

// BatchUpdateConfig updates only the ResConfig columns of existing
// blend_reserves rows, keyed by (pool_contract_id, asset_contract_id). See
// ReserveModelInterface. It shares BatchUpdateData's UPDATE ... FROM shape,
// so the same constraints apply: rows with no matching (pool, asset) are
// silently skipped, and a duplicate key in one batch is rejected with an
// error rather than letting Postgres pick an arbitrary source row.
func (m *ReserveModel) BatchUpdateConfig(ctx context.Context, dbTx pgx.Tx, rows []ReserveConfigUpdate) error {
	if len(rows) == 0 {
		return nil
	}

	start := time.Now()

	pools := make([][]byte, len(rows))
	assets := make([][]byte, len(rows))
	decimals := make([]int32, len(rows))
	cFactors := make([]int32, len(rows))
	lFactors := make([]int32, len(rows))
	utils_ := make([]int32, len(rows))
	maxUtils := make([]int32, len(rows))
	rBases := make([]int32, len(rows))
	rOnes := make([]int32, len(rows))
	rTwos := make([]int32, len(rows))
	rThrees := make([]int32, len(rows))
	reactivities := make([]int32, len(rows))
	supplyCaps := make([]string, len(rows))
	enableds := make([]bool, len(rows))
	ledgers := make([]int32, len(rows))
	seen := make(map[poolAssetKey]struct{}, len(rows))
	for i, r := range rows {
		poolBytes, err := addressToBytes(r.Pool)
		if err != nil {
			return fmt.Errorf("converting pool address for reserve config update: %w", err)
		}
		assetBytes, err := addressToBytes(r.Asset)
		if err != nil {
			return fmt.Errorf("converting asset address for reserve config update: %w", err)
		}
		key := poolAssetKey{Pool: r.Pool, Asset: r.Asset}
		if _, dup := seen[key]; dup {
			return fmt.Errorf("duplicate reserve config update for pool=%s asset=%s: rows must be pre-aggregated per key", r.Pool, r.Asset)
		}
		seen[key] = struct{}{}
		pools[i] = poolBytes
		assets[i] = assetBytes
		decimals[i] = r.Decimals
		cFactors[i] = r.CFactor
		lFactors[i] = r.LFactor
		utils_[i] = r.Util
		maxUtils[i] = r.MaxUtil
		rBases[i] = r.RBase
		rOnes[i] = r.ROne
		rTwos[i] = r.RTwo
		rThrees[i] = r.RThree
		reactivities[i] = r.Reactivity
		supplyCaps[i] = r.SupplyCap
		enableds[i] = r.Enabled
		ledgers[i] = int32(r.LedgerNumber)
	}

	const updateQuery = `
		UPDATE blend_reserves r SET
			decimals             = u.decimals,
			c_factor             = u.c_factor,
			l_factor             = u.l_factor,
			util                 = u.util,
			max_util             = u.max_util,
			r_base               = u.r_base,
			r_one                = u.r_one,
			r_two                = u.r_two,
			r_three              = u.r_three,
			reactivity           = u.reactivity,
			supply_cap           = u.supply_cap,
			enabled              = u.enabled,
			last_modified_ledger = GREATEST(r.last_modified_ledger, u.ledger)
		FROM UNNEST(
			$1::bytea[], $2::bytea[], $3::integer[], $4::integer[], $5::integer[],
			$6::integer[], $7::integer[], $8::integer[], $9::integer[], $10::integer[],
			$11::integer[], $12::integer[], $13::text[], $14::boolean[], $15::integer[]
		) AS u(pool, asset, decimals, c_factor, l_factor, util, max_util, r_base, r_one, r_two, r_three, reactivity, supply_cap, enabled, ledger)
		WHERE r.pool_contract_id = u.pool AND r.asset_contract_id = u.asset`
	if _, err := dbTx.Exec(ctx, updateQuery,
		pools, assets, decimals, cFactors, lFactors, utils_, maxUtils,
		rBases, rOnes, rTwos, rThrees, reactivities, supplyCaps, enableds, ledgers,
	); err != nil {
		m.Metrics.QueryErrors.WithLabelValues("BatchUpdateConfig", reservesTable, utils.GetDBErrorType(err)).Inc()
		return fmt.Errorf("updating blend reserve config: %w", err)
	}

	duration := time.Since(start).Seconds()
	m.Metrics.QueryDuration.WithLabelValues("BatchUpdateConfig", reservesTable).Observe(duration)
	m.Metrics.QueriesTotal.WithLabelValues("BatchUpdateConfig", reservesTable).Inc()
	m.Metrics.BatchSize.WithLabelValues("BatchUpdateConfig", reservesTable).Observe(float64(len(rows)))
	return nil
}

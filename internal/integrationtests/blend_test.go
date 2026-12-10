package integrationtests

// Blend v2 integration coverage: BlendMigrationTestSuite exercises the real
// protocol-setup -> protocol-migrate (current-state + history) flow against a
// deployed Blend v2 stack, mirroring DataMigrationTestSuite's real-binary
// verification strategy (see data_migration_test.go's doc comment) but for a
// protocol whose contracts are uploaded WHILE live ingestion is already
// running, so classification and blend_pools enrichment happen in real time
// rather than requiring an explicit backfill. BlendLiveIngestionTestSuite then
// drives phase-2 ops (withdrawals, backstop queue/dequeue, emissions,
// liquidation) under live ingestion and asserts the result over GraphQL,
// mirroring AccountBalancesAfterLiveIngestionTestSuite's API-surface
// verification strategy.

import (
	"context"
	"crypto/rand"
	"fmt"
	"math"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stellar/go-stellar-sdk/strkey"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/stellar/wallet-backend/internal/data"
	blenddata "github.com/stellar/wallet-backend/internal/data/blend"
	"github.com/stellar/wallet-backend/internal/db"
	indexertypes "github.com/stellar/wallet-backend/internal/indexer/types"
	"github.com/stellar/wallet-backend/internal/integrationtests/infrastructure"
	"github.com/stellar/wallet-backend/internal/metrics"
	"github.com/stellar/wallet-backend/internal/utils"
	"github.com/stellar/wallet-backend/pkg/wbclient"
	wbtypes "github.com/stellar/wallet-backend/pkg/wbclient/types"
)

const blendProtocolID = "BLEND"

// randomContractAddress generates a random, syntactically valid but unknown
// C-address, mirroring resolvers/setup_test.go's helper of the same name (not
// importable from this package).
func randomContractAddress(t *testing.T) string {
	t.Helper()
	var raw [32]byte
	_, err := rand.Read(raw[:])
	require.NoError(t, err)
	addr, err := strkey.Encode(strkey.VersionByteContract, raw[:])
	require.NoError(t, err)
	return addr
}

// parseBigIntStr parses a plain base-10 integer string — the raw on-chain
// amount most Blend GraphQL/DB fields carry (unlike net_supplied/net_borrowed,
// see parseBlendDecimalToBigInt).
func parseBigIntStr(t *testing.T, s string) *big.Int {
	t.Helper()
	n, ok := new(big.Int).SetString(s, 10)
	require.Truef(t, ok, "parsing blend integer %q", s)
	return n
}

// parseBlendDecimalToBigInt parses blend_positions.net_supplied/net_borrowed,
// which — per blend_positions.go's parseBigInt doc comment — may carry a
// decimal point (unlike every other Blend integer column); the fractional
// part is truncated, mirroring internal/services/blend/rates.go's
// ParseDecimalToBigInt.
func parseBlendDecimalToBigInt(t *testing.T, s string) *big.Int {
	t.Helper()
	intPart := s
	if idx := strings.IndexByte(s, '.'); idx >= 0 {
		intPart = s[:idx]
	}
	n, ok := new(big.Int).SetString(intPart, 10)
	require.Truef(t, ok, "parsing blend decimal %q", s)
	return n
}

// findPositionByIndex returns the blend_positions row for reserveIndex, or
// nil if absent.
func findPositionByIndex(positions []blenddata.Position, reserveIndex int32) *blenddata.Position {
	for i := range positions {
		if positions[i].ReserveIndex == reserveIndex {
			return &positions[i]
		}
	}
	return nil
}

// findReserveByAsset returns the BlendReserve entry for assetID, or nil.
func findReserveByAsset(reserves []wbtypes.BlendReserve, assetID string) *wbtypes.BlendReserve {
	for i := range reserves {
		if reserves[i].AssetContractID == assetID {
			return &reserves[i]
		}
	}
	return nil
}

// findReservePositionByAsset returns the BlendReservePosition entry for assetID, or nil.
func findReservePositionByAsset(reserves []wbtypes.BlendReservePosition, assetID string) *wbtypes.BlendReservePosition {
	for i := range reserves {
		if reserves[i].AssetContractID == assetID {
			return &reserves[i]
		}
	}
	return nil
}

// latestBlendChange returns the amount and ledger of an account's most recent state change
// carrying an exact (category, reason) pair.
func latestBlendChange(ctx context.Context, t *testing.T, pool *pgxpool.Pool, address, category, reason string) (*big.Int, uint32) {
	t.Helper()
	raw, err := indexertypes.AddressBytea(address).Value()
	require.NoError(t, err)
	accountID, ok := raw.([]byte)
	require.True(t, ok)

	var amount string
	var ledger uint32
	err = pool.QueryRow(ctx,
		`SELECT amount, ledger_number FROM state_changes
		 WHERE account_id = $1 AND state_change_category = $2 AND state_change_reason = $3
		 ORDER BY ledger_number DESC LIMIT 1`,
		accountID, category, reason).Scan(&amount, &ledger)
	require.NoErrorf(t, err, "reading %s's latest %s/%s state change", address, category, reason)
	return parseBigIntStr(t, amount), ledger
}

// latestBlendChangeTokens returns the protocol tokens (key_value field "bTokens"
// or "dTokens") minted or burnt by address's most recent Blend state change
// with the given category and reason.
func latestBlendChangeTokens(ctx context.Context, t *testing.T, pool *pgxpool.Pool, address, category, reason, field string) *big.Int {
	t.Helper()
	raw, err := indexertypes.AddressBytea(address).Value()
	require.NoError(t, err)
	accountID, ok := raw.([]byte)
	require.True(t, ok)

	var tokens string
	err = pool.QueryRow(ctx,
		`SELECT key_value->>$4 FROM state_changes
		 WHERE account_id = $1 AND state_change_category = $2 AND state_change_reason = $3
		 ORDER BY ledger_number DESC LIMIT 1`,
		accountID, category, reason, field).Scan(&tokens)
	require.NoErrorf(t, err, "reading %s of %s's latest %s/%s state change", field, address, category, reason)
	return parseBigIntStr(t, tokens)
}

// ============================================================================
// BlendMigrationTestSuite
// ============================================================================

// BlendMigrationTestSuite exercises the real protocol-setup -> protocol-migrate
// (current-state + history) deployment flow for Blend v2, against a stack
// deployed by SetupBlendStack and driven through phase-1 ops
// (SubmitBlendPhase1Ops) by main_test.go before this suite runs.
//
// Unlike SEP-41 (see DataMigrationTestSuite), the Blend pool/backstop
// contracts are uploaded WHILE live ingestion is already running (main_test.go
// calls SetupBlendStack well after the ingest container starts), so live
// ingestion's per-ledger classification (services.ingestService.
// runClassification) and the Blend validator's blend_pools enrichment both
// happen in real time — protocol-setup's classification pass and this suite's
// pre-checks should find that work already done.
//
// NOTE: like DataMigrationTestSuite, this suite deliberately has no teardown:
// the migrated state it produces is asserted again (over GraphQL, post
// phase-2 ops) by BlendLiveIngestionTestSuite, which runs later.
type BlendMigrationTestSuite struct {
	suite.Suite
	testEnv *infrastructure.TestEnvironment
	stack   *infrastructure.BlendStack
}

func (s *BlendMigrationTestSuite) setupDB() (*pgxpool.Pool, func()) {
	ctx := context.Background()
	dbURL, err := s.testEnv.Containers.GetWalletDBConnectionString(ctx)
	s.Require().NoError(err)

	pool, err := db.OpenDBConnectionPool(ctx, dbURL)
	s.Require().NoError(err)

	return pool, func() { pool.Close() }
}

func (s *BlendMigrationTestSuite) setupModels(pool *pgxpool.Pool) *data.Models {
	dbMetrics := metrics.NewMetrics(prometheus.NewRegistry()).DB
	models, err := data.NewModels(pool, dbMetrics)
	s.Require().NoError(err)

	return models
}

// addressBytes converts a strkey address to its 33-byte BYTEA representation,
// mirroring internal/data/blend's addressToBytes (unexported, so not directly
// reusable from this package).
func (s *BlendMigrationTestSuite) addressBytes(addr string) []byte {
	raw, err := indexertypes.AddressBytea(addr).Value()
	s.Require().NoError(err)
	b, ok := raw.([]byte)
	s.Require().True(ok)
	return b
}

func (s *BlendMigrationTestSuite) ingestStoreKeyExists(ctx context.Context, pool *pgxpool.Pool, key string) bool {
	var exists bool
	err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM ingest_store WHERE key = $1)`, key).Scan(&exists)
	s.Require().NoError(err)
	return exists
}

func (s *BlendMigrationTestSuite) countRows(ctx context.Context, pool *pgxpool.Pool, table string) int {
	var count int
	err := pool.QueryRow(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM %s`, table)).Scan(&count)
	s.Require().NoError(err)
	return count
}

// countBlendStateChanges counts every Blend state change, across all eight
// BLEND_* categories (BLEND_SUPPLY, BLEND_COLLATERAL, BLEND_DEBT,
// BLEND_AUCTION, BLEND_EMISSIONS, BLEND_BACKSTOP, BLEND_BACKSTOP_QUEUE,
// BLEND_BACKSTOP_EMISSIONS). The `\_` escapes LIKE's single-character
// wildcard so only the literal prefix matches.
func (s *BlendMigrationTestSuite) countBlendStateChanges(ctx context.Context, pool *pgxpool.Pool) int {
	var count int
	err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM state_changes WHERE state_change_category LIKE 'BLEND\_%'`).Scan(&count)
	s.Require().NoError(err)
	return count
}

// countBlendCategoryReason counts one account's state changes carrying an
// exact (category, reason) pair.
func (s *BlendMigrationTestSuite) countBlendCategoryReason(ctx context.Context, pool *pgxpool.Pool, address, category, reason string) int {
	var count int
	err := pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM state_changes WHERE account_id = $1 AND state_change_category = $2 AND state_change_reason = $3`,
		s.addressBytes(address), category, reason).Scan(&count)
	s.Require().NoError(err)
	return count
}

// assertAllBlendPoolIDs asserts every BLEND_* state-change row's
// key_value->>'poolId' equals poolID — the phase-1 fixture only ever produces
// pool-scoped rows (no backstop emissions CLAIM, whose poolId is NULL), so
// every row at this point in the run must agree.
func (s *BlendMigrationTestSuite) assertAllBlendPoolIDs(ctx context.Context, pool *pgxpool.Pool, poolID string) {
	var mismatches int
	err := pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM state_changes WHERE state_change_category LIKE 'BLEND\_%' AND (key_value->>'poolId') IS DISTINCT FROM $1`,
		poolID).Scan(&mismatches)
	s.Require().NoError(err)
	s.Assert().Zero(mismatches, "every phase-1 Blend state change should carry poolId=%s", poolID)
}

// TestProtocolSetupThenMigration mirrors DataMigrationTestSuite's real
// deployment order: pre-check -> protocol-setup -> protocol-migrate
// current-state -> protocol-migrate history -> assert.
func (s *BlendMigrationTestSuite) TestProtocolSetupThenMigration() {
	ctx := context.Background()
	pool, cleanup := s.setupDB()
	defer cleanup()

	models := s.setupModels(pool)
	stack := s.stack

	// ------------------------------------------------------------------
	// Phase 1: pre-checks. Live ingestion classified the pool/backstop
	// wasms and the Blend validator enriched blend_pools in real time
	// (both contracts were uploaded after the ingest container started —
	// see the suite doc comment), so this state already exists even
	// though protocol-setup/protocol-migrate haven't run yet.
	// ------------------------------------------------------------------
	classifiedContracts, err := models.ProtocolContracts.GetByProtocolID(ctx, pool, blendProtocolID)
	s.Require().NoError(err)
	s.Require().GreaterOrEqualf(len(classifiedContracts), 2,
		"live ingestion should have already classified at least the Blend pool and backstop wasms")

	poolsPre, err := models.Blend.Pools.GetByIDs(ctx, []string{stack.PoolID})
	s.Require().NoError(err)
	s.Require().Len(poolsPre, 1, "the Blend validator should have already enriched blend_pools for the pool")
	s.Assert().Equal(stack.OracleID, string(poolsPre[0].OracleContractID))

	s.Assert().Zero(s.countRows(ctx, pool, "blend_positions"), "blend_positions must be empty before migration runs")
	s.Assert().Zero(s.countRows(ctx, pool, "blend_reserves"), "blend_reserves must be empty before migration runs")
	s.Assert().Zero(s.countRows(ctx, pool, "blend_backstop_positions"), "blend_backstop_positions must be empty before migration runs")
	s.Assert().Zero(s.countBlendStateChanges(ctx, pool), "no Blend state changes should exist before migration runs")

	s.Assert().False(s.ingestStoreKeyExists(ctx, pool, utils.ProtocolCurrentStateCursorName(blendProtocolID)),
		"current-state cursor should not exist before migration runs")
	s.Assert().False(s.ingestStoreKeyExists(ctx, pool, utils.ProtocolHistoryCursorName(blendProtocolID)),
		"history cursor should not exist before migration runs")

	// ------------------------------------------------------------------
	// Phase 2: protocol-setup marks BLEND's classification status.
	// ------------------------------------------------------------------
	exitCode, logs, err := s.testEnv.Containers.RunWalletBackendCommand(ctx,
		"wallet-backend-blend-protocol-setup", "protocol-setup --protocol-id "+blendProtocolID, nil)
	s.Require().NoError(err)
	s.Require().Zerof(exitCode, "protocol-setup should exit 0 (see `docker logs wallet-backend-blend-protocol-setup`); logs:\n%s", logs)

	// ------------------------------------------------------------------
	// Phase 3: protocol-migrate current-state (from the stack's start
	// ledger) and protocol-migrate history (from oldest_ingest_ledger),
	// both against the datastore backend fed by a host-side exporter —
	// see data_migration_test.go's TestProtocolSetupThenCurrentStateMigration
	// for the full rationale.
	// ------------------------------------------------------------------
	oldestLedger, err := models.IngestStore.Get(ctx, data.OldestLedgerCursorName)
	s.Require().NoError(err)
	s.Require().Greater(oldestLedger, uint32(0), "oldest_ledger_cursor should be set by live ingestion")

	rpcURL, err := s.testEnv.Containers.RPCContainer.GetConnectionString(ctx)
	s.Require().NoError(err)
	objectStoreEndpoint, err := s.testEnv.Containers.ObjectStoreContainer.GetConnectionString(ctx)
	s.Require().NoError(err)
	// The exporter must start at the oldest cursor (not stack.StartLedger):
	// protocol-migrate history reads its own start from oldest_ingest_ledger.
	stopExporter := infrastructure.StartLedgerExporter(s.T(), rpcURL, objectStoreEndpoint, oldestLedger)
	defer stopExporter()

	currentStateCmd := fmt.Sprintf("protocol-migrate current-state --protocol-id %s "+
		"--ledger-backend-type datastore --start-ledger %d --window-size %d", blendProtocolID, stack.StartLedger,
		infrastructure.BlendCurrentStateWindowSize)
	exitCode, logs, err = s.testEnv.Containers.RunWalletBackendCommand(ctx,
		"wallet-backend-blend-protocol-migrate-current-state", currentStateCmd, s.testEnv.Containers.DatastoreEnv())
	s.Require().NoError(err)
	s.Require().Zerof(exitCode, "protocol-migrate current-state should exit 0 (see `docker logs wallet-backend-blend-protocol-migrate-current-state`); logs:\n%s", logs)

	historyCmd := fmt.Sprintf("protocol-migrate history --protocol-id %s "+
		"--ledger-backend-type datastore --window-size 10", blendProtocolID)
	exitCode, logs, err = s.testEnv.Containers.RunWalletBackendCommand(ctx,
		"wallet-backend-blend-protocol-migrate-history", historyCmd, s.testEnv.Containers.DatastoreEnv())
	s.Require().NoError(err)
	s.Require().Zerof(exitCode, "protocol-migrate history should exit 0 (see `docker logs wallet-backend-blend-protocol-migrate-history`); logs:\n%s", logs)

	// ------------------------------------------------------------------
	// Phase 4: post-assertions.
	// ------------------------------------------------------------------
	protocols, err := models.Protocols.GetByIDs(ctx, []string{blendProtocolID})
	s.Require().NoError(err)
	s.Require().Len(protocols, 1)
	s.Assert().Equal(data.StatusSuccess, protocols[0].ClassificationStatus, "classification status should be success")
	s.Assert().Equal(data.StatusSuccess, protocols[0].CurrentStateMigrationStatus, "current-state migration status should be success")
	s.Assert().Equal(data.StatusSuccess, protocols[0].HistoryMigrationStatus, "history migration status should be success")

	s.Assert().True(s.ingestStoreKeyExists(ctx, pool, utils.ProtocolCurrentStateCursorName(blendProtocolID)))
	s.Assert().True(s.ingestStoreKeyExists(ctx, pool, utils.ProtocolHistoryCursorName(blendProtocolID)))
	currentStateCursor, err := models.IngestStore.Get(ctx, utils.ProtocolCurrentStateCursorName(blendProtocolID))
	s.Require().NoError(err)
	s.Assert().GreaterOrEqual(currentStateCursor, stack.StartLedger, "current-state cursor should have advanced past its init value")

	// The phase-1 fixture performs no claims, so the claimed-total accumulators
	// must exist (created by migration) and be empty — a guard that current-state
	// indexing folds nothing spurious into them.
	s.Assert().Zero(s.countRows(ctx, pool, "blend_pool_claimed"))
	s.Assert().Zero(s.countRows(ctx, pool, "blend_backstop_claimed"))

	// blend_pools
	pools, err := models.Blend.Pools.GetByIDs(ctx, []string{stack.PoolID})
	s.Require().NoError(err)
	s.Require().Len(pools, 1)
	poolRow := pools[0]
	s.Require().NotNil(poolRow.Status)
	s.Assert().Equal(int32(0), *poolRow.Status)
	s.Require().NotNil(poolRow.BackstopRate)
	s.Assert().Equal(int32(1_000_000), *poolRow.BackstopRate)
	s.Require().NotNil(poolRow.MaxPositions)
	s.Assert().Equal(int32(4), *poolRow.MaxPositions)
	s.Require().NotNil(poolRow.Name)
	s.Assert().Equal(stack.PoolName, *poolRow.Name)
	s.Assert().Equal(stack.OracleID, string(poolRow.OracleContractID))

	// blend_reserves: exactly 2 rows (USDC index 0, XLM index 1).
	reserves, err := models.Blend.Reserves.GetByPools(ctx, []string{stack.PoolID})
	s.Require().NoError(err)
	s.Require().Len(reserves, 2)
	usdcReserve := findPositionInReserves(reserves, 0)
	xlmReserve := findPositionInReserves(reserves, 1)
	s.Require().NotNil(usdcReserve)
	s.Require().NotNil(xlmReserve)
	s.Assert().Equal(stack.USDCTokenID, string(usdcReserve.AssetContractID))
	s.Assert().Equal(stack.XLMTokenID, string(xlmReserve.AssetContractID))
	s.Assert().True(usdcReserve.Enabled)
	s.Assert().True(xlmReserve.Enabled)
	s.Assert().NotEmpty(usdcReserve.BRate)
	s.Assert().NotEmpty(usdcReserve.DRate)
	s.Assert().NotEmpty(xlmReserve.BRate)
	s.Assert().NotEmpty(xlmReserve.DRate)

	// blend_positions: supplier.
	supplierPositions, err := models.Blend.Positions.GetByAccount(ctx, stack.Supplier.Address())
	s.Require().NoError(err)
	supplierUSDC := findPositionByIndex(supplierPositions, 0)
	supplierXLM := findPositionByIndex(supplierPositions, 1)
	s.Require().NotNil(supplierUSDC)
	s.Require().NotNil(supplierXLM)
	s.Assert().Greater(parseBigIntStr(s.T(), supplierUSDC.SupplyBTokens).Sign(), 0)
	s.Assert().Greater(parseBigIntStr(s.T(), supplierUSDC.CollateralBTokens).Sign(), 0)
	s.Assert().Greater(parseBigIntStr(s.T(), supplierXLM.SupplyBTokens).Sign(), 0)

	expectedSupplierNetSuppliedUSDC := big.NewInt(infrastructure.BlendSupplierSupplyUSDC + infrastructure.BlendSupplierSupplyCollateralUSDC)
	s.Assert().Zero(parseBlendDecimalToBigInt(s.T(), supplierUSDC.NetSupplied).Cmp(expectedSupplierNetSuppliedUSDC),
		"supplier's USDC net_supplied should equal SupplyUSDC + SupplyCollateralUSDC")
	expectedSupplierNetSuppliedXLM := big.NewInt(infrastructure.BlendSupplierSupplyXLM)
	s.Assert().Zero(parseBlendDecimalToBigInt(s.T(), supplierXLM.NetSupplied).Cmp(expectedSupplierNetSuppliedXLM),
		"supplier's XLM net_supplied should equal SupplyXLM")

	// blend_positions: borrower.
	borrowerPositions, err := models.Blend.Positions.GetByAccount(ctx, stack.Borrower.Address())
	s.Require().NoError(err)
	borrowerUSDC := findPositionByIndex(borrowerPositions, 0)
	borrowerXLM := findPositionByIndex(borrowerPositions, 1)
	s.Require().NotNil(borrowerUSDC)
	s.Require().NotNil(borrowerXLM)
	s.Assert().Greater(parseBigIntStr(s.T(), borrowerUSDC.CollateralBTokens).Sign(), 0)
	s.Assert().Greater(parseBigIntStr(s.T(), borrowerXLM.LiabilityDTokens).Sign(), 0)

	// The partial repayment removes its share of the cost basis: the dTokens
	// left over the dTokens held before it.
	liabilityAfter := parseBigIntStr(s.T(), borrowerXLM.LiabilityDTokens)
	repaidDTokens := latestBlendChangeTokens(ctx, s.T(), pool, stack.Borrower.Address(), "BLEND_DEBT", "REPAY", "dTokens")
	liabilityBefore := new(big.Int).Add(liabilityAfter, repaidDTokens)
	expectedBorrowerNetBorrowedXLM := new(big.Int).Mul(big.NewInt(infrastructure.BlendBorrowerBorrowXLM), liabilityAfter)
	expectedBorrowerNetBorrowedXLM.Quo(expectedBorrowerNetBorrowedXLM, liabilityBefore)
	gotBorrowerNetBorrowedXLM := parseBlendDecimalToBigInt(s.T(), borrowerXLM.NetBorrowed)
	s.Assert().LessOrEqualf(new(big.Int).Abs(new(big.Int).Sub(gotBorrowerNetBorrowedXLM, expectedBorrowerNetBorrowedXLM)).Int64(), int64(1),
		"borrower's XLM net_borrowed should be BorrowXLM × %s/%s = %s, got %s", liabilityAfter, liabilityBefore, expectedBorrowerNetBorrowedXLM, gotBorrowerNetBorrowedXLM)

	// blend_backstop_positions: whale.
	backstopPositions, err := models.Blend.BackstopPositions.GetByAccount(ctx, stack.Whale.Address())
	s.Require().NoError(err)
	s.Require().Len(backstopPositions, 1)
	whaleBackstop := backstopPositions[0]
	s.Assert().Equal(stack.PoolID, string(whaleBackstop.PoolContractID))
	s.Assert().Equal("500000000000", whaleBackstop.Shares, "first-ever backstop deposit mints shares 1:1")
	s.Assert().Empty(whaleBackstop.Q4W, "no queued withdrawals in phase 1")

	// blend_backstop_pools.
	backstopPools, err := models.Blend.BackstopPools.GetByIDs(ctx, []string{stack.PoolID})
	s.Require().NoError(err)
	s.Require().Len(backstopPools, 1)
	s.Assert().Greater(parseBigIntStr(s.T(), backstopPools[0].Shares).Sign(), 0)
	s.Assert().Greater(parseBigIntStr(s.T(), backstopPools[0].Tokens).Sign(), 0)

	// state_changes: Blend counts by (account, category, reason).
	s.Assert().Equal(2, s.countBlendCategoryReason(ctx, pool, stack.Supplier.Address(), "BLEND_SUPPLY", "CREDIT"))
	s.Assert().Equal(1, s.countBlendCategoryReason(ctx, pool, stack.Supplier.Address(), "BLEND_COLLATERAL", "CREDIT"))
	s.Assert().Equal(1, s.countBlendCategoryReason(ctx, pool, stack.Borrower.Address(), "BLEND_COLLATERAL", "CREDIT"))
	s.Assert().Equal(1, s.countBlendCategoryReason(ctx, pool, stack.Borrower.Address(), "BLEND_DEBT", "BORROW"))
	s.Assert().Equal(1, s.countBlendCategoryReason(ctx, pool, stack.Borrower.Address(), "BLEND_DEBT", "REPAY"))
	s.Assert().Equal(1, s.countBlendCategoryReason(ctx, pool, stack.Whale.Address(), "BLEND_BACKSTOP", "CREDIT"))

	// blend_positions: reopener, closed and reopened inside one current-state window.
	s.assertReopenerAfterReopen(ctx, pool, models, stack)

	s.assertAllBlendPoolIDs(ctx, pool, stack.PoolID)

	// ------------------------------------------------------------------
	// Phase 5: protocol-migrate history --rebuild repairs both corruption
	// shapes — a row with a wrong value and a missing row — over exactly
	// the ledger range it is given.
	// ------------------------------------------------------------------
	s.runHistoryRebuild(ctx, pool, models, stack)
}

// runHistoryRebuild corrupts one migrated Blend state change in place, deletes
// another, wipes and re-migrates the protocol's history, and asserts the
// corrupted value is restored and the deleted row is back — without disturbing
// other namespaces or the classification-owned contract_tokens.
func (s *BlendMigrationTestSuite) runHistoryRebuild(ctx context.Context, pool *pgxpool.Pool, models *data.Models, stack *infrastructure.BlendStack) {
	// The borrower's BORROW and REPAY rows are single, uniquely identifiable
	// state changes.
	var repayAmount string
	err := pool.QueryRow(ctx,
		`SELECT amount FROM state_changes
		 WHERE account_id = $1 AND state_change_category = 'BLEND_DEBT' AND state_change_reason = 'REPAY'`,
		s.addressBytes(stack.Borrower.Address())).Scan(&repayAmount)
	s.Require().NoError(err, "the BLEND_DEBT/REPAY row asserted above must exist")

	blendBefore := s.countBlendStateChanges(ctx, pool)
	nonBlendBefore := s.countNonBlendStateChanges(ctx, pool)
	contractTokensBefore := s.countRows(ctx, pool, "contract_tokens")

	// Corrupt the REPAY amount in place — the decode-bug shape the rebuild
	// exists for: the row is present but its value is wrong.
	const corruptAmount = "999999999999"
	s.Require().NotEqual(corruptAmount, repayAmount)
	tag, err := pool.Exec(ctx,
		`UPDATE state_changes SET amount = $2
		 WHERE account_id = $1 AND state_change_category = 'BLEND_DEBT' AND state_change_reason = 'REPAY'`,
		s.addressBytes(stack.Borrower.Address()), corruptAmount)
	s.Require().NoError(err)
	s.Require().EqualValues(1, tag.RowsAffected())

	// And punch a hole — the missing-row shape (events never decoded at all).
	tag, err = pool.Exec(ctx,
		`DELETE FROM state_changes
		 WHERE account_id = $1 AND state_change_category = 'BLEND_DEBT' AND state_change_reason = 'BORROW'`,
		s.addressBytes(stack.Borrower.Address()))
	s.Require().NoError(err)
	s.Require().EqualValues(1, tag.RowsAffected())
	s.Require().Zero(s.countBlendCategoryReason(ctx, pool, stack.Borrower.Address(), "BLEND_DEBT", "BORROW"),
		"the row must be gone before the rebuild runs")

	rebuildCmd := fmt.Sprintf("protocol-migrate history --protocol-id %s --rebuild "+
		"--ledger-backend-type datastore --window-size 10", blendProtocolID)
	exitCode, logs, err := s.testEnv.Containers.RunWalletBackendCommand(ctx,
		"wallet-backend-blend-protocol-migrate-history-rebuild", rebuildCmd, s.testEnv.Containers.DatastoreEnv())
	s.Require().NoError(err)
	s.Require().Zerof(exitCode, "protocol-migrate history --rebuild should exit 0 (see `docker logs wallet-backend-blend-protocol-migrate-history-rebuild`); logs:\n%s", logs)

	// Both corruption shapes are repaired, and the table as a whole is where
	// it started: the rebuild re-derived its range rather than duplicating or
	// dropping rows.
	s.Assert().Equal(1, s.countBlendCategoryReason(ctx, pool, stack.Borrower.Address(), "BLEND_DEBT", "BORROW"),
		"the rebuild should have re-derived the deleted BORROW row")
	var repairedAmount string
	err = pool.QueryRow(ctx,
		`SELECT amount FROM state_changes
		 WHERE account_id = $1 AND state_change_category = 'BLEND_DEBT' AND state_change_reason = 'REPAY'`,
		s.addressBytes(stack.Borrower.Address())).Scan(&repairedAmount)
	s.Require().NoError(err)
	s.Assert().Equal(repayAmount, repairedAmount,
		"the rebuild should have replaced the corrupted REPAY amount with the re-derived value")
	s.Assert().Equal(blendBefore, s.countBlendStateChanges(ctx, pool))
	s.Assert().Equal(nonBlendBefore, s.countNonBlendStateChanges(ctx, pool),
		"a Blend history rebuild must not touch other namespaces' state changes")
	s.Assert().Equal(contractTokensBefore, s.countRows(ctx, pool, "contract_tokens"),
		"contract_tokens is classification-owned and must survive a rebuild")

	// The rebuild ends the way a migration does: ownership handed back to live
	// ingestion at the frontier, statuses at success.
	cursorAfter, err := models.IngestStore.Get(ctx, utils.ProtocolHistoryCursorName(blendProtocolID))
	s.Require().NoError(err)
	s.Assert().Positive(cursorAfter, "the handoff leaves the cursor at live's frontier")

	protocols, err := models.Protocols.GetByIDs(ctx, []string{blendProtocolID})
	s.Require().NoError(err)
	s.Require().Len(protocols, 1)
	s.Assert().Equal(data.StatusSuccess, protocols[0].HistoryMigrationStatus)
	s.Assert().Equal(data.StatusSuccess, protocols[0].CurrentStateMigrationStatus)
}

// assertReopenerAfterReopen asserts the reopener's XLM row after phase 1, which fully closed its
// XLM supply and debt in one ledger and opened both again in a later ledger of the same
// current-state window. The cost basis holds only what was supplied and borrowed after the close.
func (s *BlendMigrationTestSuite) assertReopenerAfterReopen(ctx context.Context, pool *pgxpool.Pool, models *data.Models, stack *infrastructure.BlendStack) {
	reopener := stack.Reopener.Address()
	positions, err := models.Blend.Positions.GetByAccount(ctx, reopener)
	s.Require().NoError(err)
	xlm := findPositionByIndex(positions, 1)
	s.Require().NotNil(xlm)
	s.Assert().Greater(parseBigIntStr(s.T(), xlm.SupplyBTokens).Sign(), 0)
	s.Assert().Greater(parseBigIntStr(s.T(), xlm.LiabilityDTokens).Sign(), 0)
	s.Assert().Zerof(parseBlendDecimalToBigInt(s.T(), xlm.NetSupplied).Cmp(big.NewInt(infrastructure.BlendReopenerResupplyXLM)),
		"net_supplied should equal the supply made after the full close, got %s", xlm.NetSupplied)
	s.Assert().Zerof(parseBlendDecimalToBigInt(s.T(), xlm.NetBorrowed).Cmp(big.NewInt(infrastructure.BlendReopenerReborrowXLM)),
		"net_borrowed should equal the borrow made after the full close, got %s", xlm.NetBorrowed)

	// The close paid out more than was supplied and repaid more than was borrowed, so a cost
	// basis carried across it would differ from the amounts above by the accrued interest.
	withdrawn, closeLedger := latestBlendChange(ctx, s.T(), pool, reopener, "BLEND_SUPPLY", "DEBIT")
	s.Assert().Greaterf(withdrawn.Cmp(big.NewInt(infrastructure.BlendReopenerSupplyXLM)), 0,
		"the full withdrawal should include accrued supply interest, got %s", withdrawn)
	repaid, _ := latestBlendChange(ctx, s.T(), pool, reopener, "BLEND_DEBT", "REPAY")
	s.Assert().Greaterf(repaid.Cmp(big.NewInt(infrastructure.BlendReopenerBorrowXLM)), 0,
		"the full repayment should include accrued debt interest, got %s", repaid)

	// The close and the reopen are different ledgers of one current-state write.
	_, reopenLedger := latestBlendChange(ctx, s.T(), pool, reopener, "BLEND_SUPPLY", "CREDIT")
	s.Assert().Less(closeLedger, reopenLedger)
	window := func(ledger uint32) uint32 {
		return (ledger - stack.StartLedger) / infrastructure.BlendCurrentStateWindowSize
	}
	s.Assert().Equalf(window(closeLedger), window(reopenLedger),
		"the close (ledger %d) and the reopen (ledger %d) should share a current-state window starting from ledger %d",
		closeLedger, reopenLedger, stack.StartLedger)
}

// countNonBlendStateChanges counts the state changes owned by every namespace
// other than Blend's — the rows a Blend rebuild must leave untouched.
func (s *BlendMigrationTestSuite) countNonBlendStateChanges(ctx context.Context, pool *pgxpool.Pool) int {
	var count int
	err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM state_changes WHERE state_change_category NOT LIKE 'BLEND\_%'`).Scan(&count)
	s.Require().NoError(err)
	return count
}

// findPositionInReserves returns the blend_reserves row for reserveIndex, or nil.
func findPositionInReserves(reserves []blenddata.Reserve, reserveIndex int32) *blenddata.Reserve {
	for i := range reserves {
		if reserves[i].ReserveIndex == reserveIndex {
			return &reserves[i]
		}
	}
	return nil
}

// ============================================================================
// BlendLiveIngestionTestSuite
// ============================================================================

// BlendLiveIngestionTestSuite drives Blend v2 phase-2 ops (withdrawals,
// backstop queue/dequeue, emissions claims, liquidation) under live ingestion
// and asserts the result primarily over GraphQL (testEnv.WBClient), with a
// handful of DB-level assertions for state the GraphQL surface doesn't expose
// directly (emissions config rows, post-liquidation cost-basis positions).
//
// All steps run inside a single test method — rather than testify's
// alphabetically-ordered separate methods — since the steps are strictly
// sequential (each depends on the previous step's on-chain/DB state).
type BlendLiveIngestionTestSuite struct {
	suite.Suite
	testEnv *infrastructure.TestEnvironment
	stack   *infrastructure.BlendStack
}

func (s *BlendLiveIngestionTestSuite) setupDB() (*pgxpool.Pool, func()) {
	ctx := context.Background()
	dbURL, err := s.testEnv.Containers.GetWalletDBConnectionString(ctx)
	s.Require().NoError(err)

	pool, err := db.OpenDBConnectionPool(ctx, dbURL)
	s.Require().NoError(err)

	return pool, func() { pool.Close() }
}

func (s *BlendLiveIngestionTestSuite) setupModels(pool *pgxpool.Pool) *data.Models {
	dbMetrics := metrics.NewMetrics(prometheus.NewRegistry()).DB
	models, err := data.NewModels(pool, dbMetrics)
	s.Require().NoError(err)

	return models
}

// assertApproxRelative asserts actual is within tolerance (a fraction, e.g.
// 0.01 for 1%) of expected.
func (s *BlendLiveIngestionTestSuite) assertApproxRelative(expected, actual, tolerance float64) {
	diff := math.Abs(actual-expected) / expected
	s.Assert().LessOrEqualf(diff, tolerance, "expected ~%v, got %v (relative diff %v)", expected, actual, diff)
}

// fetchBlendChanges fetches an account's Blend state changes filtered to one
// (category, reason) pair, type-asserting every node to the concrete type SC.
func fetchBlendChanges[SC wbtypes.StateChangeNode](s *BlendLiveIngestionTestSuite, ctx context.Context, address, category, reason string) []SC {
	first := int32(50)
	cat := wbtypes.StateChangeCategory(category)
	rsn := wbtypes.StateChangeReason(reason)
	conn, err := s.testEnv.WBClient.GetAccountStateChanges(ctx, address,
		&wbclient.StateChangeFilter{Category: &cat, Reason: &rsn}, nil, &wbclient.Page{First: &first})
	s.Require().NoError(err)
	s.Require().NotNil(conn)

	out := make([]SC, 0, len(conn.Edges))
	for _, e := range conn.Edges {
		s.Require().NotNil(e.Node, "expected a non-null state change node for %s/%s", category, reason)
		sc, ok := e.Node.(SC)
		s.Require().Truef(ok, "expected %T node for %s/%s, got %T", *new(SC), category, reason, e.Node)
		out = append(out, sc)
	}
	return out
}

// fetchOneBlendChange asserts an account has exactly one (category, reason)
// state change and returns it.
func fetchOneBlendChange[SC wbtypes.StateChangeNode](s *BlendLiveIngestionTestSuite, ctx context.Context, address, category, reason string) SC {
	changes := fetchBlendChanges[SC](s, ctx, address, category, reason)
	s.Require().Lenf(changes, 1, "expected exactly one %s/%s state change", category, reason)
	return changes[0]
}

func (s *BlendLiveIngestionTestSuite) TestBlendLiveIngestion() {
	ctx := context.Background()
	stack := s.stack

	// ------------------------------------------------------------------
	// Step 1: restart ingest with the Blend price-snapshot interval wired
	// in. The snapshot task reads the backstop's Comet LP token from the
	// backstop's BToken instance key, so no Comet address is configured.
	// ------------------------------------------------------------------
	err := s.testEnv.RestartIngestContainer(ctx, map[string]string{
		"BLEND_PRICE_INTERVAL": "5s",
	})
	s.Require().NoError(err)
	s.Require().NoError(s.testEnv.Containers.WaitForIngestCatchup(ctx))

	pool, cleanup := s.setupDB()
	defer cleanup()
	models := s.setupModels(pool)

	// ------------------------------------------------------------------
	// Step 2: oracle prices. Exactly 4 rows: (oracle,USDC), (oracle,XLM),
	// (backstop,backstop) [LP share, self-priced], (backstop,BLND). BLND is
	// not a reserve, so the SEP-40 leg never snapshots it under the oracle.
	// ------------------------------------------------------------------
	s.Require().Eventually(func() bool {
		prices, priceErr := models.Blend.OraclePrices.GetByOracles(ctx, []string{stack.OracleID, stack.BackstopID})
		if priceErr != nil || len(prices) != 4 {
			return false
		}
		now := time.Now().Unix()
		for _, p := range prices {
			if p.PriceDecimals != 7 {
				return false
			}
			if p.PriceTimestamp < now-120 {
				return false
			}
		}
		return true
	}, 90*time.Second, 5*time.Second, "expected 4 fresh blend_oracle_prices rows within 90s")

	// ------------------------------------------------------------------
	// Step 3: the reopener fully closes its XLM supply and debt and opens
	// both again in a later ledger, with the closed row read in between.
	// It runs before phase 2, whose USDC price crash leaves the reopener's
	// USDC collateral too small to borrow against. Then phase-2 ops,
	// observing the whale's queued backstop position mid-flight (between
	// queue and dequeue).
	// ------------------------------------------------------------------
	var reopenerClosed *blenddata.Position
	s.testEnv.Containers.SubmitBlendCloseAndReopen(ctx, s.T(), stack,
		infrastructure.BlendReopenerLiveResupplyXLM, infrastructure.BlendReopenerLiveReborrowXLM, func() {
			s.Require().Eventually(func() bool {
				positions, posErr := models.Blend.Positions.GetByAccount(ctx, stack.Reopener.Address())
				if posErr != nil {
					return false
				}
				xlm := findPositionByIndex(positions, 1)
				if xlm == nil || !isZeroAmount(xlm.SupplyBTokens) || !isZeroAmount(xlm.CollateralBTokens) || !isZeroAmount(xlm.LiabilityDTokens) {
					return false
				}
				reopenerClosed = xlm
				return true
			}, 60*time.Second, time.Second, "live ingestion should index the reopener's full close")
		})

	var whaleQueuedPositions *wbtypes.BlendAccountPositions
	s.testEnv.Containers.SubmitBlendPhase2Ops(ctx, s.T(), stack, func() {
		s.Require().NoError(s.testEnv.Containers.WaitForIngestCatchup(ctx))
		var posErr error
		whaleQueuedPositions, posErr = s.testEnv.WBClient.GetAccountBlendPositions(ctx, stack.Whale.Address())
		s.Require().NoError(posErr)
	})
	s.Require().NoError(s.testEnv.Containers.WaitForIngestCatchup(ctx))
	// Let the 5s price interval re-snapshot the crashed USDC price.
	time.Sleep(6 * time.Second)

	s.assertQueuedWhalePositions(whaleQueuedPositions, stack)

	// ------------------------------------------------------------------
	// Step 4: blendPools.
	// ------------------------------------------------------------------
	poolsList, err := s.testEnv.WBClient.GetBlendPools(ctx)
	s.Require().NoError(err)
	s.Require().Len(poolsList, 1, "exactly one Blend pool should exist")
	catalogPool := poolsList[0]
	s.assertPoolCatalog(catalogPool, stack)

	// ------------------------------------------------------------------
	// Step 5: blendPool(known) / blendPool(unknown).
	// ------------------------------------------------------------------
	onePool, err := s.testEnv.WBClient.GetBlendPool(ctx, stack.PoolID)
	s.Require().NoError(err)
	s.Require().NotNil(onePool)
	s.Assert().Equal(catalogPool.Address, onePool.Address)
	s.Assert().Equal(catalogPool.Name, onePool.Name)

	unknownPool, err := s.testEnv.WBClient.GetBlendPool(ctx, randomContractAddress(s.T()))
	s.Require().NoError(err)
	s.Assert().Nil(unknownPool, "an unknown but valid pool address should resolve to nil, not an error")

	// ------------------------------------------------------------------
	// Step 6: supplier positions.
	// ------------------------------------------------------------------
	supplierPositions, err := s.testEnv.WBClient.GetAccountBlendPositions(ctx, stack.Supplier.Address())
	s.Require().NoError(err)
	s.assertSupplierPositions(supplierPositions, stack)

	// ------------------------------------------------------------------
	// Step 7: borrower positions.
	// ------------------------------------------------------------------
	borrowerPositions, err := s.testEnv.WBClient.GetAccountBlendPositions(ctx, stack.Borrower.Address())
	s.Require().NoError(err)
	s.assertBorrowerPositions(borrowerPositions, stack)

	// ------------------------------------------------------------------
	// Step 8: whale backstop (post-dequeue final state).
	// ------------------------------------------------------------------
	whalePositions, err := s.testEnv.WBClient.GetAccountBlendPositions(ctx, stack.Whale.Address())
	s.Require().NoError(err)
	s.assertWhaleFinalPositions(whalePositions, stack)

	// ------------------------------------------------------------------
	// Step 9: state changes.
	// ------------------------------------------------------------------
	s.assertStateChanges(ctx, stack)

	// ------------------------------------------------------------------
	// Step 10: emissions DB rows.
	// ------------------------------------------------------------------
	s.assertEmissionsRows(ctx, models, stack)

	// ------------------------------------------------------------------
	// Step 11: post-liquidation positions (DB-level).
	// ------------------------------------------------------------------
	s.assertPostLiquidationPositions(ctx, models, stack)

	// ------------------------------------------------------------------
	// Step 12: reopener cost basis across the live close and reopen.
	// ------------------------------------------------------------------
	s.assertReopenerPositions(ctx, pool, models, stack, reopenerClosed)
}

// isZeroAmount reports whether a Blend integer column holds zero. It does not
// fail the test, so it is safe inside an Eventually condition.
func isZeroAmount(s string) bool {
	n, ok := new(big.Int).SetString(s, 10)
	return ok && n.Sign() == 0
}

// assertQueuedWhalePositions asserts the whale's backstop position while its
// withdrawal is queued (between BackstopQueueWithdrawal and
// BackstopDequeueWithdrawal).
//
// bp.Shares reflects only the ACTIVE (non-queued) share balance: entries.go's
// decodeBackstopUserBalance decodes it as a straight passthrough of the
// contract's on-chain UserBalance.shares field, and blend_positions.go's
// buildBackstopPosition doc comment states this explicitly ("bp.Shares holds
// only the ACTIVE share balance — queued-for-withdrawal shares live in
// bp.Q4W"). Queuing a withdrawal therefore moves shares out of the active
// balance into Q4W, so the active balance during the queued window is
// 500,000,000,000 (initial) - 50,000,000,000 (queued) = 450,000,000,000.
func (s *BlendLiveIngestionTestSuite) assertQueuedWhalePositions(positions *wbtypes.BlendAccountPositions, stack *infrastructure.BlendStack) {
	s.Require().NotNil(positions)
	s.Require().Len(positions.Backstop, 1)
	bp := positions.Backstop[0]
	s.Assert().Equal(stack.PoolID, bp.PoolAddress)
	s.Assert().Equal("450000000000", bp.Shares,
		"active shares should be reduced by the queued amount while the withdrawal is pending")

	s.Require().Len(bp.Q4W, 1)
	q := bp.Q4W[0]
	s.Assert().Equal("50000000000", q.Amount)
	now := time.Now().Unix()
	s.Assert().GreaterOrEqual(q.Expiration, now+16*86400)
	s.Assert().LessOrEqual(q.Expiration, now+18*86400)
	s.Assert().Greater(parseBigIntStr(s.T(), q.LpTokens).Sign(), 0)
	s.Assert().NotNil(q.UsdValue)
}

// assertPoolCatalog asserts blendPools/blendPool's pool-wide catalog view.
func (s *BlendLiveIngestionTestSuite) assertPoolCatalog(p wbtypes.BlendPool, stack *infrastructure.BlendStack) {
	s.Assert().Equal(stack.PoolID, p.Address)
	s.Require().NotNil(p.Name)
	s.Assert().Equal(stack.PoolName, *p.Name)
	s.Require().NotNil(p.Status)
	s.Assert().Equal(wbtypes.BlendPoolStatusAdminActive, *p.Status)
	s.Require().NotNil(p.BackstopRate)
	s.Assert().Equal(int32(1_000_000), *p.BackstopRate)
	s.Require().NotNil(p.MaxPositions)
	s.Assert().Equal(int32(4), *p.MaxPositions)
	s.Require().NotNil(p.OracleContractID)
	s.Assert().Equal(stack.OracleID, *p.OracleContractID)
	// The stack's setup calls backstop.add_reward for this pool, so the backstop's reward-zone
	// entry lists it and blend_pools.in_reward_zone is set from that entry.
	s.Assert().True(p.InRewardZone, "the stack adds the pool to the backstop reward zone")
	s.Assert().NotNil(p.SuppliedUsd)
	s.Assert().NotNil(p.BorrowedUsd)
	s.Assert().NotNil(p.BackstopUsd)
	s.Assert().NotNil(p.NetApy)
	s.Require().Len(p.Reserves, 2)

	usdc := findReserveByAsset(p.Reserves, stack.USDCTokenID)
	xlm := findReserveByAsset(p.Reserves, stack.XLMTokenID)
	s.Require().NotNil(usdc)
	s.Require().NotNil(xlm)

	s.Assert().True(usdc.Enabled)
	s.Assert().True(xlm.Enabled)

	s.Require().NotNil(usdc.CFactor)
	s.Assert().Equal(int32(9_500_000), *usdc.CFactor)
	s.Require().NotNil(usdc.LFactor)
	s.Assert().Equal(int32(9_500_000), *usdc.LFactor)
	s.Require().NotNil(xlm.CFactor)
	s.Assert().Equal(int32(9_000_000), *xlm.CFactor)
	s.Require().NotNil(xlm.LFactor)
	s.Assert().Equal(int32(9_000_000), *xlm.LFactor)

	s.Assert().NotNil(usdc.SupplyApy)
	s.Assert().NotNil(usdc.BorrowApy)
	s.Assert().NotNil(xlm.SupplyApy)
	s.Assert().NotNil(xlm.BorrowApy)

	s.Require().NotNil(usdc.PriceUsd)
	// USDC's oracle price was crashed to $0.005 in the liquidation fixture.
	s.assertApproxRelative(0.005, *usdc.PriceUsd, 0.01)
	s.Require().NotNil(xlm.PriceUsd)
	s.assertApproxRelative(0.10, *xlm.PriceUsd, 0.01)

	s.Assert().Greater(parseBigIntStr(s.T(), usdc.SuppliedTokens).Sign(), 0)
	s.Assert().Greater(parseBigIntStr(s.T(), xlm.SuppliedTokens).Sign(), 0)
	s.Assert().Greater(parseBigIntStr(s.T(), xlm.BorrowedTokens).Sign(), 0)

	s.Require().NotNil(xlm.Utilization)
	s.Assert().Greater(*xlm.Utilization, 0.0)

	s.Assert().NotNil(usdc.EmissionsSupplyApr, "USDC reserve has bToken emissions configured")
}

// assertSupplierPositions asserts the supplier's positions after phase-2
// withdrawals and an emissions claim.
func (s *BlendLiveIngestionTestSuite) assertSupplierPositions(positions *wbtypes.BlendAccountPositions, stack *infrastructure.BlendStack) {
	s.Require().NotNil(positions)
	s.Require().Len(positions.Pools, 1)
	pp := positions.Pools[0]
	s.Assert().Equal(stack.PoolID, pp.PoolAddress)
	s.Require().NotNil(pp.PoolName)
	s.Assert().Equal(stack.PoolName, *pp.PoolName)
	s.Assert().NotNil(pp.UsdValue)
	s.Assert().NotNil(pp.SuppliedUsd)
	s.Assert().NotNil(pp.NetApy)
	s.Assert().Greater(parseBigIntStr(s.T(), pp.ClaimedBlnd).Sign(), 0, "supplier claimed pool emissions in phase 2")

	usdcPos := findReservePositionByAsset(pp.Reserves, stack.USDCTokenID)
	xlmPos := findReservePositionByAsset(pp.Reserves, stack.XLMTokenID)
	s.Require().NotNil(usdcPos)
	s.Require().NotNil(xlmPos)

	s.Assert().Greater(parseBigIntStr(s.T(), usdcPos.SuppliedTokens).Sign(), 0)
	s.Assert().Greater(parseBigIntStr(s.T(), usdcPos.CollateralTokens).Sign(), 0)
	s.Assert().NotNil(usdcPos.SuppliedUsd)
	s.Assert().NotNil(usdcPos.PriceUsd)
	s.Assert().GreaterOrEqual(parseBigIntStr(s.T(), usdcPos.InterestEarned).Sign(), 0)
	s.Assert().GreaterOrEqual(parseBigIntStr(s.T(), usdcPos.EmissionsEarnedBlnd).Sign(), 0)

	s.Assert().Greater(parseBigIntStr(s.T(), xlmPos.SuppliedTokens).Sign(), 0)

	s.Assert().Empty(positions.ActiveAuctions, "the supplier is never an auction owner")
}

// assertBorrowerPositions asserts the borrower's positions after the
// liquidation auction partially absorbed its debt and collateral.
func (s *BlendLiveIngestionTestSuite) assertBorrowerPositions(positions *wbtypes.BlendAccountPositions, stack *infrastructure.BlendStack) {
	s.Require().NotNil(positions)
	s.Require().Len(positions.Pools, 1)
	pp := positions.Pools[0]

	xlmPos := findReservePositionByAsset(pp.Reserves, stack.XLMTokenID)
	s.Require().NotNil(xlmPos)
	s.Assert().Greater(parseBigIntStr(s.T(), xlmPos.BorrowedTokens).Sign(), 0, "debt remains after a 50% auction fill")
	s.Assert().NotNil(xlmPos.BorrowApy)
	s.Assert().GreaterOrEqual(parseBigIntStr(s.T(), xlmPos.InterestPaid).Sign(), 0)

	usdcPos := findReservePositionByAsset(pp.Reserves, stack.USDCTokenID)
	s.Require().NotNil(usdcPos)
	collateralUSDC := parseBigIntStr(s.T(), usdcPos.CollateralTokens)
	s.Assert().Greater(collateralUSDC.Sign(), 0)
	s.Assert().Less(collateralUSDC.Cmp(big.NewInt(infrastructure.BlendBorrowerSupplyCollateralUSDC)), 0,
		"the liquidation auction should have taken some of the borrower's USDC collateral lot")

	// The fixture fills only BlendAuctionFillPercent of the liquidation auction, so the
	// borrower — the auction owner — still carries the remainder as an active auction.
	s.Require().Len(positions.ActiveAuctions, 1, "a partially filled liquidation auction stays active")
	auction := positions.ActiveAuctions[0]
	s.Assert().Equal(stack.PoolID, auction.PoolAddress)
	s.Require().NotNil(auction.PoolName)
	s.Assert().Equal(stack.PoolName, *auction.PoolName)
	s.Assert().Equal("USER_LIQUIDATION", auction.AuctionType)
	s.Assert().Greater(auction.StartBlock, int32(0))
	s.Assert().NotEmpty(auction.Lot, "the remaining lot is the borrower's collateral bTokens")
	s.Assert().NotEmpty(auction.Bid, "the remaining bid is the borrower's debt dTokens")
	for _, side := range [][]wbtypes.BlendAuctionAmount{auction.Lot, auction.Bid} {
		for _, amt := range side {
			s.Assert().NotEmpty(amt.AssetContractID)
			s.Assert().Greater(parseBigIntStr(s.T(), amt.Amount).Sign(), 0)
		}
	}
}

// assertWhaleFinalPositions asserts the whale's backstop position after the
// queued withdrawal was dequeued (restored) and backstop emissions claimed.
func (s *BlendLiveIngestionTestSuite) assertWhaleFinalPositions(positions *wbtypes.BlendAccountPositions, stack *infrastructure.BlendStack) {
	s.Require().NotNil(positions)
	s.Require().Len(positions.Backstop, 1)
	bp := positions.Backstop[0]
	s.Assert().Equal(stack.PoolID, bp.PoolAddress)
	// The dequeue restores the original 50,000e7-share deposit, and the phase-2 backstop claim
	// re-stakes the claimed LP into the position (backstop.claim deposits rather than pays out),
	// minting a small number of additional shares on top.
	shares := parseBigIntStr(s.T(), bp.Shares)
	s.Assert().Greater(shares.Cmp(big.NewInt(500_000_000_000)), 0,
		"dequeue should have restored the deposit and the backstop claim re-staked LP on top")
	s.Assert().Greater(parseBigIntStr(s.T(), bp.LpTokens).Sign(), 0)
	s.Assert().NotNil(bp.UsdValue)
	s.Assert().Empty(bp.Q4W, "the queued withdrawal was dequeued")
	s.Assert().GreaterOrEqual(parseBigIntStr(s.T(), bp.EmissionsEarnedBlnd).Sign(), 0)

	s.Require().NotNil(bp.Version)
	s.Assert().Equal(wbtypes.BlendVersionV2_1, *bp.Version, "the standalone backstop is pinned as V2_1")
	s.Require().Len(positions.BackstopClaimed, 1, "one backstop is deployed on standalone")
	s.Assert().Equal(wbtypes.BlendVersionV2_1, positions.BackstopClaimed[0].Version)
	s.Assert().Greater(parseBigIntStr(s.T(), positions.BackstopClaimed[0].LpTokens).Sign(), 0, "whale claimed backstop emissions in phase 2")
}

// assertStateChanges asserts the phase-2 Blend state changes over GraphQL.
// Token/Amount/PoolID expectations mirror internal/services/blend/events.go's
// EventRow construction exactly (see decodeWithdrawAmbiguous,
// decodeClaimAmbiguous, decodeBackstopDeposit/WithdrawQueue/WithdrawCancel,
// and the fill rows in decodeFillAuction): supply/collateral debits carry the
// underlying reserve asset (USDC here), a pool emissions claim carries BLND,
// backstop queue rows are share-denominated with no token, a backstop
// emissions claim has neither token nor pool, and auction fills carry their
// per-asset amounts in first-class lot/bid lists.
func (s *BlendLiveIngestionTestSuite) assertStateChanges(ctx context.Context, stack *infrastructure.BlendStack) {
	supplierWithdraw := fetchOneBlendChange[*wbtypes.BlendSupplyChange](s, ctx, stack.Supplier.Address(), "BLEND_SUPPLY", "DEBIT")
	s.Assert().Equal(stack.USDCTokenID, supplierWithdraw.TokenID)
	s.Assert().Equal(stack.PoolID, supplierWithdraw.PoolID)
	s.Assert().Greater(parseBigIntStr(s.T(), supplierWithdraw.Amount).Sign(), 0)

	supplierWithdrawCollateral := fetchOneBlendChange[*wbtypes.BlendCollateralChange](s, ctx, stack.Supplier.Address(), "BLEND_COLLATERAL", "DEBIT")
	s.Assert().Equal(stack.USDCTokenID, supplierWithdrawCollateral.TokenID)
	s.Assert().Equal(stack.PoolID, supplierWithdrawCollateral.PoolID)
	s.Assert().Greater(parseBigIntStr(s.T(), supplierWithdrawCollateral.Amount).Sign(), 0)

	supplierClaim := fetchOneBlendChange[*wbtypes.BlendEmissionsClaimChange](s, ctx, stack.Supplier.Address(), "BLEND_EMISSIONS", "CLAIM")
	s.Require().NotNil(supplierClaim.TokenID)
	s.Assert().Equal(stack.BLNDTokenID, *supplierClaim.TokenID)
	s.Assert().Equal(stack.PoolID, supplierClaim.PoolID)
	s.Assert().Greater(parseBigIntStr(s.T(), supplierClaim.Amount).Sign(), 0)

	whaleQueue := fetchOneBlendChange[*wbtypes.BlendBackstopQueueChange](s, ctx, stack.Whale.Address(), "BLEND_BACKSTOP_QUEUE", "ADD")
	s.Assert().Equal(stack.PoolID, whaleQueue.PoolID)
	s.Assert().Greater(parseBigIntStr(s.T(), whaleQueue.Amount).Sign(), 0)

	whaleCancel := fetchOneBlendChange[*wbtypes.BlendBackstopQueueChange](s, ctx, stack.Whale.Address(), "BLEND_BACKSTOP_QUEUE", "REMOVE")
	s.Assert().Equal(stack.PoolID, whaleCancel.PoolID)
	s.Assert().Greater(parseBigIntStr(s.T(), whaleCancel.Amount).Sign(), 0)

	whaleClaim := fetchOneBlendChange[*wbtypes.BlendBackstopEmissionsClaimChange](s, ctx, stack.Whale.Address(), "BLEND_BACKSTOP_EMISSIONS", "CLAIM")
	s.Assert().Greater(parseBigIntStr(s.T(), whaleClaim.Amount).Sign(), 0,
		"a backstop claim pays out Comet LP tokens; the type carries neither token nor pool")

	borrowerFill := fetchOneBlendChange[*wbtypes.BlendAuctionChange](s, ctx, stack.Borrower.Address(), "BLEND_AUCTION", "FILL")
	s.Assert().Equal(stack.PoolID, borrowerFill.PoolID)
	s.Assert().Equal("USER_LIQUIDATION", borrowerFill.AuctionType)
	s.Assert().Equal(stack.Filler.Address(), borrowerFill.Counterparty)
	s.Assert().Equal(int32(infrastructure.BlendAuctionFillPercent), borrowerFill.FillPercent)
	s.Assert().NotEmpty(borrowerFill.Lot, "a user-liquidation fill moves collateral bTokens through the lot")
	s.Assert().NotEmpty(borrowerFill.Bid, "a user-liquidation fill assumes debt dTokens through the bid")

	fillerFill := fetchOneBlendChange[*wbtypes.BlendAuctionChange](s, ctx, stack.Filler.Address(), "BLEND_AUCTION", "FILL")
	s.Assert().Equal(stack.PoolID, fillerFill.PoolID)
	s.Assert().Equal("USER_LIQUIDATION", fillerFill.AuctionType)
	s.Assert().Equal(stack.Borrower.Address(), fillerFill.Counterparty)
	s.Assert().Equal(int32(infrastructure.BlendAuctionFillPercent), fillerFill.FillPercent,
		"both sides of a fill carry the same fill percentage")
}

// assertEmissionsRows asserts the raw blend_emissions/blend_reserve_emissions
// rows the GraphQL surface derives its emissions figures from.
func (s *BlendLiveIngestionTestSuite) assertEmissionsRows(ctx context.Context, models *data.Models, stack *infrastructure.BlendStack) {
	supplierEmissions, err := models.Blend.Emissions.GetByAccount(ctx, stack.Supplier.Address())
	s.Require().NoError(err)
	hasSupplierBTokenStream := false
	for _, e := range supplierEmissions {
		if e.TokenID == 1 {
			hasSupplierBTokenStream = true
		}
	}
	s.Assert().True(hasSupplierBTokenStream, "expected a token_id=1 (USDC bToken) emission row for the supplier")

	whaleEmissions, err := models.Blend.Emissions.GetByAccount(ctx, stack.Whale.Address())
	s.Require().NoError(err)
	hasWhaleBackstopStream := false
	for _, e := range whaleEmissions {
		if e.TokenID == blenddata.BackstopEmissionTokenID {
			hasWhaleBackstopStream = true
		}
	}
	s.Assert().True(hasWhaleBackstopStream, "expected a token_id=-1 (backstop) emission row for the whale")

	reserveEmissions, err := models.Blend.ReserveEmissions.GetByPools(ctx, []string{stack.PoolID})
	s.Require().NoError(err)
	tokenIDs := map[int32]bool{}
	for _, re := range reserveEmissions {
		tokenIDs[re.ReserveTokenID] = true
	}
	s.Assert().True(tokenIDs[1], "expected reserve emission config for token_id=1 (USDC bToken)")
	s.Assert().True(tokenIDs[2], "expected reserve emission config for token_id=2 (XLM dToken)")

	// Lifetime claimed totals: the accumulator rows that back the resolver's
	// claimedBlnd (per pool) and backstopClaimed (per backstop). The supplier
	// claimed pool-reserve emissions and the whale claimed backstop emissions in
	// phase 2, so both must have folded a positive total.
	supplierClaimed, err := models.Blend.PoolClaimed.GetByAccount(ctx, stack.Supplier.Address())
	s.Require().NoError(err)
	s.Require().Len(supplierClaimed, 1, "supplier has one pool-source claimed row")
	s.Assert().Equal(stack.PoolID, string(supplierClaimed[0].PoolContractID))
	s.Assert().Greater(parseBigIntStr(s.T(), supplierClaimed[0].ClaimedBlnd).Sign(), 0,
		"supplier's pool claim folded into blend_pool_claimed")

	whaleClaimed, err := models.Blend.BackstopClaimed.GetByAccount(ctx, stack.Whale.Address())
	s.Require().NoError(err)
	s.Require().Len(whaleClaimed, 1, "whale has one backstop claimed row")
	s.Assert().Equal(stack.BackstopID, string(whaleClaimed[0].BackstopContractID))
	s.Assert().Greater(parseBigIntStr(s.T(), whaleClaimed[0].ClaimedLp).Sign(), 0,
		"whale's backstop claim folded into blend_backstop_claimed")
}

// assertPostLiquidationPositions asserts the borrower's collateral shrank and
// the filler picked up a USDC collateral position, at the DB level.
func (s *BlendLiveIngestionTestSuite) assertPostLiquidationPositions(ctx context.Context, models *data.Models, stack *infrastructure.BlendStack) {
	borrowerPositions, err := models.Blend.Positions.GetByAccount(ctx, stack.Borrower.Address())
	s.Require().NoError(err)
	borrowerUSDC := findPositionByIndex(borrowerPositions, 0)
	s.Require().NotNil(borrowerUSDC)
	s.Assert().Less(parseBigIntStr(s.T(), borrowerUSDC.CollateralBTokens).Cmp(big.NewInt(infrastructure.BlendBorrowerSupplyCollateralUSDC)), 0,
		"the liquidation auction should have removed some of the borrower's USDC collateral lot")

	fillerPositions, err := models.Blend.Positions.GetByAccount(ctx, stack.Filler.Address())
	s.Require().NoError(err)
	fillerUSDC := findPositionByIndex(fillerPositions, 0)
	s.Require().NotNil(fillerUSDC)
	s.Assert().Greater(parseBigIntStr(s.T(), fillerUSDC.CollateralBTokens).Sign(), 0)
}

// assertReopenerPositions asserts the reopener's XLM position across the live full close and
// reopen. closed is the row read between the two transactions.
func (s *BlendLiveIngestionTestSuite) assertReopenerPositions(ctx context.Context, pool *pgxpool.Pool, models *data.Models, stack *infrastructure.BlendStack, closed *blenddata.Position) {
	reopener := stack.Reopener.Address()

	// A side with no tokens left has no cost basis.
	s.Require().NotNil(closed)
	s.Assert().Zerof(parseBlendDecimalToBigInt(s.T(), closed.NetSupplied).Sign(),
		"net_supplied should be 0 once the whole supply is withdrawn, got %s", closed.NetSupplied)
	s.Assert().Zerof(parseBlendDecimalToBigInt(s.T(), closed.NetBorrowed).Sign(),
		"net_borrowed should be 0 once the whole debt is repaid, got %s", closed.NetBorrowed)

	// After the reopen, the cost basis holds only what was supplied and borrowed after the close.
	positions, err := models.Blend.Positions.GetByAccount(ctx, reopener)
	s.Require().NoError(err)
	xlm := findPositionByIndex(positions, 1)
	s.Require().NotNil(xlm)
	s.Assert().Zerof(parseBlendDecimalToBigInt(s.T(), xlm.NetSupplied).Cmp(big.NewInt(infrastructure.BlendReopenerLiveResupplyXLM)),
		"net_supplied should equal the supply made after the full close, got %s", xlm.NetSupplied)
	s.Assert().Zerof(parseBlendDecimalToBigInt(s.T(), xlm.NetBorrowed).Cmp(big.NewInt(infrastructure.BlendReopenerLiveReborrowXLM)),
		"net_borrowed should equal the borrow made after the full close, got %s", xlm.NetBorrowed)

	// Interest the close realized: what it paid out and repaid beyond phase 1's reopen amounts.
	withdrawn, _ := latestBlendChange(ctx, s.T(), pool, reopener, "BLEND_SUPPLY", "DEBIT")
	realizedEarned := new(big.Int).Sub(withdrawn, big.NewInt(infrastructure.BlendReopenerResupplyXLM))
	s.Require().Greaterf(realizedEarned.Sign(), 0, "the full withdrawal should include accrued supply interest, got %s", withdrawn)
	repaid, _ := latestBlendChange(ctx, s.T(), pool, reopener, "BLEND_DEBT", "REPAY")
	realizedPaid := new(big.Int).Sub(repaid, big.NewInt(infrastructure.BlendReopenerReborrowXLM))
	s.Require().Greaterf(realizedPaid.Sign(), 0, "the full repayment should include accrued debt interest, got %s", repaid)

	// GraphQL interest covers the reopened position only: small amounts accruing since the reopen
	// at low utilization, far below what the close realized. A cost basis carried across the
	// close would report at least the realized amount.
	gqlPositions, err := s.testEnv.WBClient.GetAccountBlendPositions(ctx, reopener)
	s.Require().NoError(err)
	s.Require().NotNil(gqlPositions)
	s.Require().Len(gqlPositions.Pools, 1)
	xlmPos := findReservePositionByAsset(gqlPositions.Pools[0].Reserves, stack.XLMTokenID)
	s.Require().NotNil(xlmPos)
	s.Assert().Greater(parseBigIntStr(s.T(), xlmPos.SuppliedTokens).Sign(), 0)
	s.Assert().Greater(parseBigIntStr(s.T(), xlmPos.BorrowedTokens).Sign(), 0)

	earned := parseBigIntStr(s.T(), xlmPos.InterestEarned)
	// Minting bTokens and valuing them each round down, so a fresh supply can read up to 2
	// stroops below its deposit.
	s.Assert().GreaterOrEqualf(earned.Cmp(big.NewInt(-2)), 0, "interestEarned %s", earned)
	s.Assert().Lessf(new(big.Int).Mul(earned, big.NewInt(2)).Cmp(realizedEarned), 0,
		"interestEarned %s should be under half the interest the close realized (%s)", earned, realizedEarned)

	paid := parseBigIntStr(s.T(), xlmPos.InterestPaid)
	s.Assert().GreaterOrEqualf(paid.Sign(), 0, "interestPaid %s", paid)
	s.Assert().Lessf(new(big.Int).Mul(paid, big.NewInt(2)).Cmp(realizedPaid), 0,
		"interestPaid %s should be under half the interest the close realized (%s)", paid, realizedPaid)
}

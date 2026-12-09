package data

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stellar/go-stellar-sdk/keypair"
	"github.com/stellar/go-stellar-sdk/toid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stellar/wallet-backend/internal/db"
	"github.com/stellar/wallet-backend/internal/db/dbtest"
	"github.com/stellar/wallet-backend/internal/indexer/types"
	"github.com/stellar/wallet-backend/internal/metrics"
)

// generateTestOperations creates n test operations for benchmarking.
// It returns a map of operation IDs to addresses.
func generateTestOperations(n int, startID int64) ([]*types.Operation, map[int64]map[string]struct{}) {
	ops := make([]*types.Operation, n)
	addressesByOpID := make(map[int64]map[string]struct{})
	now := time.Now()

	for i := 0; i < n; i++ {
		opID := startID + int64(i)
		address := keypair.MustRandom().Address()

		ops[i] = &types.Operation{
			ID:              opID,
			OperationType:   types.OperationTypePayment,
			OperationXDR:    types.XDRBytea([]byte(fmt.Sprintf("operation_xdr_%d", i))),
			LedgerNumber:    uint32(i + 1),
			LedgerCreatedAt: now,
		}
		addressesByOpID[opID] = map[string]struct{}{address: {}}
	}

	return ops, addressesByOpID
}

func Test_OperationModel_BatchCopy(t *testing.T) {
	dbt := dbtest.Open(t)
	defer dbt.Close()
	ctx := context.Background()
	dbConnectionPool, err := db.OpenDBConnectionPool(ctx, dbt.DSN)
	require.NoError(t, err)
	defer dbConnectionPool.Close()
	now := time.Now()

	kp1 := keypair.MustRandom()
	kp2 := keypair.MustRandom()

	// Create referenced transactions first with specific ToIDs
	// Operations IDs must be in TOID range for each transaction: (to_id, to_id + 4096)
	tx1 := types.Transaction{
		Hash:            "d176b7b0133690fbfb2de8fa9ca2273cb4f2e29447e0cf0e14a5f82d0daa4877",
		ToID:            4096,
		FeeCharged:      100,
		ResultCode:      "TransactionResultCodeTxSuccess",
		LedgerNumber:    1,
		LedgerCreatedAt: now,
		IsFeeBump:       false,
	}
	tx2 := types.Transaction{
		Hash:            "e176b7b0133690fbfb2de8fa9ca2273cb4f2e29447e0cf0e14a5f82d0daa4877",
		ToID:            8192,
		FeeCharged:      200,
		ResultCode:      "TransactionResultCodeTxSuccess",
		LedgerNumber:    2,
		LedgerCreatedAt: now,
		IsFeeBump:       true,
	}

	// Insert transactions using direct SQL
	_, err = dbConnectionPool.Exec(ctx, `
		INSERT INTO transactions (hash, to_id, fee_charged, result_code, ledger_number, ledger_created_at, is_fee_bump)
		VALUES ($1, $2, $3, $4, $5, $6, $7), ($8, $9, $10, $11, $12, $13, $14)
	`, tx1.Hash, tx1.ToID, tx1.FeeCharged, tx1.ResultCode, tx1.LedgerNumber, tx1.LedgerCreatedAt, tx1.IsFeeBump,
		tx2.Hash, tx2.ToID, tx2.FeeCharged, tx2.ResultCode, tx2.LedgerNumber, tx2.LedgerCreatedAt, tx2.IsFeeBump)
	require.NoError(t, err)

	// Operations IDs must be in TOID range: (to_id, to_id + 4096)
	op1 := types.Operation{
		ID:              4097, // in range (4096, 8192)
		OperationType:   types.OperationTypePayment,
		OperationXDR:    types.XDRBytea([]byte("operation1")),
		LedgerCreatedAt: now,
	}
	op2 := types.Operation{
		ID:              8193, // in range (8192, 12288)
		OperationType:   types.OperationTypeCreateAccount,
		OperationXDR:    types.XDRBytea([]byte("operation2")),
		LedgerCreatedAt: now,
	}

	testCases := []struct {
		name                   string
		operations             []*types.Operation
		stellarAddressesByOpID map[int64]map[string]struct{}
		wantCount              int
		wantErrContains        string
	}{
		{
			name:                   "🟢successful_insert_multiple",
			operations:             []*types.Operation{&op1, &op2},
			stellarAddressesByOpID: map[int64]map[string]struct{}{op1.ID: {kp1.Address(): {}}, op2.ID: {kp2.Address(): {}}},
			wantCount:              2,
		},
		{
			name:                   "🟢empty_input",
			operations:             []*types.Operation{},
			stellarAddressesByOpID: map[int64]map[string]struct{}{},
			wantCount:              0,
		},
		{
			name:                   "🟢no_participants",
			operations:             []*types.Operation{&op1},
			stellarAddressesByOpID: map[int64]map[string]struct{}{},
			wantCount:              1,
		},
		{
			name:                   "🔴participant_for_unknown_operation_id",
			operations:             []*types.Operation{&op1},
			stellarAddressesByOpID: map[int64]map[string]struct{}{999999: {kp1.Address(): {}}},
			wantErrContains:        "no row supplies ledger_created_at for operation_id 999999",
		},
	}

	// Create pgx connection for BatchCopy (requires pgx.Tx, not sqlx.Tx)
	conn, err := pgx.Connect(ctx, dbt.DSN)
	require.NoError(t, err)
	defer conn.Close(ctx)

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Clear the database before each test
			_, err = dbConnectionPool.Exec(ctx, "TRUNCATE operations, operations_accounts CASCADE")
			require.NoError(t, err)

			reg := prometheus.NewRegistry()
			dbMetrics := metrics.NewMetrics(reg).DB

			m := &OperationModel{
				DB:      dbConnectionPool,
				Metrics: dbMetrics,
			}

			// BatchCopy requires a pgx transaction
			pgxTx, err := conn.Begin(ctx)
			require.NoError(t, err)

			gotCount, err := m.BatchCopy(ctx, pgxTx, tc.operations)
			if err == nil {
				err = m.BatchCopyAccounts(ctx, pgxTx, tc.operations, tc.stellarAddressesByOpID)
			}

			if tc.wantErrContains != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.wantErrContains)
				pgxTx.Rollback(ctx)
				return
			}

			require.NoError(t, err)
			require.NoError(t, pgxTx.Commit(ctx))
			assert.Equal(t, tc.wantCount, gotCount)

			// Verify from DB
			dbInsertedIDs, err := db.QueryMany[int64](ctx, dbConnectionPool, "SELECT id FROM operations ORDER BY id")
			require.NoError(t, err)
			assert.Len(t, dbInsertedIDs, tc.wantCount)

			// Verify account links if expected
			if len(tc.stellarAddressesByOpID) > 0 && tc.wantCount > 0 {
				type operationAccountLink struct {
					OperationID int64              `db:"operation_id"`
					AccountID   types.AddressBytea `db:"account_id"`
				}
				accountLinks, err := db.QueryMany[operationAccountLink](ctx, dbConnectionPool, "SELECT operation_id, account_id FROM operations_accounts ORDER BY operation_id, account_id")
				require.NoError(t, err)

				// Create a map of operation_id -> set of account_ids
				accountLinksMap := make(map[int64][]string)
				for _, link := range accountLinks {
					accountLinksMap[link.OperationID] = append(accountLinksMap[link.OperationID], string(link.AccountID))
				}

				// Verify each expected operation has its account links
				for opID, expectedAddresses := range tc.stellarAddressesByOpID {
					actualAddresses := accountLinksMap[opID]
					expectedSlice := make([]string, 0, len(expectedAddresses))
					for addr := range expectedAddresses {
						expectedSlice = append(expectedSlice, addr)
					}
					assert.ElementsMatch(t, expectedSlice, actualAddresses, "account links for op %d don't match", opID)
				}
			}
		})
	}
}

func TestOperationModel_BatchGetByToIDs(t *testing.T) {
	dbt := dbtest.Open(t)
	defer dbt.Close()
	ctx := context.Background()
	dbConnectionPool, err := db.OpenDBConnectionPool(ctx, dbt.DSN)
	require.NoError(t, err)
	defer dbConnectionPool.Close()

	now := time.Now()

	// Create test transactions first with specific ToIDs
	// ToID encoding: operations for a tx with to_id are in range (to_id, to_id + 4096)
	// Using to_id values: 4096, 8192, 12288 (multiples of 4096 for clarity)
	testHash1 := types.HashBytea("0000000000000000000000000000000000000000000000000000000000000001")
	testHash2 := types.HashBytea("0000000000000000000000000000000000000000000000000000000000000002")
	testHash3 := types.HashBytea("0000000000000000000000000000000000000000000000000000000000000003")
	_, err = dbConnectionPool.Exec(ctx, `
		INSERT INTO transactions (hash, to_id, fee_charged, result_code, ledger_number, ledger_created_at, is_fee_bump)
		VALUES
			($2, 4096, 100, 'TransactionResultCodeTxSuccess', 1, $1, false),
			($3, 8192, 200, 'TransactionResultCodeTxSuccess', 2, $1, true),
			($4, 12288, 300, 'TransactionResultCodeTxSuccess', 3, $1, false)
	`, now, testHash1, testHash2, testHash3)
	require.NoError(t, err)

	// Create test operations - IDs must be in TOID range for each transaction
	// For tx1 (to_id=4096): ops 4097, 4098, 4099
	// For tx2 (to_id=8192): ops 8193, 8194
	// For tx3 (to_id=12288): op 12289
	xdr1 := types.XDRBytea([]byte("xdr1"))
	xdr2 := types.XDRBytea([]byte("xdr2"))
	xdr3 := types.XDRBytea([]byte("xdr3"))
	xdr4 := types.XDRBytea([]byte("xdr4"))
	xdr5 := types.XDRBytea([]byte("xdr5"))
	xdr6 := types.XDRBytea([]byte("xdr6"))
	_, err = dbConnectionPool.Exec(ctx, `
		INSERT INTO operations (id, operation_type, operation_xdr, result_code, successful, ledger_number, ledger_created_at)
		VALUES
			(4097, 'PAYMENT', $2, 'op_success', true, 1, $1),
			(8193, 'CREATE_ACCOUNT', $3, 'op_success', true, 2, $1),
			(4098, 'PAYMENT', $4, 'op_success', true, 3, $1),
			(4099, 'MANAGE_SELL_OFFER', $5, 'op_success', true, 4, $1),
			(8194, 'PAYMENT', $6, 'op_success', true, 5, $1),
			(12289, 'CHANGE_TRUST', $7, 'op_success', true, 6, $1)
	`, now, xdr1, xdr2, xdr3, xdr4, xdr5, xdr6)
	require.NoError(t, err)

	testCases := []struct {
		name               string
		toIDs              []int64
		limit              *int32
		sortOrder          SortOrder
		expectedCount      int
		expectedToIDCounts map[int64]int // Maps tx_to_id to expected op count
		expectMetricCalls  int
	}{
		{
			name:               "🟢 basic functionality with multiple ToIDs",
			toIDs:              []int64{4096, 8192},
			limit:              nil,
			sortOrder:          ASC,
			expectedCount:      5, // 3 ops for tx1 + 2 ops for tx2
			expectedToIDCounts: map[int64]int{4096: 3, 8192: 2},
			expectMetricCalls:  1,
		},
		{
			name:               "🟢 with limit parameter",
			toIDs:              []int64{4096, 8192},
			limit:              int32Ptr(2),
			sortOrder:          ASC,
			expectedCount:      4, // 2 ops per ToID (limited by ROW_NUMBER)
			expectedToIDCounts: map[int64]int{4096: 2, 8192: 2},
			expectMetricCalls:  1,
		},
		{
			name:               "🟢 DESC sort order",
			toIDs:              []int64{4096},
			limit:              nil,
			sortOrder:          DESC,
			expectedCount:      3,
			expectedToIDCounts: map[int64]int{4096: 3},
			expectMetricCalls:  1,
		},
		{
			name:               "🟢 single transaction",
			toIDs:              []int64{12288},
			limit:              nil,
			sortOrder:          ASC,
			expectedCount:      1,
			expectedToIDCounts: map[int64]int{12288: 1},
			expectMetricCalls:  1,
		},
		{
			name:               "🟡 empty ToIDs array",
			toIDs:              []int64{},
			limit:              nil,
			sortOrder:          ASC,
			expectedCount:      0,
			expectedToIDCounts: map[int64]int{},
			expectMetricCalls:  1,
		},
		{
			name:               "🟡 non-existent ToID",
			toIDs:              []int64{99999},
			limit:              nil,
			sortOrder:          ASC,
			expectedCount:      0,
			expectedToIDCounts: map[int64]int{},
			expectMetricCalls:  1,
		},
		{
			name:               "🟡 mixed existing and non-existent ToIDs",
			toIDs:              []int64{4096, 99999, 8192},
			limit:              nil,
			sortOrder:          ASC,
			expectedCount:      5,
			expectedToIDCounts: map[int64]int{4096: 3, 8192: 2},
			expectMetricCalls:  1,
		},
		{
			name:               "🟢 limit smaller than operations per transaction",
			toIDs:              []int64{4096},
			limit:              int32Ptr(1),
			sortOrder:          ASC,
			expectedCount:      1, // Only first operation due to ROW_NUMBER ranking
			expectedToIDCounts: map[int64]int{4096: 1},
			expectMetricCalls:  1,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			reg := prometheus.NewRegistry()
			dbMetrics := metrics.NewMetrics(reg).DB

			m := &OperationModel{
				DB:      dbConnectionPool,
				Metrics: dbMetrics,
			}

			ledgerCreatedAts := make([]time.Time, len(tc.toIDs))
			for i := range ledgerCreatedAts {
				ledgerCreatedAts[i] = now
			}
			operations, err := m.BatchGetByToIDs(ctx, tc.toIDs, ledgerCreatedAts, "", tc.limit, tc.sortOrder)
			require.NoError(t, err)
			assert.Len(t, operations, tc.expectedCount)

			// Verify operations are for correct ToIDs by deriving tx_to_id from operation ID
			toIDsFound := make(map[int64]int)
			for _, op := range operations {
				txToID := op.Operation.ID &^ 0xFFF // Derive tx_to_id using TOID bit masking
				toIDsFound[txToID]++
			}
			assert.Equal(t, tc.expectedToIDCounts, toIDsFound)

			// Verify within-transaction ordering
			if len(operations) > 0 {
				operationsByToID := make(map[int64][]*types.OperationWithCursor)
				for _, op := range operations {
					txToID := op.Operation.ID &^ 0xFFF
					operationsByToID[txToID] = append(operationsByToID[txToID], op)
				}

				// Verify ordering within each transaction
				for toID, txOperations := range operationsByToID {
					if len(txOperations) > 1 {
						for i := 1; i < len(txOperations); i++ {
							prevID := txOperations[i-1].Operation.ID
							currID := txOperations[i].Operation.ID
							// After final transformation, operations should be in ascending ID order within each tx
							assert.True(t, prevID <= currID,
								"operations within tx (to_id=%d) should be ordered by ID: prev=%d, curr=%d",
								toID, prevID, currID)
						}
					}
				}
			}

			// Verify limit behavior when specified
			if tc.limit != nil && len(tc.expectedToIDCounts) > 0 {
				for toID, count := range tc.expectedToIDCounts {
					assert.True(t, count <= int(*tc.limit), "number of operations for to_id=%d should not exceed limit %d", toID, *tc.limit)
				}
			}
		})
	}

	t.Run("wrong ledger_created_at for a key returns no operations for that key (time pin enforced)", func(t *testing.T) {
		reg := prometheus.NewRegistry()
		dbMetrics := metrics.NewMetrics(reg).DB
		m := &OperationModel{DB: dbConnectionPool, Metrics: dbMetrics}

		wrongTime := now.Add(-24 * time.Hour)
		operations, err := m.BatchGetByToIDs(ctx, []int64{4096}, []time.Time{wrongTime}, "", nil, ASC)
		require.NoError(t, err)
		assert.Empty(t, operations)
	})

	t.Run("mismatched array lengths error", func(t *testing.T) {
		reg := prometheus.NewRegistry()
		dbMetrics := metrics.NewMetrics(reg).DB
		m := &OperationModel{DB: dbConnectionPool, Metrics: dbMetrics}

		_, err := m.BatchGetByToIDs(ctx, []int64{4096, 8192}, []time.Time{now}, "", nil, ASC)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "parallel arrays of equal length")
	})

	// Regression: the cursor's ledger_created_at must not be read off the LATERAL's own
	// projection (which only carries the caller-requested columns) — a narrow column set that
	// excludes ledgerCreatedAt must not break the query with "column does not exist".
	t.Run("narrow column selection excluding ledger_created_at still resolves the cursor", func(t *testing.T) {
		reg := prometheus.NewRegistry()
		dbMetrics := metrics.NewMetrics(reg).DB
		m := &OperationModel{DB: dbConnectionPool, Metrics: dbMetrics}

		operations, err := m.BatchGetByToIDs(ctx, []int64{4096}, []time.Time{now}, "operation_type", nil, ASC)
		require.NoError(t, err)
		require.Len(t, operations, 3)
		for _, op := range operations {
			assert.NotZero(t, op.CompositeCursor.LedgerCreatedAt)
			assert.NotZero(t, op.CompositeCursor.ID)
		}
	})
}

func int32Ptr(v int32) *int32 {
	return &v
}

func TestOperationModel_BatchGetByToID(t *testing.T) {
	dbt := dbtest.Open(t)
	defer dbt.Close()
	ctx := context.Background()
	dbConnectionPool, err := db.OpenDBConnectionPool(ctx, dbt.DSN)
	require.NoError(t, err)
	defer dbConnectionPool.Close()

	reg := prometheus.NewRegistry()
	dbMetrics := metrics.NewMetrics(reg).DB

	m := &OperationModel{
		DB:      dbConnectionPool,
		Metrics: dbMetrics,
	}

	now := time.Now()

	// Create test transactions first with specific ToIDs (hash is BYTEA)
	testHash1 := types.HashBytea("0000000000000000000000000000000000000000000000000000000000000001")
	testHash2 := types.HashBytea("0000000000000000000000000000000000000000000000000000000000000002")
	_, err = dbConnectionPool.Exec(ctx, `
		INSERT INTO transactions (hash, to_id, fee_charged, result_code, ledger_number, ledger_created_at, is_fee_bump)
		VALUES
			($2, 4096, 100, 'TransactionResultCodeTxSuccess', 1, $1, false),
			($3, 8192, 200, 'TransactionResultCodeTxSuccess', 2, $1, true)
	`, now, testHash1, testHash2)
	require.NoError(t, err)

	// Create test operations - IDs must be in TOID range for each transaction
	// For tx1 (to_id=4096): ops 4097, 4098
	// For tx2 (to_id=8192): op 8193
	xdr1 := types.XDRBytea([]byte("xdr1"))
	xdr2 := types.XDRBytea([]byte("xdr2"))
	xdr3 := types.XDRBytea([]byte("xdr3"))
	_, err = dbConnectionPool.Exec(ctx, `
		INSERT INTO operations (id, operation_type, operation_xdr, result_code, successful, ledger_number, ledger_created_at)
		VALUES
			(4097, 'PAYMENT', $2, 'op_success', true, 1, $1),
			(8193, 'CREATE_ACCOUNT', $3, 'op_success', true, 2, $1),
			(4098, 'PAYMENT', $4, 'op_success', true, 3, $1)
	`, now, xdr1, xdr2, xdr3)
	require.NoError(t, err)

	// Test BatchGetByToID
	operations, err := m.BatchGetByToID(ctx, 4096, now, "", nil, nil, ASC)
	require.NoError(t, err)
	assert.Len(t, operations, 2)
	assert.Equal(t, xdr1.String(), operations[0].OperationXDR.String())
	assert.Equal(t, xdr3.String(), operations[1].OperationXDR.String())

	t.Run("wrong ledger_created_at returns no operations (time pin enforced)", func(t *testing.T) {
		wrongTime := now.Add(-24 * time.Hour)
		operations, err := m.BatchGetByToID(ctx, 4096, wrongTime, "", nil, nil, ASC)
		require.NoError(t, err)
		assert.Empty(t, operations)
	})
}

func TestOperationModel_BatchGetByAccountAddresses(t *testing.T) {
	dbt := dbtest.Open(t)
	defer dbt.Close()
	ctx := context.Background()
	dbConnectionPool, err := db.OpenDBConnectionPool(ctx, dbt.DSN)
	require.NoError(t, err)
	defer dbConnectionPool.Close()

	reg := prometheus.NewRegistry()
	dbMetrics := metrics.NewMetrics(reg).DB

	m := &OperationModel{
		DB:      dbConnectionPool,
		Metrics: dbMetrics,
	}

	now := time.Now()

	address1 := keypair.MustRandom().Address()
	address2 := keypair.MustRandom().Address()

	// Create test transactions first (hash is BYTEA)
	testHash1 := types.HashBytea("0000000000000000000000000000000000000000000000000000000000000001")
	testHash2 := types.HashBytea("0000000000000000000000000000000000000000000000000000000000000002")
	testHash3 := types.HashBytea("0000000000000000000000000000000000000000000000000000000000000003")
	_, err = dbConnectionPool.Exec(ctx, `
		INSERT INTO transactions (hash, to_id, fee_charged, result_code, ledger_number, ledger_created_at, is_fee_bump)
		VALUES
			($2, 4096, 100, 'TransactionResultCodeTxSuccess', 1, $1, false),
			($3, 8192, 200, 'TransactionResultCodeTxSuccess', 2, $1, true),
			($4, 12288, 300, 'TransactionResultCodeTxSuccess', 3, $1, false)
	`, now, testHash1, testHash2, testHash3)
	require.NoError(t, err)

	// Create test operations (IDs must be in TOID range for each transaction)
	xdr1 := types.XDRBytea([]byte("xdr1"))
	xdr2 := types.XDRBytea([]byte("xdr2"))
	xdr3 := types.XDRBytea([]byte("xdr3"))
	_, err = dbConnectionPool.Exec(ctx, `
		INSERT INTO operations (id, operation_type, operation_xdr, result_code, successful, ledger_number, ledger_created_at)
		VALUES
			(4097, 'PAYMENT', $2, 'op_success', true, 1, $1),
			(8193, 'CREATE_ACCOUNT', $3, 'op_success', true, 2, $1),
			(12289, 'PAYMENT', $4, 'op_success', true, 3, $1)
	`, now, xdr1, xdr2, xdr3)
	require.NoError(t, err)

	// Create test operations_accounts links
	_, err = dbConnectionPool.Exec(ctx, `
		INSERT INTO operations_accounts (ledger_created_at, operation_id, account_id)
		VALUES
			($3, 4097, $1),
			($3, 8193, $1),
			($3, 12289, $2)
	`, types.AddressBytea(address1), types.AddressBytea(address2), now)
	require.NoError(t, err)

	// Test BatchGetByAccount
	operations, err := m.BatchGetByAccountAddress(ctx, address1, "", nil, nil, ASC, nil)
	require.NoError(t, err)
	assert.Len(t, operations, 2)
	assert.Equal(t, int64(4097), operations[0].Operation.ID)
	assert.Equal(t, int64(8193), operations[1].Operation.ID)
}

func TestOperationModel_GetByID(t *testing.T) {
	dbt := dbtest.Open(t)
	defer dbt.Close()
	ctx := context.Background()
	dbConnectionPool, err := db.OpenDBConnectionPool(ctx, dbt.DSN)
	require.NoError(t, err)
	defer dbConnectionPool.Close()

	now := time.Now()

	// Create test transactions first (hash is BYTEA)
	testHash1 := types.HashBytea("0000000000000000000000000000000000000000000000000000000000000001")
	testHash2 := types.HashBytea("0000000000000000000000000000000000000000000000000000000000000002")
	_, err = dbConnectionPool.Exec(ctx, `
		INSERT INTO transactions (hash, to_id, fee_charged, result_code, ledger_number, ledger_created_at, is_fee_bump)
		VALUES
			($2, 4096, 100, 'TransactionResultCodeTxSuccess', 1, $1, false),
			($3, 8192, 200, 'TransactionResultCodeTxSuccess', 2, $1, true)
	`, now, testHash1, testHash2)
	require.NoError(t, err)

	// Create test operations (IDs must be in TOID range for each transaction)
	opXdr1 := types.XDRBytea([]byte("xdr1"))
	opXdr2 := types.XDRBytea([]byte("xdr2"))
	_, err = dbConnectionPool.Exec(ctx, `
		INSERT INTO operations (id, operation_type, operation_xdr, result_code, successful, ledger_number, ledger_created_at)
		VALUES
			(4097, 'PAYMENT', $2, 'op_success', true, 1, $1),
			(8193, 'CREATE_ACCOUNT', $3, 'op_success', true, 2, $1)
	`, now, opXdr1, opXdr2)
	require.NoError(t, err)

	reg := prometheus.NewRegistry()
	dbMetrics := metrics.NewMetrics(reg).DB

	m := &OperationModel{
		DB:      dbConnectionPool,
		Metrics: dbMetrics,
	}

	operation, err := m.GetByID(ctx, 4097, "")
	require.NoError(t, err)
	assert.Equal(t, int64(4097), operation.ID)
	assert.Equal(t, opXdr1.String(), operation.OperationXDR.String())
	assert.Equal(t, uint32(1), operation.LedgerNumber)
	assert.WithinDuration(t, now, operation.LedgerCreatedAt, time.Second)
}

// TestOperationModel_IngestCursorBound pins the cursor bound on both operation read
// shapes a client can reach directly: the by-id lookup, where a caller can supply the
// id of an operation whose ledger is not yet part of the served chain, and the account
// list, where the bound sits inside the MATERIALIZED CTE over operations_accounts.
func TestOperationModel_IngestCursorBound(t *testing.T) {
	dbt := dbtest.Open(t)
	defer dbt.Close()
	ctx := context.Background()
	dbConnectionPool, err := db.OpenDBConnectionPool(ctx, dbt.DSN)
	require.NoError(t, err)
	defer dbConnectionPool.Close()

	now := time.Now()
	address := keypair.MustRandom().Address()

	cursorLedger, aheadLedger := int32(10), int32(11)
	txAtCursor := toid.New(cursorLedger, 1, 0).ToInt64()
	txAboveCursor := toid.New(aheadLedger, 1, 0).ToInt64()
	atCursor := toid.New(cursorLedger, 1, 1).ToInt64()
	aboveCursor := toid.New(aheadLedger, 1, 1).ToInt64()
	hashAtCursor := types.HashBytea("00000000000000000000000000000000000000000000000000000000000000aa")
	hashAboveCursor := types.HashBytea("00000000000000000000000000000000000000000000000000000000000000bb")

	_, err = dbConnectionPool.Exec(ctx, `
		INSERT INTO transactions (hash, to_id, fee_charged, result_code, ledger_number, ledger_created_at, is_fee_bump)
		VALUES ($3, $1, 100, 'TransactionResultCodeTxSuccess', $5, $6, false),
		       ($4, $2, 100, 'TransactionResultCodeTxSuccess', $7, $6, false)
	`, txAtCursor, txAboveCursor, hashAtCursor, hashAboveCursor, cursorLedger, now, aheadLedger)
	require.NoError(t, err)

	_, err = dbConnectionPool.Exec(ctx, `
		INSERT INTO operations (id, operation_type, operation_xdr, result_code, successful, ledger_number, ledger_created_at)
		VALUES ($1, 'PAYMENT', $3, 'op_success', true, $4, $6),
		       ($2, 'PAYMENT', $3, 'op_success', true, $5, $6)
	`, atCursor, aboveCursor, types.XDRBytea([]byte("xdr")), cursorLedger, aheadLedger, now)
	require.NoError(t, err)

	_, err = dbConnectionPool.Exec(ctx, `
		INSERT INTO operations_accounts (ledger_created_at, operation_id, account_id)
		VALUES ($3, $1, $4), ($3, $2, $4)
	`, atCursor, aboveCursor, now, types.AddressBytea(address))
	require.NoError(t, err)

	m := &OperationModel{DB: dbConnectionPool, Metrics: metrics.NewMetrics(prometheus.NewRegistry()).DB}

	_, err = dbConnectionPool.Exec(ctx,
		`INSERT INTO ingest_store (key, value) VALUES ($1, $2)
		 ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`,
		LatestLedgerCursorName, fmt.Sprintf("%d", cursorLedger))
	require.NoError(t, err)

	t.Run("by-id resolves an operation at or below the cursor", func(t *testing.T) {
		operation, qErr := m.GetByID(ctx, atCursor, "")
		require.NoError(t, qErr)
		assert.Equal(t, atCursor, operation.ID)
	})

	t.Run("by-id does not resolve an operation past the cursor", func(t *testing.T) {
		operation, qErr := m.GetByID(ctx, aboveCursor, "")
		require.NoError(t, qErr)
		assert.Nil(t, operation)
	})

	t.Run("the account list hides a ledger past the cursor", func(t *testing.T) {
		operations, qErr := m.BatchGetByAccountAddress(ctx, address, "", nil, nil, ASC, nil)
		require.NoError(t, qErr)
		require.Len(t, operations, 1)
		assert.Equal(t, atCursor, operations[0].Operation.ID)
	})
}

func TestOperationModel_BatchGetByStateChangeIDs(t *testing.T) {
	dbt := dbtest.Open(t)
	defer dbt.Close()
	ctx := context.Background()
	dbConnectionPool, err := db.OpenDBConnectionPool(ctx, dbt.DSN)
	require.NoError(t, err)
	defer dbConnectionPool.Close()

	reg := prometheus.NewRegistry()
	dbMetrics := metrics.NewMetrics(reg).DB

	m := &OperationModel{
		DB:      dbConnectionPool,
		Metrics: dbMetrics,
	}

	now := time.Now()

	address := keypair.MustRandom().Address()

	// Create test transactions first (hash is BYTEA)
	testHash1 := types.HashBytea("0000000000000000000000000000000000000000000000000000000000000001")
	testHash2 := types.HashBytea("0000000000000000000000000000000000000000000000000000000000000002")
	testHash3 := types.HashBytea("0000000000000000000000000000000000000000000000000000000000000003")
	_, err = dbConnectionPool.Exec(ctx, `
		INSERT INTO transactions (hash, to_id, fee_charged, result_code, ledger_number, ledger_created_at, is_fee_bump)
		VALUES
			($2, 4096, 100, 'TransactionResultCodeTxSuccess', 1, $1, false),
			($3, 8192, 200, 'TransactionResultCodeTxSuccess', 2, $1, true),
			($4, 12288, 300, 'TransactionResultCodeTxSuccess', 3, $1, false)
	`, now, testHash1, testHash2, testHash3)
	require.NoError(t, err)

	// Create test operations (IDs must be in TOID range for each transaction)
	xdr1 := types.XDRBytea([]byte("xdr1"))
	xdr2 := types.XDRBytea([]byte("xdr2"))
	xdr3 := types.XDRBytea([]byte("xdr3"))
	_, err = dbConnectionPool.Exec(ctx, `
		INSERT INTO operations (id, operation_type, operation_xdr, result_code, successful, ledger_number, ledger_created_at)
		VALUES
			(4097, 'PAYMENT', $2, 'op_success', true, 1, $1),
			(8193, 'CREATE_ACCOUNT', $3, 'op_success', true, 2, $1),
			(12289, 'PAYMENT', $4, 'op_success', true, 3, $1)
	`, now, xdr1, xdr2, xdr3)
	require.NoError(t, err)

	// Create test state changes
	_, err = dbConnectionPool.Exec(ctx, `
		INSERT INTO state_changes (to_id, state_change_id, state_change_category, state_change_reason, ledger_created_at, ledger_number, account_id, operation_id)
		VALUES
			(4096, 1, 'BALANCE', 'CREDIT', $1, 1, $2, 4097),
			(8192, 1, 'BALANCE', 'CREDIT', $1, 2, $2, 8193),
			(12288, 1, 'BALANCE', 'CREDIT', $1, 3, $2, 4097)
	`, now, address)
	require.NoError(t, err)

	// Test BatchGetByStateChangeID
	ledgerCreatedAts := []time.Time{now, now, now}
	operations, err := m.BatchGetByStateChangeIDs(ctx, []int64{4096, 8192, 12288}, []int64{4097, 8193, 4097}, []int64{1, 1, 1}, ledgerCreatedAts, "")
	require.NoError(t, err)
	assert.Len(t, operations, 3)

	// Verify operations are for correct state change IDs (format: to_id-operation_id-state_change_id)
	stateChangeIDsFound := make(map[string]int64)
	for _, op := range operations {
		stateChangeIDsFound[op.StateChangeID] = op.ID
	}
	assert.Equal(t, int64(4097), stateChangeIDsFound["4096-4097-1"])
	assert.Equal(t, int64(8193), stateChangeIDsFound["8192-8193-1"])
	assert.Equal(t, int64(4097), stateChangeIDsFound["12288-4097-1"])

	t.Run("wrong ledger_created_at for a key excludes it (time pin enforced)", func(t *testing.T) {
		wrongTime := now.Add(-24 * time.Hour)
		operations, err := m.BatchGetByStateChangeIDs(ctx, []int64{4096}, []int64{4097}, []int64{1}, []time.Time{wrongTime}, "")
		require.NoError(t, err)
		assert.Empty(t, operations)
	})

	t.Run("mismatched array lengths error", func(t *testing.T) {
		_, err := m.BatchGetByStateChangeIDs(ctx, []int64{4096, 8192}, []int64{4097, 8193}, []int64{1, 1}, []time.Time{now}, "")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "parallel arrays of equal length")
	})

	// Regression: ORDER BY must not read a column absent from the LATERAL's narrowed projection.
	t.Run("narrow column selection excluding ledger_created_at does not break ORDER BY", func(t *testing.T) {
		operations, err := m.BatchGetByStateChangeIDs(ctx, []int64{4096}, []int64{4097}, []int64{1}, []time.Time{now}, "operation_type")
		require.NoError(t, err)
		assert.Len(t, operations, 1)
	})
}

// BenchmarkOperationModel_BatchCopy benchmarks bulk insert using pgx's binary COPY protocol.
func BenchmarkOperationModel_BatchCopy(b *testing.B) {
	dbt := dbtest.OpenB(b)
	defer dbt.Close()
	ctx := context.Background()
	dbConnectionPool, err := db.OpenDBConnectionPool(ctx, dbt.DSN)
	if err != nil {
		b.Fatalf("failed to open db connection pool: %v", err)
	}
	defer dbConnectionPool.Close()

	reg := prometheus.NewRegistry()
	dbMetrics := metrics.NewMetrics(reg).DB

	m := &OperationModel{
		DB:      dbConnectionPool,
		Metrics: dbMetrics,
	}

	// Create pgx connection for BatchCopy
	conn, err := pgx.Connect(ctx, dbt.DSN)
	if err != nil {
		b.Fatalf("failed to connect with pgx: %v", err)
	}
	defer conn.Close(ctx)

	batchSizes := []int{1000, 5000, 10000, 50000, 100000}

	for _, size := range batchSizes {
		b.Run(fmt.Sprintf("size=%d", size), func(b *testing.B) {
			b.ReportAllocs()

			for i := 0; i < b.N; i++ {
				b.StopTimer()
				// Clean up operations before each iteration
				_, err = conn.Exec(ctx, "TRUNCATE operations, operations_accounts CASCADE")
				if err != nil {
					b.Fatalf("failed to truncate: %v", err)
				}

				// Generate fresh test data for each iteration
				ops, addressesByOpID := generateTestOperations(size, int64(i*size))

				// Start a pgx transaction
				pgxTx, err := conn.Begin(ctx)
				if err != nil {
					b.Fatalf("failed to begin transaction: %v", err)
				}
				b.StartTimer()

				_, err = m.BatchCopy(ctx, pgxTx, ops)
				if err != nil {
					pgxTx.Rollback(ctx)
					b.Fatalf("BatchCopy failed: %v", err)
				}
				err = m.BatchCopyAccounts(ctx, pgxTx, ops, addressesByOpID)
				if err != nil {
					pgxTx.Rollback(ctx)
					b.Fatalf("BatchCopyAccounts failed: %v", err)
				}

				b.StopTimer()
				if err := pgxTx.Commit(ctx); err != nil {
					b.Fatalf("failed to commit transaction: %v", err)
				}
				b.StartTimer()
			}
		})
	}
}

func TestOperationModel_BatchGetAccountOperationsByToIDs(t *testing.T) {
	dbt := dbtest.Open(t)
	defer dbt.Close()
	ctx := context.Background()
	dbConnectionPool, err := db.OpenDBConnectionPool(ctx, dbt.DSN)
	require.NoError(t, err)
	defer dbConnectionPool.Close()

	reg := prometheus.NewRegistry()
	m := &OperationModel{DB: dbConnectionPool, Metrics: metrics.NewMetrics(reg).DB}

	now := time.Now().UTC().Truncate(time.Microsecond)
	acct := keypair.MustRandom().Address()
	other := keypair.MustRandom().Address()
	txHash := types.HashBytea("0000000000000000000000000000000000000000000000000000000000000001")

	_, err = dbConnectionPool.Exec(ctx, `
		INSERT INTO transactions (hash, to_id, fee_charged, result_code, ledger_number, ledger_created_at, is_fee_bump)
		VALUES ($2, 4096, 100, 'TransactionResultCodeTxSuccess', 1, $1, false)
	`, now, txHash)
	require.NoError(t, err)

	// Operations in tx 4096 (TOID band 4096 < id < 8192).
	xdr1 := types.XDRBytea([]byte("xdr1"))
	xdr2 := types.XDRBytea([]byte("xdr2"))
	xdr3 := types.XDRBytea([]byte("xdr3"))
	_, err = dbConnectionPool.Exec(ctx, `
		INSERT INTO operations (id, operation_type, operation_xdr, result_code, successful, ledger_number, ledger_created_at)
		VALUES
			(4097, 'PAYMENT', $2, 'op_success', true, 1, $1),
			(4098, 'PAYMENT', $3, 'op_success', true, 1, $1),
			(4099, 'PAYMENT', $4, 'op_success', true, 1, $1)
	`, now, xdr1, xdr2, xdr3)
	require.NoError(t, err)

	// 4097, 4098 belong to acct; 4099 belongs to a different account.
	_, err = dbConnectionPool.Exec(ctx, `
		INSERT INTO operations_accounts (ledger_created_at, operation_id, account_id)
		VALUES
			($3, 4097, $1),
			($3, 4098, $1),
			($3, 4099, $2)
	`, types.AddressBytea(acct), types.AddressBytea(other), now)
	require.NoError(t, err)

	t.Run("returns only the account's operations for the transaction, full set", func(t *testing.T) {
		ops, err := m.BatchGetAccountOperationsByToIDs(ctx, acct, []int64{4096}, []time.Time{now}, "")
		require.NoError(t, err)
		require.Len(t, ops, 2)
		assert.Equal(t, int64(4098), ops[0].ID)
		assert.Equal(t, int64(4097), ops[1].ID)
	})

	t.Run("empty when account has no operations in the transaction", func(t *testing.T) {
		none := keypair.MustRandom().Address()
		ops, err := m.BatchGetAccountOperationsByToIDs(ctx, none, []int64{4096}, []time.Time{now}, "")
		require.NoError(t, err)
		assert.Empty(t, ops)
	})

	t.Run("returns the union across multiple to_ids in one batch", func(t *testing.T) {
		// Second transaction (to_id 8192, TOID band 8192 < id < 12288) with two ops for acct.
		_, err := dbConnectionPool.Exec(ctx, `
			INSERT INTO transactions (hash, to_id, fee_charged, result_code, ledger_number, ledger_created_at, is_fee_bump)
			VALUES ($2, 8192, 100, 'TransactionResultCodeTxSuccess', 1, $1, false)
		`, now, types.HashBytea("0000000000000000000000000000000000000000000000000000000000000002"))
		require.NoError(t, err)
		xdr4 := types.XDRBytea([]byte("xdr4"))
		_, err = dbConnectionPool.Exec(ctx, `
			INSERT INTO operations (id, operation_type, operation_xdr, result_code, successful, ledger_number, ledger_created_at)
			VALUES (8193, 'PAYMENT', $2, 'op_success', true, 1, $1), (8194, 'PAYMENT', $2, 'op_success', true, 1, $1)
		`, now, xdr4)
		require.NoError(t, err)
		_, err = dbConnectionPool.Exec(ctx, `
			INSERT INTO operations_accounts (ledger_created_at, operation_id, account_id)
			VALUES ($2, 8193, $1), ($2, 8194, $1)
		`, types.AddressBytea(acct), now)
		require.NoError(t, err)

		ops, err := m.BatchGetAccountOperationsByToIDs(ctx, acct, []int64{4096, 8192}, []time.Time{now, now}, "")
		require.NoError(t, err)
		// acct owns 4097, 4098 (tx 4096) and 8193, 8194 (tx 8192); 4099 (other account) stays excluded.
		require.Len(t, ops, 4)
		// ORDER BY ledger_created_at DESC, id DESC — same ledger time, so global id DESC.
		assert.Equal(t, int64(8194), ops[0].ID)
		assert.Equal(t, int64(8193), ops[1].ID)
		assert.Equal(t, int64(4098), ops[2].ID)
		assert.Equal(t, int64(4097), ops[3].ID)
	})
}

// A client selecting no time fields must still get operations whose LedgerCreatedAt is
// hydrated: the state-change and transaction relationship resolvers pin their lookups on the
// parent operation's partition timestamp, so every projection forces ledger_created_at.
func TestOperationModel_MinimalProjectionHydratesLedgerCreatedAt(t *testing.T) {
	dbt := dbtest.Open(t)
	defer dbt.Close()
	ctx := context.Background()
	dbConnectionPool, err := db.OpenDBConnectionPool(ctx, dbt.DSN)
	require.NoError(t, err)
	defer dbConnectionPool.Close()

	reg := prometheus.NewRegistry()
	m := &OperationModel{DB: dbConnectionPool, Metrics: metrics.NewMetrics(reg).DB}

	now := time.Now().UTC().Truncate(time.Microsecond)
	_, err = dbConnectionPool.Exec(ctx, `
		INSERT INTO operations (id, operation_type, operation_xdr, result_code, successful, ledger_number, ledger_created_at)
		VALUES (4098, 'PAYMENT', 'xdr', 'op_success', true, 1, $1)
	`, now)
	require.NoError(t, err)

	op, err := m.GetByID(ctx, 4098, "id")
	require.NoError(t, err)
	assert.True(t, now.Equal(op.LedgerCreatedAt), "GetByID with minimal projection must hydrate ledger_created_at")

	limit := int32(10)

	batched, err := m.BatchGetByToID(ctx, 4096, now, "id", &limit, nil, ASC)
	require.NoError(t, err)
	require.Len(t, batched, 1)
	assert.True(t, now.Equal(batched[0].Operation.LedgerCreatedAt), "BatchGetByToID with minimal projection must hydrate ledger_created_at")
}

func Test_OperationModel_BatchMarkUnsuccessful(t *testing.T) {
	dbt := dbtest.Open(t)
	defer dbt.Close()
	ctx := context.Background()
	pool, err := db.OpenDBConnectionPool(ctx, dbt.DSN)
	require.NoError(t, err)
	defer pool.Close()
	m := &OperationModel{DB: pool, Metrics: metrics.NewMetrics(prometheus.NewRegistry()).DB}

	day1 := time.Date(2026, time.March, 1, 12, 0, 0, 0, time.UTC)
	day2 := day1.Add(24 * time.Hour)
	// Operations 1 and 2 of a failed transaction stored as successful, on two days, and
	// operation 1 of a successful transaction.
	wrong1 := toid.New(10, 1, 1).ToInt64()
	wrong2 := toid.New(20, 1, 2).ToInt64()
	right := toid.New(20, 2, 1).ToInt64()
	for _, op := range []struct {
		id       int64
		ledger   int32
		closedAt time.Time
	}{{wrong1, 10, day1}, {wrong2, 20, day2}, {right, 20, day2}} {
		_, err = pool.Exec(ctx, `INSERT INTO operations (id, operation_type, operation_xdr, result_code, successful, ledger_number, ledger_created_at)
			VALUES ($1, 'PAYMENT', '\x00', 'op_success', true, $2, $3)`, op.id, op.ledger, op.closedAt)
		require.NoError(t, err)
	}

	refs := []OperationRef{{ID: wrong1, LedgerCreatedAt: day1}, {ID: wrong2, LedgerCreatedAt: day2}}
	mark := func() {
		require.NoError(t, db.RunInTransaction(ctx, pool, func(dbTx pgx.Tx) error {
			return m.BatchMarkUnsuccessful(ctx, dbTx, refs)
		}))
	}
	// xmins returns each row's xmin, which changes whenever the row is written.
	xmins := func() map[int64]string {
		rows, err := pool.Query(ctx, `SELECT id, xmin::text FROM operations`)
		require.NoError(t, err)
		got := map[int64]string{}
		for rows.Next() {
			var id int64
			var xmin string
			require.NoError(t, rows.Scan(&id, &xmin))
			got[id] = xmin
		}
		require.NoError(t, rows.Err())
		return got
	}
	successful := func(id int64) bool {
		var ok bool
		require.NoError(t, pool.QueryRow(ctx, `SELECT successful FROM operations WHERE id = $1`, id).Scan(&ok))
		return ok
	}

	before := xmins()
	mark()
	assert.False(t, successful(wrong1))
	assert.False(t, successful(wrong2))
	assert.True(t, successful(right), "a row not listed is left as it is")
	afterFirst := xmins()
	assert.Equal(t, before[right], afterFirst[right], "a row not listed is not written")

	mark()
	assert.Equal(t, afterFirst, xmins(), "a second call writes nothing")
	assert.NoError(t, db.RunInTransaction(ctx, pool, func(dbTx pgx.Tx) error {
		return m.BatchMarkUnsuccessful(ctx, dbTx, nil)
	}), "empty input")
}

func TestBuildOperationCopyRows(t *testing.T) {
	now := time.Date(2026, 8, 22, 12, 0, 0, 0, time.UTC)
	ops := []*types.Operation{
		{
			ID:              4097,
			OperationType:   types.OperationTypePayment,
			OperationXDR:    types.XDRBytea([]byte("xdr-bytes")),
			ResultCode:      "op_success",
			Successful:      true,
			LedgerNumber:    42,
			LedgerCreatedAt: now,
		},
		{
			// An empty XDR stays an empty (non-nil) []byte: the column is NOT NULL.
			ID:              4098,
			OperationType:   types.OperationTypeCreateAccount,
			OperationXDR:    types.XDRBytea{},
			ResultCode:      "op_failed",
			Successful:      false,
			LedgerNumber:    43,
			LedgerCreatedAt: now,
		},
	}

	want := [][]any{
		{
			pgtype.Int8{Int64: 4097, Valid: true},
			pgtype.Text{String: string(types.OperationTypePayment), Valid: true},
			[]byte("xdr-bytes"),
			pgtype.Text{String: "op_success", Valid: true},
			pgtype.Bool{Bool: true, Valid: true},
			pgtype.Int4{Int32: 42, Valid: true},
			pgtype.Timestamptz{Time: now, Valid: true},
		},
		{
			pgtype.Int8{Int64: 4098, Valid: true},
			pgtype.Text{String: string(types.OperationTypeCreateAccount), Valid: true},
			[]byte{},
			pgtype.Text{String: "op_failed", Valid: true},
			pgtype.Bool{Bool: false, Valid: true},
			pgtype.Int4{Int32: 43, Valid: true},
			pgtype.Timestamptz{Time: now, Valid: true},
		},
	}

	// The pre-sized slice is reused across builds, so the second build must append
	// rather than overwrite.
	rows := make([][]any, 0, len(ops))
	rows, err := BuildOperationCopyRows(rows, ops[:1])
	require.NoError(t, err)
	rows, err = BuildOperationCopyRows(rows, ops[1:])
	require.NoError(t, err)
	require.Len(t, rows, len(want))
	for i := range want {
		require.Len(t, rows[i], len(operationCopyColumns), "row width must match the COPY column list")
		require.Len(t, want[i], len(operationCopyColumns), "expectation width must match the COPY column list")
		for j := range want[i] {
			assert.Equal(t, want[i][j], rows[i][j], "row %d column %s", i, operationCopyColumns[j])
		}
	}
}

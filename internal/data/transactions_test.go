package data

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stellar/go-stellar-sdk/keypair"
	"github.com/stellar/go-stellar-sdk/toid"
	"github.com/stellar/go-stellar-sdk/xdr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stellar/wallet-backend/internal/db"
	"github.com/stellar/wallet-backend/internal/db/dbtest"
	"github.com/stellar/wallet-backend/internal/indexer/types"
	"github.com/stellar/wallet-backend/internal/metrics"
	"github.com/stellar/wallet-backend/internal/utils"
)

// generateTestTransactions creates n test transactions for benchmarking.
// Uses toid.New to generate realistic ToIDs based on ledger sequence and transaction index.
func generateTestTransactions(n int, startLedger int32) ([]*types.Transaction, map[int64]map[string]struct{}) {
	txs := make([]*types.Transaction, n)
	addressesByToID := make(map[int64]map[string]struct{})
	now := time.Now()

	for i := 0; i < n; i++ {
		ledgerSeq := startLedger + int32(i)
		txIndex := int32(1) // First transaction in each ledger
		toID := toid.New(ledgerSeq, txIndex, 0).ToInt64()
		hash := fmt.Sprintf("e76b7b0133690fbfb2de8fa9ca2273cb4f2e29447e0cf0e14a5f82d0%08x", i)
		address := keypair.MustRandom().Address()

		txs[i] = &types.Transaction{
			Hash:            types.HashBytea(hash),
			ToID:            toID,
			FeeCharged:      int64(100 * (i + 1)),
			ResultCode:      "TransactionResultCodeTxSuccess",
			LedgerNumber:    uint32(ledgerSeq),
			LedgerCreatedAt: now,
			IsFeeBump:       false,
		}
		addressesByToID[toID] = map[string]struct{}{address: {}}
	}

	return txs, addressesByToID
}

func Test_TransactionModel_BatchCopy(t *testing.T) {
	dbt := dbtest.Open(t)
	defer dbt.Close()
	ctx := context.Background()
	dbConnectionPool, err := db.OpenDBConnectionPool(ctx, dbt.DSN)
	require.NoError(t, err)
	defer dbConnectionPool.Close()

	now := time.Now()

	kp1 := keypair.MustRandom()
	kp2 := keypair.MustRandom()

	memoText := int16(1)
	txCopy1 := types.Transaction{
		Hash:            "b76b7b0133690fbfb2de8fa9ca2273cb4f2e29447e0cf0e14a5f82d0daa48762",
		ToID:            1,
		FeeCharged:      100,
		ResultCode:      "TransactionResultCodeTxSuccess",
		LedgerNumber:    1,
		LedgerCreatedAt: now,
		IsFeeBump:       false,
		MemoType:        &memoText,
		Memo:            []byte("hello"),
	}
	// txCopy2 leaves MemoType/Memo nil: the row must land with NULL memo columns.
	txCopy2 := types.Transaction{
		Hash:            "c76b7b0133690fbfb2de8fa9ca2273cb4f2e29447e0cf0e14a5f82d0daa48763",
		ToID:            2,
		FeeCharged:      200,
		ResultCode:      "TransactionResultCodeTxSuccess",
		LedgerNumber:    2,
		LedgerCreatedAt: now,
		IsFeeBump:       true,
	}
	txCopy3 := types.Transaction{
		Hash:            "d76b7b0133690fbfb2de8fa9ca2273cb4f2e29447e0cf0e14a5f82d0daa48764",
		ToID:            3,
		FeeCharged:      300,
		ResultCode:      "TransactionResultCodeTxSuccess",
		LedgerNumber:    3,
		LedgerCreatedAt: now,
		IsFeeBump:       false,
	}

	testCases := []struct {
		name                   string
		txs                    []*types.Transaction
		stellarAddressesByToID map[int64]map[string]struct{}
		wantCount              int
		wantErrContains        string
	}{
		{
			name:                   "🟢successful_insert_multiple",
			txs:                    []*types.Transaction{&txCopy1, &txCopy2},
			stellarAddressesByToID: map[int64]map[string]struct{}{txCopy1.ToID: {kp1.Address(): {}}, txCopy2.ToID: {kp2.Address(): {}}},
			wantCount:              2,
		},
		{
			name:                   "🟢empty_input",
			txs:                    []*types.Transaction{},
			stellarAddressesByToID: map[int64]map[string]struct{}{},
			wantCount:              0,
		},
		{
			name:                   "🟢single_transaction",
			txs:                    []*types.Transaction{&txCopy3},
			stellarAddressesByToID: map[int64]map[string]struct{}{txCopy3.ToID: {kp1.Address(): {}}},
			wantCount:              1,
		},
		{
			name:                   "🟢no_participants",
			txs:                    []*types.Transaction{&txCopy1},
			stellarAddressesByToID: map[int64]map[string]struct{}{},
			wantCount:              1,
		},
		{
			name:                   "🔴participant_for_unknown_to_id",
			txs:                    []*types.Transaction{&txCopy1},
			stellarAddressesByToID: map[int64]map[string]struct{}{999999: {kp1.Address(): {}}},
			wantErrContains:        "no row supplies ledger_created_at for tx_to_id 999999",
		},
	}

	// Create pgx connection for BatchCopy (requires pgx.Tx, not sqlx.Tx)
	conn, err := pgx.Connect(ctx, dbt.DSN)
	require.NoError(t, err)
	defer conn.Close(ctx)

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Clear the database before each test
			_, err = dbConnectionPool.Exec(ctx, "TRUNCATE transactions, transactions_accounts CASCADE")
			require.NoError(t, err)

			reg := prometheus.NewRegistry()
			dbMetrics := metrics.NewMetrics(reg).DB

			m := &TransactionModel{
				DB:      dbConnectionPool,
				Metrics: dbMetrics,
			}

			// BatchCopy requires a pgx transaction
			pgxTx, err := conn.Begin(ctx)
			require.NoError(t, err)

			gotCount, err := m.BatchCopy(ctx, pgxTx, tc.txs)
			if err == nil {
				err = m.BatchCopyAccounts(ctx, pgxTx, tc.txs, tc.stellarAddressesByToID)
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
			dbInsertedHashes, err := db.QueryMany[types.HashBytea](ctx, dbConnectionPool, "SELECT hash FROM transactions ORDER BY hash")
			require.NoError(t, err)
			assert.Len(t, dbInsertedHashes, tc.wantCount)

			// Memo columns round-trip, including NULLs for a transaction without one.
			type memoRow struct {
				ToID     int64  `db:"to_id"`
				MemoType *int16 `db:"memo_type"`
				Memo     []byte `db:"memo"`
			}
			memoRows, err := db.QueryMany[memoRow](ctx, dbConnectionPool, "SELECT to_id, memo_type, memo FROM transactions ORDER BY to_id")
			require.NoError(t, err)
			require.Len(t, memoRows, tc.wantCount)
			for i, tx := range tc.txs {
				assert.Equal(t, tx.ToID, memoRows[i].ToID)
				assert.Equal(t, tx.MemoType, memoRows[i].MemoType)
				assert.Equal(t, tx.Memo, memoRows[i].Memo)
			}

			// Verify account links if expected
			if len(tc.stellarAddressesByToID) > 0 && tc.wantCount > 0 {
				type txAccountLink struct {
					TxToID    int64              `db:"tx_to_id"`
					AccountID types.AddressBytea `db:"account_id"`
				}
				accountLinks, err := db.QueryMany[txAccountLink](ctx, dbConnectionPool, "SELECT tx_to_id, account_id FROM transactions_accounts ORDER BY tx_to_id, account_id")
				require.NoError(t, err)

				// Create a map of tx_to_id -> set of account_ids
				accountLinksMap := make(map[int64][]string)
				for _, link := range accountLinks {
					accountLinksMap[link.TxToID] = append(accountLinksMap[link.TxToID], string(link.AccountID))
				}

				// Verify each expected transaction has its account links
				for toID, expectedAddresses := range tc.stellarAddressesByToID {
					actualAddresses := accountLinksMap[toID]
					expectedSlice := make([]string, 0, len(expectedAddresses))
					for addr := range expectedAddresses {
						expectedSlice = append(expectedSlice, addr)
					}
					assert.ElementsMatch(t, expectedSlice, actualAddresses, "account links for tx %d don't match", toID)
				}
			}
		})
	}
}

func TestTransactionModel_BatchGetByAccountAddress(t *testing.T) {
	dbt := dbtest.Open(t)
	defer dbt.Close()
	ctx := context.Background()
	dbConnectionPool, err := db.OpenDBConnectionPool(ctx, dbt.DSN)
	require.NoError(t, err)
	defer dbConnectionPool.Close()

	reg := prometheus.NewRegistry()
	dbMetrics := metrics.NewMetrics(reg).DB

	m := &TransactionModel{
		DB:      dbConnectionPool,
		Metrics: dbMetrics,
	}

	now := time.Now()

	address1 := keypair.MustRandom().Address()
	address2 := keypair.MustRandom().Address()

	// Create test transactions
	accTestHash1 := types.HashBytea("4076b7b0133690fbfb2de8fa9ca2273cb4f2e29447e0cf0e14a5f82d0daa4876")
	accTestHash2 := types.HashBytea("5076b7b0133690fbfb2de8fa9ca2273cb4f2e29447e0cf0e14a5f82d0daa4876")
	accTestHash3 := types.HashBytea("6076b7b0133690fbfb2de8fa9ca2273cb4f2e29447e0cf0e14a5f82d0daa4876")
	accTestHash4 := types.HashBytea("7076b7b0133690fbfb2de8fa9ca2273cb4f2e29447e0cf0e14a5f82d0daa4876")
	accTestHash5 := types.HashBytea("8076b7b0133690fbfb2de8fa9ca2273cb4f2e29447e0cf0e14a5f82d0daa4876")
	hashMemo := bytes.Repeat([]byte{0xab}, 32)
	_, err = dbConnectionPool.Exec(ctx, `
		INSERT INTO transactions (hash, to_id, fee_charged, result_code, ledger_number, ledger_created_at, is_fee_bump, memo_type, memo)
		VALUES
			($1, 1, 100, 'TransactionResultCodeTxSuccess', 1, $4, false, 1, 'order-1'::bytea),
			($2, 2, 200, 'TransactionResultCodeTxSuccess', 2, $4, true, 0, NULL),
			($3, 3, 300, 'TransactionResultCodeTxSuccess', 3, $4, false, 1, 'order-1'::bytea),
			($5, 4, 400, 'TransactionResultCodeTxSuccess', 4, $4, false, 1, 'order-1'::bytea),
			($6, 5, 500, 'TransactionResultCodeTxSuccess', 5, $4, false, 3, $7)
	`, accTestHash1, accTestHash2, accTestHash3, now, accTestHash4, accTestHash5, hashMemo)
	require.NoError(t, err)

	// Create test transactions_accounts links (account_id is BYTEA)
	_, err = dbConnectionPool.Exec(ctx, `
		INSERT INTO transactions_accounts (ledger_created_at, tx_to_id, account_id)
		VALUES
			($3, 1, $1),
			($3, 2, $1),
			($3, 3, $2),
			($3, 4, $1),
			($3, 5, $1)
	`, types.AddressBytea(address1), types.AddressBytea(address2), now)
	require.NoError(t, err)

	t.Run("unfiltered", func(t *testing.T) {
		transactions, err := m.BatchGetByAccountAddress(ctx, address1, "", nil, nil, ASC, nil, nil)
		require.NoError(t, err)
		require.Len(t, transactions, 4)
		assert.Equal(t, int64(1), transactions[0].CompositeCursor.ID)
		assert.Equal(t, int64(2), transactions[1].CompositeCursor.ID)
		assert.Equal(t, int64(4), transactions[2].CompositeCursor.ID)
		assert.Equal(t, int64(5), transactions[3].CompositeCursor.ID)
	})

	textMemo := &MemoFilter{Type: 1, Value: []byte("order-1")}

	t.Run("memo_filter_fills_the_page_past_non_matching_rows", func(t *testing.T) {
		// to_id 2 (no memo) sits between the two matches; a LIMIT applied before the memo
		// predicate would return a one-row page here.
		limit := int32(2)
		transactions, err := m.BatchGetByAccountAddress(ctx, address1, "", &limit, nil, ASC, nil, textMemo)
		require.NoError(t, err)
		require.Len(t, transactions, 2)
		assert.Equal(t, int64(1), transactions[0].CompositeCursor.ID)
		assert.Equal(t, int64(4), transactions[1].CompositeCursor.ID)
		assert.Equal(t, []byte("order-1"), transactions[1].Memo)
	})

	t.Run("memo_filter_paginates_from_cursor", func(t *testing.T) {
		limit := int32(2)
		cursor := &types.CompositeCursor{LedgerCreatedAt: now, ID: 1}
		transactions, err := m.BatchGetByAccountAddress(ctx, address1, "", &limit, cursor, ASC, nil, textMemo)
		require.NoError(t, err)
		require.Len(t, transactions, 1)
		assert.Equal(t, int64(4), transactions[0].CompositeCursor.ID)
	})

	t.Run("memo_filter_descending_with_limit", func(t *testing.T) {
		limit := int32(1)
		transactions, err := m.BatchGetByAccountAddress(ctx, address1, "", &limit, nil, DESC, nil, textMemo)
		require.NoError(t, err)
		require.Len(t, transactions, 1)
		assert.Equal(t, int64(4), transactions[0].CompositeCursor.ID)
	})

	t.Run("memo_filter_matches_type_and_bytes", func(t *testing.T) {
		transactions, err := m.BatchGetByAccountAddress(ctx, address1, "", nil, nil, ASC, nil, &MemoFilter{Type: 3, Value: hashMemo})
		require.NoError(t, err)
		require.Len(t, transactions, 1)
		assert.Equal(t, int64(5), transactions[0].CompositeCursor.ID)

		// Same bytes under another type match nothing.
		transactions, err = m.BatchGetByAccountAddress(ctx, address1, "", nil, nil, ASC, nil, &MemoFilter{Type: 4, Value: hashMemo})
		require.NoError(t, err)
		assert.Empty(t, transactions)
	})

	t.Run("memo_filter_is_account_scoped", func(t *testing.T) {
		// to_id 3 carries the memo but belongs to address2.
		transactions, err := m.BatchGetByAccountAddress(ctx, address2, "", nil, nil, ASC, nil, textMemo)
		require.NoError(t, err)
		require.Len(t, transactions, 1)
		assert.Equal(t, int64(3), transactions[0].CompositeCursor.ID)
	})
}

func TestTransactionModel_BatchGetByOperationIDs(t *testing.T) {
	dbt := dbtest.Open(t)
	defer dbt.Close()
	ctx := context.Background()
	dbConnectionPool, err := db.OpenDBConnectionPool(ctx, dbt.DSN)
	require.NoError(t, err)
	defer dbConnectionPool.Close()

	reg := prometheus.NewRegistry()
	dbMetrics := metrics.NewMetrics(reg).DB

	m := &TransactionModel{
		DB:      dbConnectionPool,
		Metrics: dbMetrics,
	}

	now := time.Now().UTC().Truncate(time.Microsecond)

	// Create test transactions with specific ToIDs
	// Operations IDs must be in TOID range for each transaction: (to_id, to_id + 4096)
	opTestHash1 := types.HashBytea("7076b7b0133690fbfb2de8fa9ca2273cb4f2e29447e0cf0e14a5f82d0daa4876")
	opTestHash2 := types.HashBytea("8076b7b0133690fbfb2de8fa9ca2273cb4f2e29447e0cf0e14a5f82d0daa4876")
	opTestHash3 := types.HashBytea("9076b7b0133690fbfb2de8fa9ca2273cb4f2e29447e0cf0e14a5f82d0daa4877")
	_, err = dbConnectionPool.Exec(ctx, `
		INSERT INTO transactions (hash, to_id, fee_charged, result_code, ledger_number, ledger_created_at, is_fee_bump)
		VALUES
			($1, 4096, 100, 'TransactionResultCodeTxSuccess', 1, $4, false),
			($2, 8192, 200, 'TransactionResultCodeTxSuccess', 2, $4, true),
			($3, 12288, 300, 'TransactionResultCodeTxSuccess', 3, $4, false)
	`, opTestHash1, opTestHash2, opTestHash3, now)
	require.NoError(t, err)

	// Create test operations (IDs must be in TOID range for each transaction)
	// opTestHash1 (to_id=4096): ops 4097, 4098
	// opTestHash2 (to_id=8192): op 8193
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

	// Test BatchGetByOperationIDs
	transactions, err := m.BatchGetByOperationIDs(ctx, []int64{4097, 8193, 4098}, []time.Time{now, now, now}, "")
	require.NoError(t, err)
	assert.Len(t, transactions, 3)

	// Verify transactions are for correct operation IDs
	operationIDsFound := make(map[int64]types.HashBytea)
	for _, tx := range transactions {
		operationIDsFound[tx.OperationID] = tx.Hash
	}
	assert.Equal(t, opTestHash1, operationIDsFound[4097])
	assert.Equal(t, opTestHash2, operationIDsFound[8193])
	assert.Equal(t, opTestHash1, operationIDsFound[4098])

	t.Run("the ledger time selects between rows sharing a to_id in different chunks", func(t *testing.T) {
		earlier := now.Add(-48 * time.Hour)
		earlierHash := types.HashBytea("a076b7b0133690fbfb2de8fa9ca2273cb4f2e29447e0cf0e14a5f82d0daa4876")
		_, err := dbConnectionPool.Exec(ctx, `
			INSERT INTO transactions (hash, to_id, fee_charged, result_code, ledger_number, ledger_created_at, is_fee_bump)
			VALUES ($1, 4096, 100, 'TransactionResultCodeTxSuccess', 1, $2, false)
		`, earlierHash, earlier)
		require.NoError(t, err)

		transactions, err := m.BatchGetByOperationIDs(ctx, []int64{4097}, []time.Time{earlier}, "")
		require.NoError(t, err)
		require.Len(t, transactions, 1)
		assert.Equal(t, earlierHash, transactions[0].Hash)

		transactions, err = m.BatchGetByOperationIDs(ctx, []int64{4097}, []time.Time{now}, "")
		require.NoError(t, err)
		require.Len(t, transactions, 1)
		assert.Equal(t, opTestHash1, transactions[0].Hash)
	})

	t.Run("wrong ledger_created_at for a key returns no transaction for that key (ledger time must match)", func(t *testing.T) {
		transactions, err := m.BatchGetByOperationIDs(ctx, []int64{8193}, []time.Time{now.Add(-24 * time.Hour)}, "")
		require.NoError(t, err)
		assert.Empty(t, transactions)
	})

	t.Run("mismatched array lengths error", func(t *testing.T) {
		_, err := m.BatchGetByOperationIDs(ctx, []int64{4097, 8193}, []time.Time{now}, "")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "parallel arrays of equal length")
	})
}

func TestTransactionModel_BatchGetByStateChangeIDs(t *testing.T) {
	dbt := dbtest.Open(t)
	defer dbt.Close()
	ctx := context.Background()
	dbConnectionPool, err := db.OpenDBConnectionPool(ctx, dbt.DSN)
	require.NoError(t, err)
	defer dbConnectionPool.Close()

	reg := prometheus.NewRegistry()
	dbMetrics := metrics.NewMetrics(reg).DB

	m := &TransactionModel{
		DB:      dbConnectionPool,
		Metrics: dbMetrics,
	}

	now := time.Now()

	address := keypair.MustRandom().Address()

	// Create test transactions
	scTestHash1 := types.HashBytea("a176b7b0133690fbfb2de8fa9ca2273cb4f2e29447e0cf0e14a5f82d0daa4877")
	scTestHash2 := types.HashBytea("b176b7b0133690fbfb2de8fa9ca2273cb4f2e29447e0cf0e14a5f82d0daa4877")
	scTestHash3 := types.HashBytea("c176b7b0133690fbfb2de8fa9ca2273cb4f2e29447e0cf0e14a5f82d0daa4877")
	_, err = dbConnectionPool.Exec(ctx, `
		INSERT INTO transactions (hash, to_id, fee_charged, result_code, ledger_number, ledger_created_at, is_fee_bump)
		VALUES
			($1, 1, 100, 'TransactionResultCodeTxSuccess', 1, $4, false),
			($2, 2, 200, 'TransactionResultCodeTxSuccess', 2, $4, true),
			($3, 3, 300, 'TransactionResultCodeTxSuccess', 3, $4, false)
	`, scTestHash1, scTestHash2, scTestHash3, now)
	require.NoError(t, err)

	// Create test state changes
	_, err = dbConnectionPool.Exec(ctx, `
		INSERT INTO state_changes (to_id, state_change_id, state_change_category, state_change_reason, ledger_created_at, ledger_number, account_id, operation_id)
		VALUES
			(1, 1, 'BALANCE', 'CREDIT', $1, 1, $2, 1),
			(2, 1, 'BALANCE', 'CREDIT', $1, 2, $2, 2),
			(3, 1, 'BALANCE', 'CREDIT', $1, 3, $2, 3)
	`, now, address)
	require.NoError(t, err)

	// Test BatchGetByStateChangeID
	ledgerCreatedAts := []time.Time{now, now, now}
	transactions, err := m.BatchGetByStateChangeIDs(ctx, []int64{1, 2, 3}, []int64{1, 2, 3}, []int64{1, 1, 1}, ledgerCreatedAts, "")
	require.NoError(t, err)
	assert.Len(t, transactions, 3)

	// Verify transactions are for correct state change IDs (format: to_id-operation_id-state_change_id)
	// State change (to_id, operation_id, state_change_id) should return transaction with matching to_id
	stateChangeIDsFound := make(map[string]types.HashBytea)
	for _, tx := range transactions {
		stateChangeIDsFound[tx.StateChangeID] = tx.Hash
	}
	assert.Equal(t, scTestHash1, stateChangeIDsFound["1-1-1"]) // to_id=1 -> scTestHash1 (to_id=1)
	assert.Equal(t, scTestHash2, stateChangeIDsFound["2-2-1"]) // to_id=2 -> scTestHash2 (to_id=2)
	assert.Equal(t, scTestHash3, stateChangeIDsFound["3-3-1"]) // to_id=3 -> scTestHash3 (to_id=3)

	t.Run("wrong ledger_created_at for a key excludes it (time pin enforced)", func(t *testing.T) {
		wrongTime := now.Add(-24 * time.Hour)
		transactions, err := m.BatchGetByStateChangeIDs(ctx, []int64{1}, []int64{1}, []int64{1}, []time.Time{wrongTime}, "")
		require.NoError(t, err)
		assert.Empty(t, transactions)
	})

	t.Run("mismatched array lengths error", func(t *testing.T) {
		_, err := m.BatchGetByStateChangeIDs(ctx, []int64{1, 2}, []int64{1, 2}, []int64{1, 1}, []time.Time{now}, "")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "parallel arrays of equal length")
	})
}

// BenchmarkTransactionModel_BatchCopy benchmarks bulk insert using pgx's binary COPY protocol.
func BenchmarkTransactionModel_BatchCopy(b *testing.B) {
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

	m := &TransactionModel{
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
				// Clean up before each iteration
				_, err = conn.Exec(ctx, "TRUNCATE transactions, transactions_accounts CASCADE")
				if err != nil {
					b.Fatalf("failed to truncate: %v", err)
				}

				// Generate fresh test data for each iteration
				txs, addressesByToID := generateTestTransactions(size, int32(i*size))

				// Start a pgx transaction
				pgxTx, err := conn.Begin(ctx)
				if err != nil {
					b.Fatalf("failed to begin transaction: %v", err)
				}
				b.StartTimer()

				_, err = m.BatchCopy(ctx, pgxTx, txs)
				if err != nil {
					pgxTx.Rollback(ctx)
					b.Fatalf("BatchCopy failed: %v", err)
				}
				err = m.BatchCopyAccounts(ctx, pgxTx, txs, addressesByToID)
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

// A client selecting no time fields must still get rows whose LedgerCreatedAt is hydrated:
// relationship resolvers pin their child lookups (operations, state changes) on the parent
// transaction's partition timestamp, so every projection forces ledger_created_at.
func TestTransactionModel_MinimalProjectionHydratesLedgerCreatedAt(t *testing.T) {
	dbt := dbtest.Open(t)
	defer dbt.Close()
	ctx := context.Background()
	dbConnectionPool, err := db.OpenDBConnectionPool(ctx, dbt.DSN)
	require.NoError(t, err)
	defer dbConnectionPool.Close()

	reg := prometheus.NewRegistry()
	dbMetrics := metrics.NewMetrics(reg).DB
	m := &TransactionModel{DB: dbConnectionPool, Metrics: dbMetrics}
	opModel := &OperationModel{DB: dbConnectionPool, Metrics: dbMetrics}

	now := time.Now().UTC().Truncate(time.Second) // a ledger close time is whole seconds
	txHash := types.HashBytea("0076b7b0133690fbfb2de8fa9ca2273cb4f2e29447e0cf0e14a5f82d0daa4876")
	_, err = dbConnectionPool.Exec(ctx, `
		INSERT INTO transactions (hash, to_id, fee_charged, result_code, ledger_number, ledger_created_at, is_fee_bump)
		VALUES ($1, 4096, 100, 'TransactionResultCodeTxSuccess', 1, $2, false)
	`, txHash, now)
	require.NoError(t, err)
	_, err = dbConnectionPool.Exec(ctx, `
		INSERT INTO operations (id, operation_type, operation_xdr, result_code, successful, ledger_number, ledger_created_at)
		VALUES (4098, 'PAYMENT', 'xdr', 'op_success', true, 1, $1)
	`, now)
	require.NoError(t, err)
	insertTransactionHashesFromTransactions(ctx, t, dbConnectionPool)

	tx, err := m.GetByHash(ctx, txHash.String(), "hash")
	require.NoError(t, err)
	assert.True(t, now.Equal(tx.LedgerCreatedAt), "GetByHash with minimal projection must hydrate ledger_created_at")

	limit := int32(10)

	// End-to-end: the hydrated timestamp pins the child operations lookup.
	ops, err := opModel.BatchGetByToID(ctx, tx.ToID, tx.LedgerCreatedAt, "id", &limit, nil, ASC)
	require.NoError(t, err)
	require.Len(t, ops, 1, "time-pinned child lookup must find the operation via the hydrated timestamp")
	assert.Equal(t, int64(4098), ops[0].Operation.ID)
}

// TestTransactionModel_IngestCursorBound pins the cursor bound on both transaction read
// shapes a client can reach directly: the account list, where the bound sits inside the
// MATERIALIZED CTE over transactions_accounts, and the by-hash lookup, where a caller can
// supply the hash of a transaction whose ledger is not yet part of the served chain.
func TestTransactionModel_IngestCursorBound(t *testing.T) {
	dbt := dbtest.Open(t)
	defer dbt.Close()
	ctx := context.Background()
	dbConnectionPool, err := db.OpenDBConnectionPool(ctx, dbt.DSN)
	require.NoError(t, err)
	defer dbConnectionPool.Close()

	now := time.Now().UTC().Truncate(time.Second) // a ledger close time is whole seconds
	address := keypair.MustRandom().Address()

	cursorLedger, aheadLedger := int32(10), int32(11)
	atCursor := toid.New(cursorLedger, 1, 0).ToInt64()
	aboveCursor := toid.New(aheadLedger, 1, 0).ToInt64()
	hashAtCursor := types.HashBytea("00000000000000000000000000000000000000000000000000000000000000aa")
	hashAboveCursor := types.HashBytea("00000000000000000000000000000000000000000000000000000000000000bb")

	_, err = dbConnectionPool.Exec(ctx, `
		INSERT INTO transactions (hash, to_id, fee_charged, result_code, ledger_number, ledger_created_at, is_fee_bump)
		VALUES ($3, $1, 100, 'TransactionResultCodeTxSuccess', $5, $6, false),
		       ($4, $2, 100, 'TransactionResultCodeTxSuccess', $7, $6, false)
	`, atCursor, aboveCursor, hashAtCursor, hashAboveCursor, cursorLedger, now, aheadLedger)
	require.NoError(t, err)
	insertTransactionHashesFromTransactions(ctx, t, dbConnectionPool)

	_, err = dbConnectionPool.Exec(ctx, `
		INSERT INTO transactions_accounts (tx_to_id, account_id, ledger_created_at)
		VALUES ($1, $3, $4), ($2, $3, $4)
	`, atCursor, aboveCursor, types.AddressBytea(address), now)
	require.NoError(t, err)

	m := &TransactionModel{DB: dbConnectionPool, Metrics: metrics.NewMetrics(prometheus.NewRegistry()).DB}

	_, err = dbConnectionPool.Exec(ctx,
		`INSERT INTO ingest_store (key, value) VALUES ($1, $2)
		 ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`,
		LatestLedgerCursorName, fmt.Sprintf("%d", cursorLedger))
	require.NoError(t, err)

	t.Run("the account list hides a ledger past the cursor", func(t *testing.T) {
		transactions, qErr := m.BatchGetByAccountAddress(ctx, address, "", nil, nil, ASC, nil, nil)
		require.NoError(t, qErr)
		require.Len(t, transactions, 1)
		assert.Equal(t, atCursor, transactions[0].ToID)
	})

	t.Run("by-hash resolves a transaction at or below the cursor", func(t *testing.T) {
		transaction, qErr := m.GetByHash(ctx, hashAtCursor.String(), "")
		require.NoError(t, qErr)
		assert.Equal(t, atCursor, transaction.ToID)
	})

	t.Run("by-hash does not resolve a transaction past the cursor", func(t *testing.T) {
		tx, qErr := m.GetByHash(ctx, hashAboveCursor.String(), "")
		require.NoError(t, qErr)
		assert.Nil(t, tx, "a transaction past the committed cursor reads as not found")
	})
}

// A memo-filtered page must stream the account's history in order and stop once the page
// is full. That holds only while no Sort sits under the outer LIMIT: a Sort reads every
// matching row before the first one comes out.
func TestTransactionModel_BatchGetByAccountAddress_MemoFilterPlanStopsAtFullPage(t *testing.T) {
	dbt := dbtest.Open(t)
	defer dbt.Close()
	ctx := context.Background()
	pool, err := db.OpenDBConnectionPool(ctx, dbt.DSN)
	require.NoError(t, err)
	defer pool.Close()

	address := keypair.MustRandom().Address()
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	// 3 days of history, 500 transactions a day, every 10th carrying the filtered memo.
	_, err = pool.Exec(ctx, `
		INSERT INTO transactions (hash, to_id, fee_charged, result_code, ledger_number, ledger_created_at, memo_type, memo)
		SELECT sha256(int8send(i)), i << 12, 100, 'TransactionResultCodeTxSuccess', i::int, $1::timestamptz + (i * interval '172 seconds'),
			1, CASE WHEN i % 10 = 0 THEN 'order-1'::bytea ELSE 'other'::bytea END
		FROM generate_series(1, 1500) i`, start)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `
		INSERT INTO transactions_accounts (ledger_created_at, tx_to_id, account_id)
		SELECT ledger_created_at, to_id, $1 FROM transactions`, types.AddressBytea(address))
	require.NoError(t, err)
	// Other accounts on the same transactions, so account_id is selective as in production.
	_, err = pool.Exec(ctx, `
		INSERT INTO transactions_accounts (ledger_created_at, tx_to_id, account_id)
		SELECT ledger_created_at, to_id, sha256(int8send(a)) FROM transactions, generate_series(1, 30) a`)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `ANALYZE transactions; ANALYZE transactions_accounts`)
	require.NoError(t, err)

	limit := int32(10)
	memo := &MemoFilter{Type: 1, Value: []byte("order-1")}
	cursor := &types.CompositeCursor{LedgerCreatedAt: start.Add(36 * time.Hour), ID: 750 << 12}
	cases := []struct {
		name    string
		orderBy SortOrder
		cursor  *types.CompositeCursor
	}{
		{"ascending", ASC, nil},
		{"ascending from cursor", ASC, cursor},
		{"descending", DESC, nil},
		{"descending from cursor", DESC, cursor},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			query, args := buildAccountTransactionsQuery(address, "", &limit, tc.cursor, tc.orderBy, nil, memo)
			var plan []map[string]any
			require.NoError(t, pool.QueryRow(ctx, "EXPLAIN (FORMAT JSON) "+query, args...).Scan(&plan))
			require.Len(t, plan, 1)

			// Find the page LIMIT (the outermost Limit) and count the Sorts beneath it.
			var pageLimit map[string]any
			var sortsUnder func(node map[string]any) int
			var find func(node map[string]any)
			sortsUnder = func(node map[string]any) int {
				n := 0
				if node["Node Type"] == "Sort" || node["Node Type"] == "Incremental Sort" {
					n++
				}
				children, _ := node["Plans"].([]any)
				for _, c := range children {
					n += sortsUnder(c.(map[string]any))
				}
				return n
			}
			find = func(node map[string]any) {
				if node["Node Type"] == "Limit" {
					pageLimit = node
					return
				}
				children, _ := node["Plans"].([]any)
				for _, c := range children {
					if pageLimit == nil {
						find(c.(map[string]any))
					}
				}
			}
			find(plan[0]["Plan"].(map[string]any))
			require.NotNil(t, pageLimit)
			// No Sort over the joined rows: the page LIMIT sits on the join, which emits rows
			// in the order the account's history is read.
			limitChild := pageLimit["Plans"].([]any)[0].(map[string]any)
			assert.Equal(t, "Nested Loop", limitChild["Node Type"], "the page LIMIT reads straight from the join:\n%v", plan)
			if tc.cursor == nil {
				// Without a cursor the history is read in order from the primary key, so the
				// whole plan streams.
				assert.Zero(t, sortsUnder(pageLimit), "a Sort under the page LIMIT reads every match first:\n%v", plan)
			}

			transactions, err := (&TransactionModel{DB: pool, Metrics: metrics.NewMetrics(prometheus.NewRegistry()).DB}).
				BatchGetByAccountAddress(ctx, address, "", &limit, tc.cursor, tc.orderBy, nil, memo)
			require.NoError(t, err)
			require.Len(t, transactions, int(limit))
			for i := 1; i < len(transactions); i++ {
				assert.Less(t, transactions[i-1].CompositeCursor.ID, transactions[i].CompositeCursor.ID)
			}
		})
	}
}

func TestTransactionModel_BatchUpdateMemo(t *testing.T) {
	dbt := dbtest.Open(t)
	defer dbt.Close()
	ctx := context.Background()
	pool, err := db.OpenDBConnectionPool(ctx, dbt.DSN)
	require.NoError(t, err)
	defer pool.Close()
	m := &TransactionModel{DB: pool, Metrics: metrics.NewMetrics(prometheus.NewRegistry()).DB}

	base := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	newTx := func(toID int64, createdAt time.Time, memo *xdr.Memo) *types.Transaction {
		tx := &types.Transaction{
			Hash:            types.HashBytea(fmt.Sprintf("%064x", toID)),
			ToID:            toID,
			FeeCharged:      100,
			ResultCode:      "TransactionResultCodeTxSuccess",
			LedgerNumber:    uint32(toID),
			LedgerCreatedAt: createdAt,
		}
		if memo != nil {
			memoType, value := utils.EncodeMemo(*memo)
			tx.MemoType, tx.Memo = &memoType, value
		}
		return tx
	}

	// Each memo is written once by the live insert path (to_id 100+i) and once by
	// BatchUpdateMemo over a row inserted without one (to_id 1+i), at times inside the batch.
	memos := []struct {
		name     string
		memo     xdr.Memo
		wantNull bool // whether the memo column is NULL
	}{
		{name: "none", memo: xdr.Memo{Type: xdr.MemoTypeMemoNone}, wantNull: true},
		{name: "empty_text", memo: xdr.MemoText("")},
		{name: "text", memo: xdr.MemoText("hello")},
	}
	var txs []*types.Transaction
	var batch []TransactionMemo
	for i, tc := range memos {
		createdAt := base.Add(time.Duration(i+1) * time.Hour)
		txs = append(txs, newTx(int64(100+i), createdAt, &tc.memo), newTx(int64(1+i), createdAt, nil))
		memoType, value := utils.EncodeMemo(tc.memo)
		batch = append(batch, TransactionMemo{ToID: int64(1 + i), LedgerCreatedAt: createdAt, MemoType: memoType, Memo: value})
	}
	// The batch spans [base+1h, base+3h]. Rows before and after it are not listed; row 12
	// is listed with a time inside the batch but stored after it.
	txs = append(txs,
		newTx(10, base, nil),
		newTx(11, base.Add(4*time.Hour), nil),
		newTx(12, base.Add(5*time.Hour), nil))
	batch = append(batch, TransactionMemo{ToID: 12, LedgerCreatedAt: base.Add(2 * time.Hour), MemoType: int16(xdr.MemoTypeMemoText), Memo: []byte("outside")})

	insertTx, err := pool.Begin(ctx)
	require.NoError(t, err)
	_, err = m.BatchCopy(ctx, insertTx, txs)
	require.NoError(t, err)
	require.NoError(t, insertTx.Commit(ctx))

	updateTx, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer updateTx.Rollback(ctx) //nolint:errcheck // already committed
	require.NoError(t, m.BatchUpdateMemo(ctx, updateTx, batch))
	var nestloop string
	require.NoError(t, updateTx.QueryRow(ctx, "SHOW enable_nestloop").Scan(&nestloop))
	assert.Equal(t, "on", nestloop, "nested loops are back on for the rest of the transaction")
	require.NoError(t, updateTx.Commit(ctx))

	type memoRow struct {
		MemoType *int16 `db:"memo_type"`
		Memo     []byte `db:"memo"`
		MemoNull bool   `db:"memo_null"`
	}
	read := func(t *testing.T, toID int64) memoRow {
		t.Helper()
		row, err := db.QueryOne[memoRow](ctx, pool, `SELECT memo_type, memo, memo IS NULL AS memo_null FROM transactions WHERE to_id = $1`, toID)
		require.NoError(t, err)
		return row
	}

	for i, tc := range memos {
		t.Run(tc.name, func(t *testing.T) {
			live, updated := read(t, int64(100+i)), read(t, int64(1+i))
			require.NotNil(t, updated.MemoType)
			assert.Equal(t, int16(tc.memo.Type), *updated.MemoType)
			assert.Equal(t, tc.wantNull, updated.MemoNull)
			assert.Equal(t, live, updated, "stored as the live insert stores it")
		})
	}
	t.Run("rows_outside_the_batch_range_are_untouched", func(t *testing.T) {
		for _, toID := range []int64{10, 11, 12} {
			row := read(t, toID)
			assert.Nil(t, row.MemoType, "row %d", toID)
			assert.True(t, row.MemoNull, "row %d", toID)
		}
	})
}

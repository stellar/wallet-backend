package data

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/stellar/wallet-backend/internal/db"
	"github.com/stellar/wallet-backend/internal/indexer/types"
	"github.com/stellar/wallet-backend/internal/metrics"
	"github.com/stellar/wallet-backend/internal/utils"
)

type TransactionModel struct {
	DB      *pgxpool.Pool
	Metrics *metrics.DBMetrics
}

// GetByHash returns the transaction with the given hash, or nil when no committed transaction has
// it. The hash goes through transaction_hashes to find the close times of its candidate rows,
// then reads transactions within that one second, so the read is planned and run on one chunk
// of transactions instead of every chunk (see transactionInSecondQuery).
func (m *TransactionModel) GetByHash(ctx context.Context, hash string, columns string) (*types.Transaction, error) {
	bucket, prefix, hashBytes, err := hashLookupArgs(hash)
	if err != nil {
		return nil, fmt.Errorf("getting transaction %s: %w", hash, err)
	}
	columns = prepareColumnsWithID(columns, types.Transaction{}, "t", "to_id", "ledger_created_at")

	start := time.Now()
	defer func() {
		m.Metrics.QueryDuration.WithLabelValues("GetByHash", "transactions").Observe(time.Since(start).Seconds())
		m.Metrics.QueriesTotal.WithLabelValues("GetByHash", "transactions").Inc()
	}()
	closeTimes, err := lookupCloseTimes(ctx, m.DB, bucket, prefix)
	if err != nil {
		m.Metrics.QueryErrors.WithLabelValues("GetByHash", "transactions", utils.GetDBErrorType(err)).Inc()
		return nil, fmt.Errorf("getting transaction %s: %w", hash, err)
	}
	for _, closeTime := range closeTimes {
		transaction, err := db.QueryOne[types.Transaction](ctx, m.DB, transactionInSecondQuery(columns, closeTime), hashBytes)
		if errors.Is(err, pgx.ErrNoRows) {
			continue // a different hash shares the prefix
		}
		if err != nil {
			m.Metrics.QueryErrors.WithLabelValues("GetByHash", "transactions", utils.GetDBErrorType(err)).Inc()
			return nil, fmt.Errorf("getting transaction %s: %w", hash, err)
		}
		return &transaction, nil
	}
	return nil, nil
}

// MemoFilter selects transactions whose stored memo equals exactly (Type, Value); see
// utils.EncodeMemo for the storage form.
type MemoFilter struct {
	Type  int16
	Value []byte
}

// BatchGetByAccountAddress gets the transactions that are associated with a single account address.
// Uses a MATERIALIZED CTE + LATERAL join pattern to allow TimescaleDB ChunkAppend optimization
// on the transactions_accounts hypertable by ordering on ledger_created_at first.
//
// With a memo filter the shape changes: the memo lives on transactions, which the CTE never
// reads, so a LIMIT inside the CTE would under-fill pages. The CTE is then NOT MATERIALIZED and
// unlimited, the memo predicates sit in the LATERAL probe, and the LIMIT moves to the outer
// query. The outer query orders by the CTE's own columns, so no Sort sits between the join
// and the LIMIT: the probes run in the CTE's order and stop at a full page. Without a page
// cursor the CTE reads the account's history in order from the primary key; with one, the
// planner may instead collect the account's rows past the cursor and sort them before the
// first probe. An account with a long history and few matching memos walks the whole history
// inside the time range; there is no memo index, and since/until is the bound.
func (m *TransactionModel) BatchGetByAccountAddress(ctx context.Context, accountAddress string, columns string, limit *int32, cursor *types.CompositeCursor, orderBy SortOrder, timeRange *TimeRange, memo *MemoFilter) ([]*types.TransactionWithCursor, error) {
	query, args := buildAccountTransactionsQuery(accountAddress, columns, limit, cursor, orderBy, timeRange, memo)

	start := time.Now()
	transactions, err := db.QueryManyPtrs[types.TransactionWithCursor](ctx, m.DB, query, args...)
	duration := time.Since(start).Seconds()
	m.Metrics.QueryDuration.WithLabelValues("BatchGetByAccountAddress", "transactions").Observe(duration)
	m.Metrics.QueriesTotal.WithLabelValues("BatchGetByAccountAddress", "transactions").Inc()
	if err != nil {
		m.Metrics.QueryErrors.WithLabelValues("BatchGetByAccountAddress", "transactions", utils.GetDBErrorType(err)).Inc()
		return nil, fmt.Errorf("getting transactions by account address: %w", err)
	}
	return transactions, nil
}

// buildAccountTransactionsQuery returns the SQL and arguments BatchGetByAccountAddress runs.
func buildAccountTransactionsQuery(accountAddress string, columns string, limit *int32, cursor *types.CompositeCursor, orderBy SortOrder, timeRange *TimeRange, memo *MemoFilter) (string, []interface{}) {
	// ledger_created_at is always selected even when unrequested: it is the hypertable partition
	// column, and the AccountTransactionEdge operations/stateChanges resolvers read it from the
	// transaction node to pin the partition for chunk exclusion. Without it the node carries a zero
	// time and those nested lists return empty.
	columns = prepareColumnsWithID(columns, types.Transaction{}, "t", "to_id", "ledger_created_at")

	var queryBuilder strings.Builder
	args := []interface{}{types.AddressBytea(accountAddress)}
	argIndex := 2

	// MATERIALIZED CTE scans transactions_accounts with ledger_created_at leading the ORDER BY,
	// enabling TimescaleDB ChunkAppend on the hypertable.
	materialization := "MATERIALIZED"
	if memo != nil {
		materialization = "NOT MATERIALIZED"
	}
	fmt.Fprintf(&queryBuilder, `
		WITH account_txns AS %s (
			SELECT tx_to_id, ledger_created_at
			FROM transactions_accounts
			WHERE account_id = $1`, materialization)

	// Hide rows above the committed cursor. Applied inside the CTE so the bound reaches
	// the transactions_accounts scan, where it prunes chunks, rather than filtering after
	// the LATERAL probe.
	appendIngestCursorBound(&queryBuilder, "tx_to_id")

	// Time range filter: enables TimescaleDB chunk pruning at the earliest query stage
	args, argIndex = appendTimeRangeConditions(&queryBuilder, "ledger_created_at", timeRange, args, argIndex)

	// Decomposed cursor pagination: expands ROW() tuple comparison into OR clauses so
	// TimescaleDB ColumnarScan can push filters into vectorized batch processing.
	if cursor != nil {
		clause, cursorArgs, nextIdx := buildDecomposedCursorCondition([]CursorColumn{
			{Name: "ledger_created_at", Value: cursor.LedgerCreatedAt},
			{Name: "tx_to_id", Value: cursor.ID},
		}, orderBy, argIndex)
		queryBuilder.WriteString("\n\t\t\tAND " + clause)
		args = append(args, cursorArgs...)
		argIndex = nextIdx
	}

	if orderBy == DESC {
		queryBuilder.WriteString(`
			ORDER BY ledger_created_at DESC, tx_to_id DESC`)
	} else {
		queryBuilder.WriteString(`
			ORDER BY ledger_created_at ASC, tx_to_id ASC`)
	}

	if limit != nil && memo == nil {
		fmt.Fprintf(&queryBuilder, ` LIMIT $%d`, argIndex)
		args = append(args, *limit)
		argIndex++
	}

	memoPredicate := ""
	if memo != nil {
		memoPredicate = fmt.Sprintf(` AND t.memo_type = $%d AND t.memo = $%d`, argIndex, argIndex+1)
		args = append(args, memo.Type, memo.Value)
		argIndex += 2
	}

	// Close CTE and LATERAL join to fetch full transaction rows. The LIMIT 1 in the lateral
	// is load-bearing: the complete primary key (to_id, ledger_created_at) is pinned, so at
	// most one row can match, and a subquery containing LIMIT cannot be flattened into a
	// join — the planner must keep this a per-row PK probe. Flattened, it could scan
	// transactions (which has no segmentby column) and hash-join, which on compressed
	// chunks means decompressing whole-network data instead of one batch per probe.
	fmt.Fprintf(&queryBuilder, `
		)
		SELECT %s, t.ledger_created_at as cursor_ledger_created_at, t.to_id as cursor_id
		FROM account_txns ta
		LEFT JOIN LATERAL (SELECT * FROM transactions t WHERE t.to_id = ta.tx_to_id AND t.ledger_created_at = ta.ledger_created_at%s LIMIT 1) t ON true
		WHERE t.to_id IS NOT NULL`, columns, memoPredicate)

	// Order by the driving rows' keys, which equal the joined row's. The CTE scan already
	// yields them in this order, so the planner needs no Sort above the join and a LIMIT
	// here stops the walk at a full page.
	if orderBy == DESC {
		queryBuilder.WriteString(`
		ORDER BY ta.ledger_created_at DESC, ta.tx_to_id DESC`)
	} else {
		queryBuilder.WriteString(`
		ORDER BY ta.ledger_created_at ASC, ta.tx_to_id ASC`)
	}

	if limit != nil && memo != nil {
		fmt.Fprintf(&queryBuilder, ` LIMIT $%d`, argIndex)
		args = append(args, *limit)
	}

	query := queryBuilder.String()

	// For backward pagination, wrap query to reverse the final order
	if orderBy == DESC {
		query = fmt.Sprintf(`SELECT * FROM (%s) AS transactions ORDER BY transactions.cursor_ledger_created_at ASC, transactions.cursor_id ASC`, query)
	}

	return query, args
}

// BatchGetByOperationIDs gets the transactions that are associated with the given operation IDs.
//
// Uses TOID bit masking to derive tx_to_id from operation ID:
//
//	tx_to_id = operation_id &^ 0xFFF
//
// This works because TOID encodes (ledger, tx_order, op_index) where:
//   - Lower 12 bits = operation index (1-4095, or 0 for transaction itself)
//   - Clearing these bits yields the transaction's to_id
//
// Callers supply each operation's ledger_created_at (an operation shares its transaction's
// ledger), so the LATERAL matches the complete transactions primary key (to_id, ledger_created_at)
// and runs as one per-key probe with runtime chunk exclusion. The LIMIT 1 keeps the planner from
// flattening the subquery into a join that decompresses the whole hypertable (see
// BatchGetByStateChangeIDs).
//
// The probe reads transactions only and does not check that the operation row exists. Callers
// pass the IDs of operations they already loaded.
//
// See SEP-35: https://github.com/stellar/stellar-protocol/blob/master/ecosystem/sep-0035.md
func (m *TransactionModel) BatchGetByOperationIDs(ctx context.Context, operationIDs []int64, ledgerCreatedAts []time.Time, columns string) ([]*types.TransactionWithOperationID, error) {
	if len(operationIDs) != len(ledgerCreatedAts) {
		return nil, fmt.Errorf("operationIDs and ledgerCreatedAts must be parallel arrays of equal length, got %d and %d", len(operationIDs), len(ledgerCreatedAts))
	}
	columns = prepareColumnsWithID(columns, types.Transaction{}, "t", "to_id", "ledger_created_at")
	query := fmt.Sprintf(`
		SELECT %s, k.operation_id
		FROM UNNEST($1::bigint[], $2::timestamptz[]) AS k(operation_id, ledger_created_at)
		CROSS JOIN LATERAL (
			SELECT %s FROM transactions t
			WHERE t.to_id = (k.operation_id & (~x'FFF'::bigint)) AND t.ledger_created_at = k.ledger_created_at
			LIMIT 1
		) t`, columns, columns)
	start := time.Now()
	// QueryManyPtrs uses RowToAddrOfStructByNameLax: struct may have more fields than selected columns (dynamic `columns` param)
	transactions, err := db.QueryManyPtrs[types.TransactionWithOperationID](ctx, m.DB, query, operationIDs, ledgerCreatedAts)
	duration := time.Since(start).Seconds()
	m.Metrics.QueryDuration.WithLabelValues("BatchGetByOperationIDs", "transactions").Observe(duration)
	m.Metrics.BatchSize.WithLabelValues("BatchGetByOperationIDs", "transactions").Observe(float64(len(operationIDs)))
	m.Metrics.QueriesTotal.WithLabelValues("BatchGetByOperationIDs", "transactions").Inc()
	if err != nil {
		m.Metrics.QueryErrors.WithLabelValues("BatchGetByOperationIDs", "transactions", utils.GetDBErrorType(err)).Inc()
		return nil, fmt.Errorf("getting transactions by operation IDs: %w", err)
	}
	return transactions, nil
}

// BatchGetByStateChangeIDs gets the transactions that are associated with the given state changes.
// The state-change key triple's to_id already identifies the parent transaction (to_id is the PK
// prefix of state_changes), so this probes transactions directly instead of joining through
// state_changes. Callers supply each key's parent ledger_created_at (the state change's ledger
// time, same ledger as its transaction) so the LATERAL can pin the complete transactions primary
// key (to_id, ledger_created_at). The LATERAL LIMIT 1 is load-bearing: a subquery containing LIMIT
// cannot be flattened into a join, so the planner must run this as one per-key PK probe (see
// BatchGetByAccountAddress) instead of decompressing the whole hypertable to hash-join a full
// IN-list of (to_id, operation_id, state_change_id) tuples.
func (m *TransactionModel) BatchGetByStateChangeIDs(ctx context.Context, scToIDs []int64, scOpIDs []int64, scOrders []int64, ledgerCreatedAts []time.Time, columns string) ([]*types.TransactionWithStateChangeID, error) {
	if len(scToIDs) != len(ledgerCreatedAts) {
		return nil, fmt.Errorf("scToIDs and ledgerCreatedAts must be parallel arrays of equal length, got %d and %d", len(scToIDs), len(ledgerCreatedAts))
	}
	columns = prepareColumnsWithID(columns, types.Transaction{}, "t", "to_id", "ledger_created_at")

	query := fmt.Sprintf(`
		SELECT %s, CONCAT(k.to_id, '-', k.operation_id, '-', k.state_change_id) AS state_change_id
		FROM UNNEST($1::bigint[], $2::bigint[], $3::bigint[], $4::timestamptz[]) AS k(to_id, operation_id, state_change_id, ledger_created_at)
		CROSS JOIN LATERAL (
			SELECT %s FROM transactions t
			WHERE t.to_id = k.to_id AND t.ledger_created_at = k.ledger_created_at
			LIMIT 1
		) t
	`, columns, columns)

	start := time.Now()
	transactions, err := db.QueryManyPtrs[types.TransactionWithStateChangeID](ctx, m.DB, query, scToIDs, scOpIDs, scOrders, ledgerCreatedAts)
	duration := time.Since(start).Seconds()
	m.Metrics.QueryDuration.WithLabelValues("BatchGetByStateChangeIDs", "transactions").Observe(duration)
	m.Metrics.BatchSize.WithLabelValues("BatchGetByStateChangeIDs", "transactions").Observe(float64(len(scOrders)))
	m.Metrics.QueriesTotal.WithLabelValues("BatchGetByStateChangeIDs", "transactions").Inc()
	if err != nil {
		m.Metrics.QueryErrors.WithLabelValues("BatchGetByStateChangeIDs", "transactions", utils.GetDBErrorType(err)).Inc()
		return nil, fmt.Errorf("getting transactions by state change IDs: %w", err)
	}
	return transactions, nil
}

// BatchCopy inserts transactions using pgx's binary COPY protocol: it materializes every
// row up front with BuildTransactionCopyRows, then streams them with CopyRows.
// Uses pgx.Tx for binary format which is faster than lib/pq's text format.
// The transactions_accounts links are written separately by BatchCopyAccounts,
// so the two tables can stream on independent connections.
//
// IMPORTANT: BatchCopy will FAIL if any duplicate records exist. The PostgreSQL COPY
// protocol does not support conflict handling. Callers must ensure no duplicates exist
// before calling this method, or handle the unique constraint violation error appropriately.
func (m *TransactionModel) BatchCopy(
	ctx context.Context,
	pgxTx pgx.Tx,
	txs []*types.Transaction,
) (int, error) {
	rows, err := BuildTransactionCopyRows(nil, txs)
	if err != nil {
		return 0, fmt.Errorf("building transactions COPY rows: %w", err)
	}
	copyCount, err := m.CopyRows(ctx, pgxTx, rows)
	if err != nil {
		return 0, err
	}
	return int(copyCount), nil
}

// transactionCopyColumns is the transactions COPY column order. Its order is the tuple
// order BuildTransactionCopyRows appends below — the two must be read together.
var transactionCopyColumns = []string{"hash", "to_id", "fee_charged", "result_code", "ledger_number", "ledger_created_at", "is_fee_bump", "memo_type", "memo"}

// BuildTransactionCopyRows appends one transactionCopyColumns-shaped tuple per
// transaction to rows and returns the extended slice, so callers can reuse one backing
// array across batches. Values are native pgtype types for the binary COPY protocol
// (see https://github.com/jackc/pgx/issues/763).
func BuildTransactionCopyRows(rows [][]any, txs []*types.Transaction) ([][]any, error) {
	for _, tx := range txs {
		hashBytes, err := tx.Hash.Value()
		if err != nil {
			return nil, fmt.Errorf("converting hash %s to bytes: %w", tx.Hash, err)
		}
		rows = append(rows, []any{
			hashBytes,
			pgtype.Int8{Int64: tx.ToID, Valid: true},
			pgtype.Int8{Int64: tx.FeeCharged, Valid: true},
			pgtype.Text{String: tx.ResultCode, Valid: true},
			pgtype.Int4{Int32: int32(tx.LedgerNumber), Valid: true},
			pgtype.Timestamptz{Time: tx.LedgerCreatedAt, Valid: true},
			pgtype.Bool{Bool: tx.IsFeeBump, Valid: true},
			memoTypeValue(tx.MemoType),
			tx.Memo,
		})
	}
	return rows, nil
}

// CopyRows streams pre-built transactions tuples (see BuildTransactionCopyRows) with pgx's
// binary COPY protocol and returns the number of rows the server accepted. It carries the
// same duplicate-failure semantics as BatchCopy.
func (m *TransactionModel) CopyRows(ctx context.Context, pgxTx pgx.Tx, rows [][]any) (int64, error) {
	if len(rows) == 0 {
		return 0, nil
	}

	start := time.Now()
	copyCount, err := pgxTx.CopyFrom(ctx, pgx.Identifier{"transactions"}, transactionCopyColumns, pgx.CopyFromRows(rows))
	duration := time.Since(start).Seconds()
	m.Metrics.QueryDuration.WithLabelValues("BatchCopy", "transactions").Observe(duration)
	m.Metrics.BatchSize.WithLabelValues("BatchCopy", "transactions").Observe(float64(len(rows)))
	m.Metrics.QueriesTotal.WithLabelValues("BatchCopy", "transactions").Inc()
	if err != nil {
		m.Metrics.QueryErrors.WithLabelValues("BatchCopy", "transactions", utils.GetDBErrorType(err)).Inc()
		return 0, fmt.Errorf("pgx CopyFrom transactions: %w", err)
	}
	if int(copyCount) != len(rows) {
		m.Metrics.QueryErrors.WithLabelValues("BatchCopy", "transactions", "row_count_mismatch").Inc()
		return 0, fmt.Errorf("expected %d rows copied, got %d", len(rows), copyCount)
	}

	return copyCount, nil
}

// memoTypeValue renders the nullable memo_type column for COPY.
func memoTypeValue(memoType *int16) pgtype.Int2 {
	if memoType == nil {
		return pgtype.Int2{}
	}
	return pgtype.Int2{Int16: *memoType, Valid: true}
}

// BatchCopyAccounts inserts the transactions_accounts links using pgx's binary
// COPY protocol. txs supplies each transaction's ledger_created_at, the link
// table's partition column; the two arguments come from the same buffer and
// are read only.
//
// IMPORTANT: like BatchCopy, this FAILS on duplicates — COPY has no conflict
// handling.
func (m *TransactionModel) BatchCopyAccounts(
	ctx context.Context,
	pgxTx pgx.Tx,
	txs []*types.Transaction,
	stellarAddressesByToID map[int64]map[string]struct{},
) error {
	return batchCopyAccounts(ctx, pgxTx, m.Metrics, "transactions_accounts", "tx_to_id", txs,
		func(tx *types.Transaction) (int64, time.Time) { return tx.ToID, tx.LedgerCreatedAt },
		stellarAddressesByToID)
}

// TransactionMemo is one row's memo for BatchUpdateMemo.
type TransactionMemo struct {
	ToID            int64
	LedgerCreatedAt time.Time
	MemoType        int16
	Memo            []byte
}

// BatchUpdateMemo sets memo_type/memo on existing rows by to_id. The rows may live in
// compressed chunks: TimescaleDB decompresses only the batches the UPDATE touches. The
// partition-column bounds prune chunks whether compressed or not, which needs a plan
// built from their values. The data migration runner sets up dbTx for both: it lifts the
// per-transaction decompression limit and rules out a cached generic plan.
func (m *TransactionModel) BatchUpdateMemo(ctx context.Context, dbTx pgx.Tx, rows []TransactionMemo) error {
	if len(rows) == 0 {
		return nil
	}
	toIDs := make([]int64, len(rows))
	memoTypes := make([]int16, len(rows))
	memos := make([][]byte, len(rows))
	from, to := rows[0].LedgerCreatedAt, rows[0].LedgerCreatedAt
	for i, r := range rows {
		toIDs[i], memoTypes[i], memos[i] = r.ToID, r.MemoType, r.Memo
		if r.LedgerCreatedAt.Before(from) {
			from = r.LedgerCreatedAt
		}
		if r.LedgerCreatedAt.After(to) {
			to = r.LedgerCreatedAt
		}
	}

	// The memo values come from a join with the listed rows. A chunk that a run is
	// unpacking has statistics that say the next time range is empty, and the planner may
	// then pick a nested loop that compares every row of the range with every listed row,
	// which does not finish on a day of mainnet transactions. So nested loops are off for
	// this statement, and the to_id filter lets the hash join read transactions through
	// its primary key instead of scanning the unpacked chunk.
	const query = `
		UPDATE transactions t SET memo_type = v.memo_type, memo = v.memo
		FROM unnest($1::bigint[], $2::smallint[], $3::bytea[]) AS v(to_id, memo_type, memo)
		WHERE t.to_id = v.to_id AND t.to_id = ANY($1::bigint[]) AND t.ledger_created_at BETWEEN $4 AND $5
	`
	start := time.Now()
	err := func() error {
		if _, execErr := dbTx.Exec(ctx, "SET LOCAL enable_nestloop = off"); execErr != nil {
			return fmt.Errorf("turning nested loops off: %w", execErr)
		}
		if _, execErr := dbTx.Exec(ctx, query, toIDs, memoTypes, memos, from, to); execErr != nil {
			return fmt.Errorf("updating memos: %w", execErr)
		}
		if _, execErr := dbTx.Exec(ctx, "SET LOCAL enable_nestloop TO DEFAULT"); execErr != nil {
			return fmt.Errorf("turning nested loops back on: %w", execErr)
		}
		return nil
	}()
	m.Metrics.QueryDuration.WithLabelValues("BatchUpdateMemo", "transactions").Observe(time.Since(start).Seconds())
	m.Metrics.BatchSize.WithLabelValues("BatchUpdateMemo", "transactions").Observe(float64(len(rows)))
	m.Metrics.QueriesTotal.WithLabelValues("BatchUpdateMemo", "transactions").Inc()
	if err != nil {
		m.Metrics.QueryErrors.WithLabelValues("BatchUpdateMemo", "transactions", utils.GetDBErrorType(err)).Inc()
		return err
	}
	return nil
}

// CopyAccountRows streams pre-built transactions_accounts tuples (see
// BuildAccountLinkCopyRows) and returns the number of rows the server accepted.
func (m *TransactionModel) CopyAccountRows(ctx context.Context, pgxTx pgx.Tx, rows [][]any) (int64, error) {
	return CopyAccountLinkRows(ctx, pgxTx, m.Metrics, "transactions_accounts", "tx_to_id", rows)
}

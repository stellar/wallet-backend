package services

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/stellar/wallet-backend/internal/data"
	"github.com/stellar/wallet-backend/internal/datamigrations"
	"github.com/stellar/wallet-backend/internal/db"
	"github.com/stellar/wallet-backend/internal/db/dbtest"
	"github.com/stellar/wallet-backend/internal/indexer"
	"github.com/stellar/wallet-backend/internal/indexer/types"
	"github.com/stellar/wallet-backend/internal/metrics"
)

// Test_startLiveIngestion_ReleasesAdvisoryLockWhenContextCancelledMidStartup
// guards against ING-02: the advisory lock release used to run on the same
// (loop) context that PrepareRange/GetLedger use, so a shutdown signal
// arriving between lock acquisition and the ingest loop starting would cancel
// that context before the deferred release ran, and pgx refuses to execute a
// query on an already-cancelled context — silently leaking the lock.
//
// PrepareRange is used as the trigger point because it runs after the lock is
// acquired but before the ingest loop starts, standing in for a SIGTERM
// arriving during that narrow startup window.
func Test_startLiveIngestion_ReleasesAdvisoryLockWhenContextCancelledMidStartup(t *testing.T) {
	dbt := dbtest.Open(t)
	defer dbt.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pool, err := db.OpenDBConnectionPool(ctx, dbt.DSN)
	require.NoError(t, err)
	defer pool.Close()

	setupDBCursors(t, ctx, pool, 50, 40)

	m := metrics.NewMetrics(prometheus.NewRegistry())
	models, err := data.NewModels(pool, m.DB)
	require.NoError(t, err)

	mockBackend := &LedgerBackendMock{}
	mockBackend.On("PrepareRange", mock.Anything, mock.Anything).
		Run(func(mock.Arguments) { cancel() }).
		Return(nil)

	// Production always wires a checkpoint service, so provide one.
	checkpointMock := NewCheckpointServiceMock(t)

	const testPassphrase = "advisory-lock-release-test"
	svc, err := NewIngestService(IngestServiceConfig{
		IngestionMode:     IngestionModeLive,
		Models:            models,
		RPCService:        &RPCServiceMock{},
		LedgerBackend:     mockBackend,
		CheckpointService: checkpointMock,
		Metrics:           m,
		NetworkPassphrase: testPassphrase,
		Archive:           &HistoryArchiveMock{},
	})
	require.NoError(t, err)

	err = svc.Run(ctx, 0, 0)
	require.Error(t, err, "run should surface the context cancellation")

	// Verify the lock was released using a second, independent pool: Postgres
	// advisory locks are reentrant within the same session, so checking with
	// the same connection that held the lock would pass even if the release
	// silently failed.
	verifyCtx := context.Background()
	pool2, err := db.OpenDBConnectionPool(verifyCtx, dbt.DSN)
	require.NoError(t, err)
	defer pool2.Close()

	acquired, err := db.AcquireAdvisoryLock(verifyCtx, pool2, generateAdvisoryLockID(testPassphrase))
	require.NoError(t, err)
	assert.True(t, acquired, "advisory lock should have been released during shutdown despite the cancelled context")
}

// Test_startLiveIngestion_RecordsDataMigrationBoundary checks that a start on an existing
// database records every data migration as pending with the boundary latest+1, and that a
// later start leaves that boundary alone. Each start stops at PrepareRange, which runs
// after the boundary is recorded.
func Test_startLiveIngestion_RecordsDataMigrationBoundary(t *testing.T) {
	dbt := dbtest.Open(t)
	defer dbt.Close()
	ctx := context.Background()

	pool, err := db.OpenDBConnectionPool(ctx, dbt.DSN)
	require.NoError(t, err)
	defer pool.Close()

	m := metrics.NewMetrics(prometheus.NewRegistry())
	models, err := data.NewModels(pool, m.DB)
	require.NoError(t, err)

	start := func(t *testing.T) {
		t.Helper()
		mockBackend := &LedgerBackendMock{}
		mockBackend.On("PrepareRange", mock.Anything, mock.Anything).Return(errors.New("stop after startup"))
		svc, err := NewIngestService(IngestServiceConfig{
			IngestionMode:     IngestionModeLive,
			Models:            models,
			RPCService:        &RPCServiceMock{},
			LedgerBackend:     mockBackend,
			CheckpointService: NewCheckpointServiceMock(t),
			Metrics:           metrics.NewMetrics(prometheus.NewRegistry()),
			NetworkPassphrase: "data-migration-boundary-test",
			Archive:           &HistoryArchiveMock{},
		})
		require.NoError(t, err)
		require.ErrorContains(t, svc.Run(ctx, 0, 0), "stop after startup")
	}
	assertBoundary := func(t *testing.T, boundary uint32) {
		t.Helper()
		for _, migration := range datamigrations.All {
			row, err := models.DataMigrations.Get(ctx, migration.Name())
			require.NoError(t, err)
			require.NotNil(t, row, migration.Name())
			assert.Equal(t, data.DataMigrationPending, row.Status)
			assert.Equal(t, boundary, row.BoundaryLedger)
			assert.Equal(t, boundary, row.CursorLedger)
			assert.Nil(t, row.FinishedAt)
		}
	}

	setupDBCursors(t, ctx, pool, 50, 40)
	start(t)
	assertBoundary(t, 51)

	// Ingestion has moved on; the boundary stays where the first start put it.
	setupDBCursors(t, ctx, pool, 80, 40)
	start(t)
	assertBoundary(t, 51)
}

// Test_isPermanentPersistError covers ING-06's classifier: SQLSTATE class 22/23/42 (and the
// ErrCursorGuardFailed / ErrCASCursorMissing cursor sentinels and the ErrRowEncoding
// COPY-encoding sentinel) must fail an ingestion attempt
// immediately instead of burning the full 5-attempt retry ladder; every other error (including
// no PgError at all) must still retry, same as before this classifier existed.
func Test_isPermanentPersistError(t *testing.T) {
	pgErrWithCode := func(code string) error {
		return &pgconn.PgError{Code: code, Message: "boom"}
	}

	testCases := []struct {
		name          string
		err           error
		wantPermanent bool
	}{
		{name: "nil_error", err: nil, wantPermanent: false},
		{name: "plain_error_no_pgerror", err: errors.New("db connection failed"), wantPermanent: false},
		{name: "data_exception_22001_string_data_right_truncation", err: pgErrWithCode("22001"), wantPermanent: true},
		{name: "integrity_constraint_23505_unique_violation", err: pgErrWithCode("23505"), wantPermanent: true},
		{name: "integrity_constraint_23503_foreign_key_violation", err: pgErrWithCode("23503"), wantPermanent: true},
		{name: "syntax_or_access_rule_42501_insufficient_privilege", err: pgErrWithCode("42501"), wantPermanent: true},
		{name: "syntax_or_access_rule_42P01_undefined_table", err: pgErrWithCode("42P01"), wantPermanent: true},
		{name: "serialization_failure_40001_is_transient", err: pgErrWithCode("40001"), wantPermanent: false},
		{name: "deadlock_detected_40P01_is_transient", err: pgErrWithCode("40P01"), wantPermanent: false},
		{name: "connection_exception_08006_is_transient", err: pgErrWithCode("08006"), wantPermanent: false},
		{name: "admin_shutdown_57P01_is_transient_cnpg_failover", err: pgErrWithCode("57P01"), wantPermanent: false},
		{name: "crash_shutdown_57P02_is_transient_cnpg_failover", err: pgErrWithCode("57P02"), wantPermanent: false},
		{name: "cannot_connect_now_57P03_is_transient_cnpg_failover", err: pgErrWithCode("57P03"), wantPermanent: false},
		{name: "unknown_sqlstate_defaults_to_transient", err: pgErrWithCode("99999"), wantPermanent: false},
		{
			name:          "wrapped_pgerror_still_classified_via_errors_As",
			err:           fmt.Errorf("persisting ledger data for ledger 100: running atomic function in RunInTransaction: %w", pgErrWithCode("23505")),
			wantPermanent: true,
		},
		{name: "cursor_guard_failed_is_permanent", err: data.ErrCursorGuardFailed, wantPermanent: true},
		{
			name:          "wrapped_cursor_guard_failed_is_permanent",
			err:           fmt.Errorf("updating cursor for ledger 100: %w", data.ErrCursorGuardFailed),
			wantPermanent: true,
		},
		{name: "cas_cursor_missing_is_permanent", err: data.ErrCASCursorMissing, wantPermanent: true},
		{
			name:          "wrapped_cas_cursor_missing_is_permanent",
			err:           fmt.Errorf("persisting ledger data for ledger 100: comparing and swapping protocol cursor blend: %w", data.ErrCASCursorMissing),
			wantPermanent: true,
		},
		{name: "row_encoding_is_permanent", err: data.ErrRowEncoding, wantPermanent: true},
		{
			name:          "wrapped_row_encoding_is_permanent",
			err:           fmt.Errorf("pgx CopyFrom state_changes: %w", fmt.Errorf("%w: state change 0: bad", data.ErrRowEncoding)),
			wantPermanent: true,
		},
		{
			// A COPY abort surfaces as SQLSTATE 57014 and stays retryable; encode
			// failures are caught client-side before the COPY starts.
			name:          "query_canceled_57014_is_transient",
			err:           pgErrWithCode("57014"),
			wantPermanent: false,
		},
		{name: "partial_persist_is_permanent", err: ErrPartialPersist, wantPermanent: true},
		{
			name:          "wrapped_partial_persist_is_permanent",
			err:           fmt.Errorf("committing operations for ledger 100: %w: connection reset", ErrPartialPersist),
			wantPermanent: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.wantPermanent, isPermanentPersistError(tc.err))
		})
	}
}

// Test_concatCopyRows pins the batch-level COPY input: one COPY per table per
// batch means the rows must arrive in item order, which is ascending ledger
// order, so the concatenation keeps the ledger-monotonic key order the
// sequential per-ledger COPYs had.
func Test_concatCopyRows(t *testing.T) {
	// Distinct valid hashes: the transactions COPY row carries the decoded hash.
	hashes := []string{
		"e76b7b0133690fbfb2de8fa9ca2273cb4f2e29447e0cf0e14a5f82d0daa48760",
		"a76b7b0133690fbfb2de8fa9ca2273cb4f2e29447e0cf0e14a5f82d0daa48761",
		"b76b7b0133690fbfb2de8fa9ca2273cb4f2e29447e0cf0e14a5f82d0daa48762",
	}
	item := func(seq uint32, toIDs ...int64) processedLedger {
		buffer := indexer.NewIndexerBuffer()
		for i, toID := range toIDs {
			tx := types.Transaction{Hash: types.HashBytea(hashes[i]), ToID: toID, LedgerNumber: seq}
			buffer.PushTransaction(testAddr1, &tx)
		}
		require.NoError(t, buffer.BuildCopyRows())
		return processedLedger{seq: seq, buffer: buffer}
	}
	get := (*indexer.IndexerBuffer).GetTransactionCopyRows

	t.Run("two items concatenate in item order", func(t *testing.T) {
		first, second := item(100, 4096, 4097), item(101, 8192)
		want := make([][]any, 0, 3)
		want = append(want, get(first.buffer)...)
		want = append(want, get(second.buffer)...)

		got := concatCopyRows([]processedLedger{first, second}, get)
		require.Len(t, got, 3)
		assert.Equal(t, want, got)
	})

	t.Run("single item passes the live slice through uncopied", func(t *testing.T) {
		it := item(100, 4096)
		got := concatCopyRows([]processedLedger{it}, get)
		require.Len(t, got, 1)
		assert.Equal(t, reflect.ValueOf(it.buffer.GetTransactionCopyRows()).Pointer(), reflect.ValueOf(got).Pointer())
	})

	t.Run("an item with no rows does not disturb the order", func(t *testing.T) {
		first, empty, last := item(100, 4096), item(101), item(102, 8192)
		require.Empty(t, get(empty.buffer))
		want := make([][]any, 0, 2)
		want = append(want, get(first.buffer)...)
		want = append(want, get(last.buffer)...)

		got := concatCopyRows([]processedLedger{first, empty, last}, get)
		require.Len(t, got, 2)
		assert.Equal(t, want, got)
	})
}

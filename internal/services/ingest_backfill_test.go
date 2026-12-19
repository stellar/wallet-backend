// Tests for progressive recompression watermark logic during historical backfill.
package services

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/alitto/pond/v2"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stellar/go-stellar-sdk/ingest/ledgerbackend"
	"github.com/stellar/go-stellar-sdk/keypair"
	"github.com/stellar/go-stellar-sdk/network"
	"github.com/stellar/go-stellar-sdk/xdr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stellar/wallet-backend/internal/data"
	"github.com/stellar/wallet-backend/internal/datamigrations"
	"github.com/stellar/wallet-backend/internal/db"
	"github.com/stellar/wallet-backend/internal/db/dbtest"
	"github.com/stellar/wallet-backend/internal/indexer"
	"github.com/stellar/wallet-backend/internal/indexer/types"
	"github.com/stellar/wallet-backend/internal/metrics"
	"github.com/stellar/wallet-backend/internal/utils"
)

func Test_ingestService_processBackfillBatchesParallel_queuedCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	pool := pond.NewPool(1)

	firstBatchStarted := make(chan struct{})
	releaseFirstBatch := make(chan struct{})
	release := sync.OnceFunc(func() { close(releaseFirstBatch) })
	defer func() {
		release()
		pool.StopAndWait()
	}()
	firstBatchErr := errors.New("first batch released")

	svc := &ingestService{
		backfillPool: pool,
		ledgerBackendFactory: func(context.Context) (ledgerbackend.LedgerBackend, error) {
			close(firstBatchStarted)
			<-releaseFirstBatch
			return nil, firstBatchErr
		},
	}
	batches := []BackfillBatch{
		{StartLedger: 100, EndLedger: 109},
		{StartLedger: 110, EndLedger: 119},
		{StartLedger: 120, EndLedger: 129},
	}

	type batchRunResult struct {
		results []BackfillResult
		err     error
	}
	resultsCh := make(chan batchRunResult, 1)
	go func() {
		results, err := svc.processBackfillBatchesParallel(ctx, batches, nil)
		resultsCh <- batchRunResult{results: results, err: err}
	}()

	select {
	case <-firstBatchStarted:
	case <-time.After(time.Second):
		t.Fatal("first backfill batch did not start")
	}
	cancel()
	release()

	var runResult batchRunResult
	select {
	case runResult = <-resultsCh:
	case <-time.After(time.Second):
		t.Fatal("backfill batches did not settle after cancellation")
	}

	require.ErrorIs(t, runResult.err, context.Canceled,
		"a cancelled task group must make the bounded backfill incomplete")
	results := runResult.results
	require.Len(t, results, len(batches))
	for i, result := range results {
		assert.Equal(t, batches[i], result.Batch)
	}
	require.ErrorIs(t, results[0].Error, firstBatchErr)
	for _, result := range results[1:] {
		require.ErrorIs(t, result.Error, errBackfillBatchNotStarted,
			"queued batch must be explicitly marked not started")
		require.ErrorIs(t, result.Error, context.Canceled)
	}
	assert.Equal(t, len(batches), analyzeBatchResults(ctx, results),
		"cancelled queued batches must prevent the backfill from reporting success")
}

// newTestRecompressor creates a progressiveRecompressor for testing watermark logic.
// No background goroutine is started; triggerCh is buffered for direct inspection.
func newTestRecompressor(totalBatches int) *progressiveRecompressor {
	return &progressiveRecompressor{
		completed:    make([]bool, totalBatches),
		endTimes:     make([]time.Time, totalBatches),
		watermarkIdx: -1,
		triggerCh:    make(chan time.Time, totalBatches),
	}
}

// drainWindows reads all available safeEnd values from triggerCh without blocking.
func drainWindows(r *progressiveRecompressor) []time.Time {
	var windows []time.Time
	for {
		select {
		case w := <-r.triggerCh:
			windows = append(windows, w)
		default:
			return windows
		}
	}
}

func Test_progressiveRecompressor_MarkDone_sequential(t *testing.T) {
	r := newTestRecompressor(5)
	base := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)

	// Complete batches 0-4 in order
	for i := 0; i < 5; i++ {
		startTime := base.Add(time.Duration(i) * time.Hour)
		endTime := base.Add(time.Duration(i+1) * time.Hour)
		r.MarkDone(i, startTime, endTime, 0)
	}

	windows := drainWindows(r)
	// Each call advances the watermark — expect 5 windows
	require.Len(t, windows, 5)

	// First window: safeEnd = batch 0 endTime
	assert.Equal(t, base.Add(1*time.Hour), windows[0])

	// Second window: safeEnd = batch 1 endTime
	assert.Equal(t, base.Add(2*time.Hour), windows[1])

	// Last window: safeEnd = batch 4 endTime
	assert.Equal(t, base.Add(5*time.Hour), windows[4])

	// Verify globalStart set from batch 0
	assert.Equal(t, base, r.globalStart)
}

func Test_progressiveRecompressor_MarkDone_outOfOrder(t *testing.T) {
	r := newTestRecompressor(5)
	base := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	endTime := func(i int) time.Time { return base.Add(time.Duration(i+1) * time.Hour) }
	startTime := func(i int) time.Time { return base.Add(time.Duration(i) * time.Hour) }

	// Complete batch 2 first — watermark can't advance (batch 0 not done)
	r.MarkDone(2, startTime(2), endTime(2), 0)
	windows := drainWindows(r)
	assert.Empty(t, windows)
	assert.Equal(t, -1, r.watermarkIdx)

	// Complete batch 4 — still no advancement
	r.MarkDone(4, startTime(4), endTime(4), 0)
	windows = drainWindows(r)
	assert.Empty(t, windows)

	// Complete batch 0 — watermark advances to 0 only (batch 1 missing)
	r.MarkDone(0, startTime(0), endTime(0), 0)
	windows = drainWindows(r)
	require.Len(t, windows, 1)
	assert.Equal(t, endTime(0), windows[0])
	assert.Equal(t, 0, r.watermarkIdx)

	// Complete batch 1 — watermark jumps from 0 to 2 (batch 2 was already done)
	r.MarkDone(1, startTime(1), endTime(1), 0)
	windows = drainWindows(r)
	require.Len(t, windows, 1)
	assert.Equal(t, endTime(2), windows[0]) // safeEnd = batch 2's endTime
	assert.Equal(t, 2, r.watermarkIdx)

	// Complete batch 3 — watermark jumps from 2 to 4 (batch 4 was already done)
	r.MarkDone(3, startTime(3), endTime(3), 0)
	windows = drainWindows(r)
	require.Len(t, windows, 1)
	assert.Equal(t, endTime(4), windows[0])
	assert.Equal(t, 4, r.watermarkIdx)
}

func Test_progressiveRecompressor_MarkDone_failedBatchBlocksWatermark(t *testing.T) {
	r := newTestRecompressor(5)
	base := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	endTime := func(i int) time.Time { return base.Add(time.Duration(i+1) * time.Hour) }
	startTime := func(i int) time.Time { return base.Add(time.Duration(i) * time.Hour) }

	// Complete batches 0 and 1
	r.MarkDone(0, startTime(0), endTime(0), 0)
	r.MarkDone(1, startTime(1), endTime(1), 0)
	_ = drainWindows(r) // consume windows

	// Batch 2 fails (never call MarkDone for it)

	// Complete batches 3 and 4
	r.MarkDone(3, startTime(3), endTime(3), 0)
	r.MarkDone(4, startTime(4), endTime(4), 0)

	// No new windows — watermark stuck at 1
	windows := drainWindows(r)
	assert.Empty(t, windows)
	assert.Equal(t, 1, r.watermarkIdx)
}

func Test_progressiveRecompressor_MarkDone_singleBatch(t *testing.T) {
	r := newTestRecompressor(1)
	start := time.Date(2025, 6, 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(2025, 6, 1, 1, 0, 0, 0, time.UTC)

	r.MarkDone(0, start, end, 0)

	windows := drainWindows(r)
	require.Len(t, windows, 1)
	assert.Equal(t, end, windows[0])
	assert.Equal(t, 0, r.watermarkIdx)
	assert.Equal(t, start, r.globalStart)
}

func Test_progressiveRecompressor_MarkDone_globalStartSetFromBatchZero(t *testing.T) {
	r := newTestRecompressor(3)
	base := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)

	// Complete batch 1 first — globalStart should NOT be set
	r.MarkDone(1, base.Add(1*time.Hour), base.Add(2*time.Hour), 0)
	assert.True(t, r.globalStart.IsZero())

	// Complete batch 0 — globalStart should be set to batch 0's startTime
	r.MarkDone(0, base, base.Add(1*time.Hour), 0)
	assert.Equal(t, base, r.globalStart)

	// Complete batch 2 — globalStart unchanged
	r.MarkDone(2, base.Add(2*time.Hour), base.Add(3*time.Hour), 0)
	assert.Equal(t, base, r.globalStart)
}

func Test_progressiveRecompressor_MarkDone_allSimultaneous(t *testing.T) {
	r := newTestRecompressor(4)
	base := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	endTime := func(i int) time.Time { return base.Add(time.Duration(i+1) * time.Hour) }
	startTime := func(i int) time.Time { return base.Add(time.Duration(i) * time.Hour) }

	// Complete all batches in reverse order except batch 0
	r.MarkDone(3, startTime(3), endTime(3), 0)
	r.MarkDone(2, startTime(2), endTime(2), 0)
	r.MarkDone(1, startTime(1), endTime(1), 0)
	windows := drainWindows(r)
	assert.Empty(t, windows) // Nothing yet — batch 0 missing

	// Complete batch 0 — watermark jumps from -1 to 3 in one step
	r.MarkDone(0, startTime(0), endTime(0), 0)
	windows = drainWindows(r)
	require.Len(t, windows, 1)
	assert.Equal(t, endTime(3), windows[0]) // safeEnd = last batch
	assert.Equal(t, 3, r.watermarkIdx)
}

// Test_flushBatchBufferWithRetry_PermanentErrorFailsFast verifies that a buffer the
// database can never accept — here a state change whose signer key does not encode —
// is abandoned on the first attempt instead of consuming the retry budget.
func Test_flushBatchBufferWithRetry_PermanentErrorFailsFast(t *testing.T) {
	dbt := dbtest.Open(t)
	defer dbt.Close()
	ctx := context.Background()

	pool, err := db.OpenDBConnectionPool(ctx, dbt.DSN)
	require.NoError(t, err)
	defer pool.Close()

	appMetrics := metrics.NewMetrics(prometheus.NewRegistry())
	models, err := data.NewModels(pool, appMetrics.DB)
	require.NoError(t, err)

	// flushBatchBufferWithRetry only touches the models and the ingestion metrics when
	// no cursor update is requested, so a struct literal with those two is the whole
	// service surface under test.
	m := &ingestService{models: models, appMetrics: appMetrics}

	now := time.Now()
	account := keypair.MustRandom().Address()
	transaction := &types.Transaction{
		Hash:            "f176b7b0133690fbfb2de8fa9ca2273cb4f2e29447e0cf0e14a5f82d0daa4877",
		ToID:            1,
		FeeCharged:      100,
		ResultCode:      "TransactionResultCodeTxSuccess",
		LedgerNumber:    1,
		LedgerCreatedAt: now,
	}

	buffer := indexer.NewIndexerBuffer()
	buffer.PushStateChange(transaction, nil, types.StateChange{
		ToID:                1,
		StateChangeID:       1,
		StateChangeCategory: types.StateChangeCategorySigner,
		StateChangeReason:   types.StateChangeReasonAdd,
		LedgerCreatedAt:     now,
		LedgerNumber:        1,
		AccountID:           types.AddressBytea(account),
		SignerAccountID:     utils.NullSignerKeyBytea("not-a-strkey"),
	})

	err = m.flushBatchBufferWithRetry(ctx, buffer, nil, nil)

	require.Error(t, err)
	require.ErrorIs(t, err, data.ErrRowEncoding)

	// No retry ran: the retry counters never moved and the permanent-error counter did.
	assert.Equal(t, 0.0, testutil.ToFloat64(
		appMetrics.Ingestion.RetriesTotal.WithLabelValues("batch_flush")))
	assert.Equal(t, 0.0, testutil.ToFloat64(
		appMetrics.Ingestion.RetryExhaustionsTotal.WithLabelValues("batch_flush")))
	assert.Equal(t, 1.0, testutil.ToFloat64(
		appMetrics.Ingestion.ErrorsTotal.WithLabelValues("batch_flush")))
}

func Test_lookupRecompressDue(t *testing.T) {
	assert.False(t, lookupRecompressDue(0))
	assert.False(t, lookupRecompressDue(lookupRecompressRows-1))
	assert.True(t, lookupRecompressDue(lookupRecompressRows))
	assert.True(t, lookupRecompressDue(3*lookupRecompressRows))
}

// Test_progressiveRecompressor_lookupRowsTrigger pins that the lookup threshold alone triggers a
// pass (a zero safeEnd) and that pending rows accumulate across batches whatever their order.
func Test_progressiveRecompressor_lookupRowsTrigger(t *testing.T) {
	r := newTestRecompressor(3)
	base := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)

	r.MarkDone(2, base, base.Add(time.Hour), lookupRecompressRows/2)
	require.Empty(t, drainWindows(r), "batch 2 alone moves neither the watermark nor the threshold")
	assert.Equal(t, lookupRecompressRows/2, r.pendingLookupRows())

	r.MarkDone(1, base, base.Add(time.Hour), lookupRecompressRows/2)
	windows := drainWindows(r)
	require.Len(t, windows, 1)
	assert.True(t, windows[0].IsZero(), "the threshold trigger carries no safe window")
	assert.Equal(t, lookupRecompressRows, r.pendingLookupRows())
}

// A statement_timeout configured on the role or database must not cancel the maintenance call,
// and the pooled connection gets its timeout back afterwards.
func Test_progressiveRecompressor_callLookupMaintenance_ignoresStatementTimeout(t *testing.T) {
	dbt := dbtest.Open(t)
	defer dbt.Close()
	ctx := context.Background()

	cfg, err := pgxpool.ParseConfig(dbt.DSN)
	require.NoError(t, err)
	cfg.MaxConns = 1
	cfg.ConnConfig.RuntimeParams["statement_timeout"] = "1" // 1 ms
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	defer pool.Close()

	_, err = pool.Exec(ctx, "SELECT pg_sleep(0.05)")
	require.Error(t, err, "the pool's own statements are subject to the timeout")

	r := &progressiveRecompressor{pool: pool, ctx: ctx}
	require.NoError(t, r.callLookupMaintenance())

	var timeout string
	require.NoError(t, pool.QueryRow(ctx, "SHOW statement_timeout").Scan(&timeout))
	assert.Equal(t, "1ms", timeout)
}

// backfillHistoryFixture is a backfill-mode ingest service over ledgers [100, 109], below
// the oldest ingested ledger 110. Its one protocol processor has a registered history
// migration whose processor is historyFakeProcessor, and ledger seq has seq%3 contract
// events.
type backfillHistoryFixture struct {
	svc      *ingestService
	models   *data.Models
	pool     *pgxpool.Pool
	name     string
	ledgers  map[uint32]xdr.LedgerCloseMeta
	protocol []historyRow
}

const backfillFrom, backfillTo, backfillOldest uint32 = 100, 109, 110

func newBackfillHistoryFixture(t *testing.T, ctx context.Context) *backfillHistoryFixture {
	t.Helper()
	dbt := dbtest.Open(t)
	t.Cleanup(func() { dbt.Close() })
	pool, err := db.OpenDBConnectionPool(ctx, dbt.DSN)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	m := metrics.NewMetrics(prometheus.NewRegistry())
	models, err := data.NewModels(pool, m.DB)
	require.NoError(t, err)

	protocolID := fmt.Sprintf("HISTTEST%d", historyFixtureProtocols.Add(1))
	datamigrations.RegisterOnRequest(&protocolHistory{
		protocolID: protocolID,
		factory:    func(ProtocolDeps) ProtocolProcessor { return &historyFakeProcessor{} },
	})

	f := &backfillHistoryFixture{models: models, pool: pool, name: ProtocolHistoryMigrationName(protocolID), ledgers: map[uint32]xdr.LedgerCloseMeta{}}
	day := time.Date(2026, time.March, 1, 12, 0, 0, 0, time.UTC)
	for seq := backfillFrom; seq <= backfillTo; seq++ {
		closedAt := day.Add(time.Duration(seq-backfillFrom) * time.Minute)
		f.ledgers[seq] = historyLedger(t, seq, closedAt, int(seq%3))
		for i := 1; i <= int(seq%3); i++ {
			f.protocol = append(f.protocol, protocolRow(seq, int32(i), closedAt))
		}
	}

	setupDBCursors(t, ctx, pool, backfillOldest, backfillOldest)
	_, err = pool.Exec(ctx, `INSERT INTO transactions (hash, to_id, fee_charged, result_code, ledger_number, ledger_created_at)
		VALUES ('anchor_hash', 1, 100, 'TransactionResultCodeTxSuccess', $1, $2)`, backfillOldest, day.Add(time.Hour))
	require.NoError(t, err)

	f.svc, err = NewIngestService(IngestServiceConfig{
		IngestionMode: IngestionModeBackfill,
		Models:        models,
		RPCService:    &RPCServiceMock{},
		LedgerBackend: &LedgerBackendMock{},
		LedgerBackendFactory: func(context.Context) (ledgerbackend.LedgerBackend, error) {
			return &historyLedgerBackend{ledgers: f.ledgers}, nil
		},
		Metrics:            m,
		NetworkPassphrase:  network.TestNetworkPassphrase,
		Archive:            &HistoryArchiveMock{},
		BackfillBatchSize:  int(backfillTo - backfillFrom + 1),
		ProtocolProcessors: []ProtocolProcessor{&testProtocolProcessor{id: protocolID, ingestStore: models.IngestStore}},
	})
	require.NoError(t, err)
	return f
}

// protocolRows returns the state_changes rows in the processor's namespace.
func (f *backfillHistoryFixture) protocolRows(t *testing.T, ctx context.Context) []historyRow {
	t.Helper()
	rows, err := db.QueryMany[historyRow](ctx, f.pool, `
		SELECT to_id, operation_id, state_change_id, ledger_number, amount, ledger_created_at
		FROM state_changes WHERE state_change_id >= $1 AND state_change_id < $2
		ORDER BY to_id, operation_id, state_change_id`,
		types.StateChangeOrdinalBaseSEP41, types.StateChangeOrdinalBaseSEP41+types.StateChangeOrdinalNamespaceWidth)
	require.NoError(t, err)
	for i := range rows {
		rows[i].ClosedAt = rows[i].ClosedAt.UTC()
	}
	return rows
}

// A backfill writes the history rows of the ledgers it ingests for a protocol whose history
// is turned on, and none for a protocol whose history is off.
func Test_startBackfilling_WritesProtocolHistory(t *testing.T) {
	for _, historyOn := range []bool{true, false} {
		t.Run(fmt.Sprintf("history_on=%t", historyOn), func(t *testing.T) {
			ctx := context.Background()
			f := newBackfillHistoryFixture(t, ctx)
			if historyOn {
				require.NoError(t, f.models.DataMigrations.InsertIfMissing(ctx, f.pool, f.name, data.DataMigrationPending, backfillOldest+1))
			}

			require.NoError(t, f.svc.startBackfilling(ctx, backfillFrom, backfillTo))

			oldest, err := f.models.IngestStore.Get(ctx, data.OldestLedgerCursorName)
			require.NoError(t, err)
			assert.Equal(t, backfillFrom, oldest, "the ledgers are ingested")
			if historyOn {
				assert.Equal(t, f.protocol, f.protocolRows(t, ctx))
			} else {
				assert.Empty(t, f.protocolRows(t, ctx))
			}
		})
	}
}

// A backfill does not start while a data migration run holds the lock.
func Test_startBackfilling_RefusedWhileARunHoldsTheLock(t *testing.T) {
	ctx := context.Background()
	f := newBackfillHistoryFixture(t, ctx)
	require.NoError(t, f.models.DataMigrations.InsertIfMissing(ctx, f.pool, f.name, data.DataMigrationPending, backfillOldest+1))
	_, unlock, err := datamigrations.AcquireLock(ctx, f.pool)
	require.NoError(t, err)
	defer unlock()

	err = f.svc.startBackfilling(ctx, backfillFrom, backfillTo)
	require.ErrorIs(t, err, datamigrations.ErrLocked)

	oldest, err := f.models.IngestStore.Get(ctx, data.OldestLedgerCursorName)
	require.NoError(t, err)
	assert.Equal(t, backfillOldest, oldest)
	var transactions int
	require.NoError(t, f.pool.QueryRow(ctx, `SELECT COUNT(*) FROM transactions WHERE ledger_number < $1`, backfillOldest).Scan(&transactions))
	assert.Zero(t, transactions)
	assert.Empty(t, f.protocolRows(t, ctx))
}

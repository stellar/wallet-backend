package services

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stellar/go-stellar-sdk/network"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/stellar/wallet-backend/internal/data"
	"github.com/stellar/wallet-backend/internal/db"
	"github.com/stellar/wallet-backend/internal/db/dbtest"
	"github.com/stellar/wallet-backend/internal/indexer"
	"github.com/stellar/wallet-backend/internal/metrics"
)

const testprotoHistory = "testproto-history"

// newHistoryBoundaryService returns a live ingest service with one testProtocolProcessor
// ("testproto") on a fresh database whose latest ledger is 99 and oldest ledger 10.
func newHistoryBoundaryService(t *testing.T) (context.Context, *ingestService, *data.Models, *pgxpool.Pool, *testProtocolProcessor) {
	t.Helper()
	ctx := context.Background()
	dbt := dbtest.Open(t)
	t.Cleanup(func() { dbt.Close() })
	pool, err := db.OpenDBConnectionPool(ctx, dbt.DSN)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	m := metrics.NewMetrics(prometheus.NewRegistry())
	models, err := data.NewModels(pool, m.DB)
	require.NoError(t, err)

	tokens := NewTokenIngestionServiceMock(t)
	tokens.On("ProcessTrustlineChanges", mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
	tokens.On("ProcessSACBalanceChanges", mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
	tokens.On("ProcessNativeAndPoolChanges", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()

	processor := &testProtocolProcessor{id: "testproto", ingestStore: models.IngestStore}
	svc, err := NewIngestService(IngestServiceConfig{
		IngestionMode:         IngestionModeLive,
		Models:                models,
		RPCService:            &RPCServiceMock{},
		LedgerBackend:         &LedgerBackendMock{},
		TokenIngestionService: tokens,
		Metrics:               m,
		NetworkPassphrase:     network.TestNetworkPassphrase,
		Archive:               &HistoryArchiveMock{},
		ProtocolProcessors:    []ProtocolProcessor{processor},
	})
	require.NoError(t, err)
	setupDBCursors(t, ctx, pool, 99, 10)
	require.NoError(t, svc.snapshotProtocolCursors(ctx))
	return ctx, svc, models, pool, processor
}

// historyWritten returns the last ledger whose history testProtocolProcessor wrote, or 0.
func historyWritten(t *testing.T, ctx context.Context, models *data.Models) uint32 {
	t.Helper()
	v, err := models.IngestStore.Get(ctx, "test_testproto_history_written")
	require.NoError(t, err)
	return v
}

func persistOneLedger(t *testing.T, ctx context.Context, svc *ingestService, processor *testProtocolProcessor, seq uint32) {
	t.Helper()
	processor.processedLedger = seq
	require.NoError(t, svc.persistLedgerData(ctx, oneLedger(seq, indexer.NewIndexerBuffer()), nil))
}

func Test_syncProtocolHistoryBoundaries_NoRowLeavesHistoryOff(t *testing.T) {
	ctx, svc, models, _, processor := newHistoryBoundaryService(t)

	require.NoError(t, svc.syncProtocolHistoryBoundaries(ctx, 100))
	assert.Zero(t, svc.protocolCursors.historyBoundary["testproto"])

	persistOneLedger(t, ctx, svc, processor, 100)
	assert.Zero(t, historyWritten(t, ctx, models))
	row, err := models.DataMigrations.Get(ctx, testprotoHistory)
	require.NoError(t, err)
	assert.Nil(t, row)
}

func Test_syncProtocolHistoryBoundaries_RequestedRowGetsTheNextLedger(t *testing.T) {
	ctx, svc, models, _, processor := newHistoryBoundaryService(t)
	require.NoError(t, models.DataMigrations.Request(ctx, testprotoHistory))

	require.NoError(t, svc.syncProtocolHistoryBoundaries(ctx, 101))
	assert.Equal(t, uint32(101), svc.protocolCursors.historyBoundary["testproto"])
	row, err := models.DataMigrations.Get(ctx, testprotoHistory)
	require.NoError(t, err)
	assert.Equal(t, uint32(101), row.BoundaryLedger)
	assert.Equal(t, uint32(101), row.CursorLedger)
	assert.Equal(t, data.DataMigrationPending, row.Status)

	// Ledger 100 is below the boundary: the data migration writes its history.
	persistOneLedger(t, ctx, svc, processor, 100)
	assert.Zero(t, historyWritten(t, ctx, models))
	persistOneLedger(t, ctx, svc, processor, 101)
	assert.Equal(t, uint32(101), historyWritten(t, ctx, models))
}

func Test_syncProtocolHistoryBoundaries_KeepsASetBoundary(t *testing.T) {
	ctx, svc, models, _, _ := newHistoryBoundaryService(t)
	require.NoError(t, models.DataMigrations.InsertIfMissing(ctx, models.DB, testprotoHistory, data.DataMigrationPending, 50))

	require.NoError(t, svc.syncProtocolHistoryBoundaries(ctx, 101))
	assert.Equal(t, uint32(50), svc.protocolCursors.historyBoundary["testproto"])
	row, err := models.DataMigrations.Get(ctx, testprotoHistory)
	require.NoError(t, err)
	assert.Equal(t, uint32(50), row.BoundaryLedger)
}

// A requested history migration gets its boundary after any batch, whatever its ledger
// numbers, and the boundary is the ledger after the batch's last ledger.
func Test_recordBatchPersisted_BoundaryFollowsTheBatch(t *testing.T) {
	ctx, svc, models, _, _ := newHistoryBoundaryService(t)
	require.NoError(t, models.DataMigrations.Request(ctx, testprotoHistory))

	batch := []processedLedger{
		{seq: 141, buffer: indexer.NewIndexerBuffer()},
		{seq: 142, buffer: indexer.NewIndexerBuffer()},
		{seq: 143, buffer: indexer.NewIndexerBuffer()},
	}
	freeBuffers := make(chan *indexer.IndexerBuffer, len(batch))
	var latest atomic.Uint32
	require.NoError(t, svc.recordBatchPersisted(ctx, batch, 0, 0, freeBuffers, &latest))

	assert.Equal(t, uint32(144), svc.protocolCursors.historyBoundary["testproto"])
	row, err := models.DataMigrations.Get(ctx, testprotoHistory)
	require.NoError(t, err)
	assert.Equal(t, uint32(144), row.BoundaryLedger)
}

// A boundary write that fails is followed by a read of the row, before another batch is
// written: a write that committed is used, a write that did not is tried again after the
// next batch, and a failed read stops live ingestion.
func Test_recordBatchPersisted_BoundaryWriteFails(t *testing.T) {
	writeErr := errors.New("connection lost at commit")
	testCases := []struct {
		name string
		// set replaces the boundary write; it returns writeErr.
		set          func(ctx context.Context, models *data.Models, name string, boundary uint32) error
		wantErr      bool
		wantBoundary uint32
	}{
		{
			name: "committed",
			set: func(ctx context.Context, models *data.Models, name string, boundary uint32) error {
				_, err := models.DataMigrations.SetBoundary(ctx, models.DB, name, boundary)
				require.NoError(t, err)
				return writeErr
			},
			wantBoundary: 100,
		},
		{
			name: "not_written",
			set: func(context.Context, *data.Models, string, uint32) error {
				return writeErr
			},
		},
		{
			name: "read_back_fails",
			set: func(ctx context.Context, models *data.Models, _ string, _ uint32) error {
				_, err := models.DB.Exec(ctx, `ALTER TABLE data_migrations RENAME TO data_migrations_gone`)
				require.NoError(t, err)
				return writeErr
			},
			wantErr: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, svc, models, _, processor := newHistoryBoundaryService(t)
			require.NoError(t, models.DataMigrations.Request(ctx, testprotoHistory))
			original := setHistoryBoundary
			setHistoryBoundary = tc.set
			t.Cleanup(func() { setHistoryBoundary = original })

			batch := []processedLedger{{seq: 99, buffer: indexer.NewIndexerBuffer()}}
			freeBuffers := make(chan *indexer.IndexerBuffer, len(batch))
			var latest atomic.Uint32
			err := svc.recordBatchPersisted(ctx, batch, 0, 0, freeBuffers, &latest)
			if tc.wantErr {
				require.ErrorIs(t, err, errHistoryBoundaryUnknown)
				assert.Zero(t, svc.protocolCursors.historyBoundary["testproto"])
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantBoundary, svc.protocolCursors.historyBoundary["testproto"])

			// The next batch writes the protocol's history only once the boundary is set.
			persistOneLedger(t, ctx, svc, processor, 100)
			assert.Equal(t, tc.wantBoundary, historyWritten(t, ctx, models))
		})
	}
}

package services

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stellar/go-stellar-sdk/xdr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/stellar/wallet-backend/internal/data"
	"github.com/stellar/wallet-backend/internal/db"
	"github.com/stellar/wallet-backend/internal/metrics"
	"github.com/stellar/wallet-backend/internal/utils"
)

// TestCurrentStateMigrationRefusesWhileLockHeld pins the current-state
// advisory-lock exclusion from the migrate side: a held per-protocol lock
// (another migration or a rebuild) makes Run fail before it reads or marks
// anything.
func TestCurrentStateMigrationRefusesWhileLockHeld(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	dbPool, ingestStore := setupTestDB(t)

	svc, err := NewProtocolMigrateCurrentStateService(ProtocolMigrateCurrentStateConfig{
		DB: dbPool, LedgerBackend: &multiLedgerBackend{},
		ProtocolsModel: data.NewProtocolsModelMock(t), ProtocolContractsModel: data.NewProtocolContractsModelMock(t),
		IngestStore: ingestStore, NetworkPassphrase: "Test SDF Network ; September 2015",
		Processors:  []ProtocolProcessor{&testRecordingProcessor{id: "testproto", ingestStore: ingestStore}},
		StartLedger: 100,
	})
	require.NoError(t, err)

	// Hold the lock on a raw connection, as a concurrent rebuild would.
	conn, err := dbPool.Acquire(ctx)
	require.NoError(t, err)
	defer conn.Release()
	lockID := migrateAdvisoryLockID(lockScopeCurrentState, "testproto")
	acquired, err := db.AcquireAdvisoryLock(ctx, conn, lockID)
	require.NoError(t, err)
	require.True(t, acquired)
	defer func() {
		require.NoError(t, db.ReleaseAdvisoryLock(context.Background(), conn, lockID))
	}()

	err = svc.Run(ctx, []string{"testproto"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "is held")
}

func TestNewProtocolMigrateCurrentStateService(t *testing.T) {
	t.Run("nil processor returns error", func(t *testing.T) {
		_, err := NewProtocolMigrateCurrentStateService(ProtocolMigrateCurrentStateConfig{
			StartLedger: 100,
			Processors:  []ProtocolProcessor{nil},
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "nil")
	})

	t.Run("duplicate processor ID returns error", func(t *testing.T) {
		proc1 := &ProtocolProcessorMock{}
		proc1.On("ProtocolID").Return("dup")
		proc2 := &ProtocolProcessorMock{}
		proc2.On("ProtocolID").Return("dup")

		_, err := NewProtocolMigrateCurrentStateService(ProtocolMigrateCurrentStateConfig{
			StartLedger: 100,
			Processors:  []ProtocolProcessor{proc1, proc2},
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "duplicate")
	})

	t.Run("start ledger zero returns error", func(t *testing.T) {
		_, err := NewProtocolMigrateCurrentStateService(ProtocolMigrateCurrentStateConfig{
			StartLedger: 0,
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "start ledger must be > 0")
	})
}

// TestCurrentStateStrategySpecifics verifies current-state-specific wiring: uses
// CurrentStateMigrationStatus, ProtocolCurrentStateCursorName, PersistCurrentState,
// UpdateCurrentStateMigrationStatus, and uses StartLedger config (no oldest_ingest_ledger read).
func TestCurrentStateStrategySpecifics(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	dbPool, ingestStore := setupTestDB(t)

	// Current-state strategy does NOT read oldest_ingest_ledger — uses StartLedger config.
	// Only need latest_ingest_ledger for the processing loop.
	setIngestStoreValue(t, ctx, dbPool, "latest_ingest_ledger", 100)

	_, err := dbPool.Exec(ctx, `INSERT INTO protocols (id, classification_status) VALUES ('testproto', 'success') ON CONFLICT (id) DO UPDATE SET classification_status = 'success'`)
	require.NoError(t, err)

	protocolsModel := data.NewProtocolsModelMock(t)
	protocolContractsModel := data.NewProtocolContractsModelMock(t)
	processor := &testRecordingProcessor{id: "testproto", ingestStore: ingestStore}

	protocolsModel.On("GetByIDs", ctx, []string{"testproto"}).Return([]data.Protocols{
		{ID: "testproto", ClassificationStatus: data.StatusSuccess, CurrentStateMigrationStatus: data.StatusNotStarted},
	}, nil)
	// Verify it calls UpdateCurrentStateMigrationStatus (not history)
	protocolsModel.On("UpdateCurrentStateMigrationStatus", mock.Anything, mock.Anything, []string{"testproto"}, data.StatusInProgress).Return(nil)
	// After context cancellation the engine marks the protocol as failed
	protocolsModel.On("UpdateCurrentStateMigrationStatus", mock.Anything, mock.Anything, []string{"testproto"}, data.StatusFailed).Return(nil)
	protocolContractsModel.On("GetByProtocolID", mock.Anything, mock.Anything, "testproto").Return([]data.ProtocolContracts{}, nil)

	backend := &multiLedgerBackend{
		ledgers: map[uint32]xdr.LedgerCloseMeta{
			100: dummyLedgerMeta(100),
		},
	}

	svc, err := NewProtocolMigrateCurrentStateService(ProtocolMigrateCurrentStateConfig{
		DB: dbPool, LedgerBackend: backend,
		ProtocolsModel: protocolsModel, ProtocolContractsModel: protocolContractsModel,
		IngestStore: ingestStore, NetworkPassphrase: "Test SDF Network ; September 2015",
		Processors:  []ProtocolProcessor{processor},
		StartLedger: 100,
	})
	require.NoError(t, err)

	// With unbounded range, GetLedger blocks when no more ledgers are available.
	// The context timeout causes the engine to return a context error after
	// processing all available ledgers.
	err = svc.Run(ctx, []string{"testproto"})
	require.Error(t, err)
	require.ErrorIs(t, context.DeadlineExceeded, ctx.Err())

	// Verify current-state cursor advanced for the available ledger
	verifyCtx := context.Background()
	cursorVal := getIngestStoreValue(t, verifyCtx, dbPool, utils.ProtocolCurrentStateCursorName("testproto"))
	assert.Equal(t, uint32(100), cursorVal)

	// Verify PersistCurrentState was called (not PersistHistory)
	assert.Equal(t, []uint32{100}, processor.persistedCurrentStateSeqs)
	assert.Empty(t, processor.persistedHistorySeqs)

	// Verify current state sentinel written
	val, ok := getCurrentStateSentinel(t, verifyCtx, dbPool, "testproto", 100)
	require.True(t, ok)
	assert.Equal(t, uint32(100), val)

	// Verify no history sentinel written
	_, ok = getHistorySentinel(t, verifyCtx, dbPool, "testproto", 100)
	assert.False(t, ok)

	protocolsModel.AssertExpectations(t)
}

// TestCurrentStateMigrationResumesFailedProtocol verifies that a protocol
// whose status is failed and whose cursor trails live ingestion — the state
// live ingestion leaves when it stops a protocol — resumes from that cursor,
// not from the configured start ledger.
func TestCurrentStateMigrationResumesFailedProtocol(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	dbPool, ingestStore := setupTestDB(t)

	setIngestStoreValue(t, ctx, dbPool, "latest_ingest_ledger", 101)
	setIngestStoreValue(t, ctx, dbPool, utils.ProtocolCurrentStateCursorName("testproto"), 99)
	_, err := dbPool.Exec(ctx, `INSERT INTO protocols (id, classification_status) VALUES ('testproto', 'success') ON CONFLICT (id) DO UPDATE SET classification_status = 'success'`)
	require.NoError(t, err)

	protocolsModel := data.NewProtocolsModelMock(t)
	protocolContractsModel := data.NewProtocolContractsModelMock(t)
	processor := &testRecordingProcessor{id: "testproto", ingestStore: ingestStore}

	protocolsModel.On("GetByIDs", ctx, []string{"testproto"}).Return([]data.Protocols{
		{ID: "testproto", ClassificationStatus: data.StatusSuccess, CurrentStateMigrationStatus: data.StatusFailed},
	}, nil)
	protocolsModel.On("UpdateCurrentStateMigrationStatus", mock.Anything, mock.Anything, []string{"testproto"}, data.StatusInProgress).Return(nil)
	// The backend has no ledger past 101, so the run ends on the context timeout.
	protocolsModel.On("UpdateCurrentStateMigrationStatus", mock.Anything, mock.Anything, []string{"testproto"}, data.StatusFailed).Return(nil)
	protocolContractsModel.On("GetByProtocolID", mock.Anything, mock.Anything, "testproto").Return([]data.ProtocolContracts{}, nil)

	backend := &multiLedgerBackend{
		ledgers: map[uint32]xdr.LedgerCloseMeta{
			100: dummyLedgerMeta(100),
			101: dummyLedgerMeta(101),
		},
	}

	svc, err := NewProtocolMigrateCurrentStateService(ProtocolMigrateCurrentStateConfig{
		DB: dbPool, LedgerBackend: backend,
		ProtocolsModel: protocolsModel, ProtocolContractsModel: protocolContractsModel,
		IngestStore: ingestStore, NetworkPassphrase: "Test SDF Network ; September 2015",
		Processors:  []ProtocolProcessor{processor},
		StartLedger: 50,
	})
	require.NoError(t, err)

	err = svc.Run(ctx, []string{"testproto"})
	require.Error(t, err)
	require.ErrorIs(t, context.DeadlineExceeded, ctx.Err())

	verifyCtx := context.Background()
	assert.Equal(t, uint32(101), getIngestStoreValue(t, verifyCtx, dbPool, utils.ProtocolCurrentStateCursorName("testproto")))
	seqs := make([]uint32, 0, len(processor.processedInputs))
	for _, in := range processor.processedInputs {
		seqs = append(seqs, in.LedgerSequence)
	}
	assert.Equal(t, []uint32{100, 101}, seqs, "the run starts at the ledger after the stored cursor")

	protocolsModel.AssertExpectations(t)
}

func TestEngineMetricsAndTipProviderWiring(t *testing.T) {
	proc := &ProtocolProcessorMock{}
	proc.On("ProtocolID").Return("SEP41")

	// Omitted Metrics => engine defaults to a non-nil instance; TipProvider stays nil.
	svc, err := NewProtocolMigrateCurrentStateService(ProtocolMigrateCurrentStateConfig{
		StartLedger:    100,
		Processors:     []ProtocolProcessor{proc},
		ProtocolsModel: data.NewProtocolsModelMock(t),
	})
	require.NoError(t, err)
	require.NotNil(t, svc.engine.metrics)
	require.Nil(t, svc.engine.tipProvider)

	// Provided Metrics + TipProvider are used as-is.
	mm := metrics.NewMetrics(prometheus.NewRegistry()).Migration
	svc2, err := NewProtocolMigrateCurrentStateService(ProtocolMigrateCurrentStateConfig{
		StartLedger:    100,
		Processors:     []ProtocolProcessor{proc},
		ProtocolsModel: data.NewProtocolsModelMock(t),
		Metrics:        mm,
		TipProvider:    func() (uint32, error) { return 123, nil },
	})
	require.NoError(t, err)
	require.Same(t, mm, svc2.engine.metrics)
	require.NotNil(t, svc2.engine.tipProvider)
	tip, tipErr := svc2.engine.tipProvider()
	require.NoError(t, tipErr)
	assert.Equal(t, uint32(123), tip)
}

func TestCurrentStateRecordsMetrics(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	dbPool, ingestStore := setupTestDB(t)
	setIngestStoreValue(t, ctx, dbPool, "latest_ingest_ledger", 100)

	_, err := dbPool.Exec(ctx, `INSERT INTO protocols (id, classification_status) VALUES ('testproto', 'success') ON CONFLICT (id) DO UPDATE SET classification_status = 'success'`)
	require.NoError(t, err)

	protocolsModel := data.NewProtocolsModelMock(t)
	protocolContractsModel := data.NewProtocolContractsModelMock(t)
	processor := &testRecordingProcessor{id: "testproto", ingestStore: ingestStore}

	protocolsModel.On("GetByIDs", ctx, []string{"testproto"}).Return([]data.Protocols{
		{ID: "testproto", ClassificationStatus: data.StatusSuccess, CurrentStateMigrationStatus: data.StatusNotStarted},
	}, nil)
	protocolsModel.On("UpdateCurrentStateMigrationStatus", mock.Anything, mock.Anything, []string{"testproto"}, data.StatusInProgress).Return(nil)
	protocolsModel.On("UpdateCurrentStateMigrationStatus", mock.Anything, mock.Anything, []string{"testproto"}, data.StatusFailed).Return(nil)
	protocolContractsModel.On("GetByProtocolID", mock.Anything, mock.Anything, "testproto").Return([]data.ProtocolContracts{}, nil)

	backend := &multiLedgerBackend{
		ledgers: map[uint32]xdr.LedgerCloseMeta{100: dummyLedgerMeta(100)},
	}

	mm := metrics.NewMetrics(prometheus.NewRegistry()).Migration
	svc, err := NewProtocolMigrateCurrentStateService(ProtocolMigrateCurrentStateConfig{
		DB: dbPool, LedgerBackend: backend,
		ProtocolsModel: protocolsModel, ProtocolContractsModel: protocolContractsModel,
		IngestStore: ingestStore, NetworkPassphrase: "Test SDF Network ; September 2015",
		Processors:  []ProtocolProcessor{processor},
		StartLedger: 100,
		Metrics:     mm,
		TipProvider: func() (uint32, error) { return 100, nil },
	})
	require.NoError(t, err)

	err = svc.Run(ctx, []string{"testproto"})
	require.Error(t, err) // unbounded range blocks on ledger 101 until the ctx deadline

	assert.Equal(t, 1.0, testutil.ToFloat64(mm.LedgersProcessed))
	assert.Equal(t, 100.0, testutil.ToFloat64(mm.CurrentLedger))
	assert.Equal(t, 100.0, testutil.ToFloat64(mm.Cursor.WithLabelValues("testproto")))
	assert.Equal(t, 100.0, testutil.ToFloat64(mm.TargetTip))
	assert.Equal(t, 99.0, testutil.ToFloat64(mm.StartLedger.WithLabelValues("testproto")))
	assert.Equal(t, metrics.MigrationStatusFailed, testutil.ToFloat64(mm.Status.WithLabelValues("testproto")))
}

package services

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alitto/pond/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stellar/go-stellar-sdk/ingest/ledgerbackend"
	"github.com/stellar/go-stellar-sdk/keypair"
	"github.com/stellar/go-stellar-sdk/network"
	"github.com/stellar/go-stellar-sdk/toid"
	"github.com/stellar/go-stellar-sdk/xdr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/stellar/wallet-backend/internal/data"
	"github.com/stellar/wallet-backend/internal/datamigrations"
	"github.com/stellar/wallet-backend/internal/db"
	"github.com/stellar/wallet-backend/internal/db/dbtest"
	"github.com/stellar/wallet-backend/internal/indexer/types"
	"github.com/stellar/wallet-backend/internal/metrics"
	"github.com/stellar/wallet-backend/internal/utils"
)

// historyAccounts are the accounts every state_changes row of the fixture belongs to, so
// classic rows and protocol rows share the compressed batches of their chunk.
var historyAccounts = [2]types.AddressBytea{
	types.AddressBytea(keypair.MustRandom().Address()),
	types.AddressBytea(keypair.MustRandom().Address()),
}

// historyFakeProcessor stages one state_changes row in the SEP-41 namespace per contract
// event: transaction i of the ledger gives to_id (ledger, i, 0) and the amount "p<ledger>-<i>".
type historyFakeProcessor struct {
	staged []historyRow
}

func (*historyFakeProcessor) ProtocolID() string { return "fake" }

func (*historyFakeProcessor) StateChangeOrdinalBase() int64 { return types.StateChangeOrdinalBaseSEP41 }

func (*historyFakeProcessor) RequiresContractData() bool { return false }

func (p *historyFakeProcessor) Reset() { p.staged = nil }

func (p *historyFakeProcessor) ProcessLedger(_ context.Context, input ProtocolProcessorInput) error {
	closedAt := time.Unix(input.LedgerCloseTime, 0).UTC()
	for key, events := range input.ContractEvents {
		for range events {
			p.staged = append(p.staged, protocolRow(input.LedgerSequence, int32(key.TxIdx), closedAt))
		}
	}
	return nil
}

func (p *historyFakeProcessor) PersistHistory(ctx context.Context, dbTx pgx.Tx) error {
	for _, r := range p.staged {
		if err := r.insert(ctx, dbTx); err != nil {
			return err
		}
	}
	return nil
}

func (*historyFakeProcessor) WipeCurrentState(context.Context, pgx.Tx) error { return nil }

func (*historyFakeProcessor) PersistCurrentState(context.Context, pgx.Tx) error { return nil }

// historyRow is one state_changes row as the tests write and read it.
type historyRow struct {
	ToID          int64     `db:"to_id"`
	OperationID   int64     `db:"operation_id"`
	StateChangeID int64     `db:"state_change_id"`
	Ledger        uint32    `db:"ledger_number"`
	Amount        string    `db:"amount"`
	ClosedAt      time.Time `db:"ledger_created_at"`
}

func protocolRow(ledger uint32, txIndex int32, closedAt time.Time) historyRow {
	return historyRow{
		ToID:          toid.New(int32(ledger), txIndex, 0).ToInt64(),
		OperationID:   toid.New(int32(ledger), txIndex, 1).ToInt64(),
		StateChangeID: types.StateChangeOrdinalBaseSEP41 + 1,
		Ledger:        ledger,
		Amount:        fmt.Sprintf("p%d-%d", ledger, txIndex),
		ClosedAt:      closedAt,
	}
}

func (r historyRow) insert(ctx context.Context, q db.Querier) error {
	_, err := q.Exec(ctx, `
		INSERT INTO state_changes (to_id, operation_id, state_change_id, state_change_category,
			state_change_reason, ledger_created_at, ledger_number, account_id, amount)
		VALUES ($1, $2, $3, 'BALANCE', 'CREDIT', $4, $5, $6, $7)`,
		r.ToID, r.OperationID, r.StateChangeID, r.ClosedAt, r.Ledger, historyAccounts[r.ToID>>12%2], r.Amount)
	return err //nolint:wrapcheck // test helper
}

// historyLedgerBackend serves the ledgers in its map.
type historyLedgerBackend struct {
	ledgers map[uint32]xdr.LedgerCloseMeta
}

func (b *historyLedgerBackend) GetLatestLedgerSequence(context.Context) (uint32, error) {
	return 0, nil
}

func (b *historyLedgerBackend) GetLedger(_ context.Context, seq uint32) (xdr.LedgerCloseMeta, error) {
	if meta, ok := b.ledgers[seq]; ok {
		return meta, nil
	}
	return xdr.LedgerCloseMeta{}, fmt.Errorf("ledger %d is not served", seq)
}

func (b *historyLedgerBackend) PrepareRange(context.Context, ledgerbackend.Range) error { return nil }

func (b *historyLedgerBackend) IsPrepared(context.Context, ledgerbackend.Range) (bool, error) {
	return true, nil
}

func (b *historyLedgerBackend) Close() error { return nil }

// historyLedger builds a V0 ledger close meta with one successful contract invocation
// per event, each emitting one contract event, and with the text memo "m<ledger>-<i>" on
// transaction i. A ledger with no events has no transactions.
func historyLedger(t *testing.T, seq uint32, closedAt time.Time, events int) xdr.LedgerCloseMeta {
	t.Helper()
	source := keypair.MustRandom()
	var muxed xdr.MuxedAccount
	require.NoError(t, muxed.SetAddress(source.Address()))
	var contractID xdr.ContractId

	envs := make([]xdr.TransactionEnvelope, 0, events)
	procs := make([]xdr.TransactionResultMeta, 0, events)
	for i := range events {
		env := xdr.TransactionEnvelope{
			Type: xdr.EnvelopeTypeEnvelopeTypeTx,
			V1: &xdr.TransactionV1Envelope{Tx: xdr.Transaction{
				SourceAccount: muxed,
				Fee:           100,
				SeqNum:        xdr.SequenceNumber(i + 1),
				Memo:          xdr.MemoText(fmt.Sprintf("m%d-%d", seq, i+1)),
				Operations: []xdr.Operation{{Body: xdr.OperationBody{
					Type:           xdr.OperationTypeBumpSequence,
					BumpSequenceOp: &xdr.BumpSequenceOp{BumpTo: xdr.SequenceNumber(i + 2)},
				}}},
			}},
		}
		hash, err := network.HashTransactionInEnvelope(env, network.TestNetworkPassphrase)
		require.NoError(t, err)
		results := []xdr.OperationResult{{
			Code: xdr.OperationResultCodeOpInner,
			Tr: &xdr.OperationResultTr{
				Type: xdr.OperationTypeInvokeHostFunction,
				InvokeHostFunctionResult: &xdr.InvokeHostFunctionResult{
					Code:    xdr.InvokeHostFunctionResultCodeInvokeHostFunctionSuccess,
					Success: &xdr.Hash{},
				},
			},
		}}
		envs = append(envs, env)
		procs = append(procs, xdr.TransactionResultMeta{
			Result: xdr.TransactionResultPair{
				TransactionHash: xdr.Hash(hash),
				Result:          xdr.TransactionResult{Result: xdr.TransactionResultResult{Code: xdr.TransactionResultCodeTxSuccess, Results: &results}},
			},
			TxApplyProcessing: xdr.TransactionMeta{V: 3, V3: &xdr.TransactionMetaV3{
				SorobanMeta: &xdr.SorobanTransactionMeta{Events: []xdr.ContractEvent{
					{Type: xdr.ContractEventTypeContract, ContractId: &contractID},
				}},
			}},
		})
	}
	return xdr.LedgerCloseMeta{V: 0, V0: &xdr.LedgerCloseMetaV0{
		LedgerHeader: xdr.LedgerHeaderHistoryEntry{Header: xdr.LedgerHeader{
			LedgerSeq: xdr.Uint32(seq),
			ScpValue:  xdr.StellarValue{CloseTime: xdr.TimePoint(closedAt.Unix())},
		}},
		TxSet:        xdr.TransactionSet{Txs: envs},
		TxProcessing: procs,
	}}
}

// historyFixtureProtocols makes every fixture's protocol, and so its migration name, unique
// across the process: a registered migration stays registered.
var historyFixtureProtocols atomic.Int32

type historyFixture struct {
	pool       *pgxpool.Pool
	models     *data.Models
	runner     *datamigrations.Runner
	metrics    *metrics.DataMigrationMetrics
	protocolID string
	name       string
	ledgers    map[uint32]xdr.LedgerCloseMeta
	// classic and protocol are the rows a correct run leaves.
	classic  []historyRow
	protocol []historyRow
	day      time.Time
}

const historyOldest, historyLatest uint32 = 100, 111

// newHistoryFixture registers a protocol history migration for a new classified protocol
// whose processor is historyFakeProcessor. Ledgers [100, 111] are ingested on one day:
// ledger seq has seq%3 contract events, and one classic state change of a shared account.
// The day's state_changes chunk is compressed, and the migration's row is pending with
// boundary 112.
func newHistoryFixture(t *testing.T, ctx context.Context) *historyFixture {
	t.Helper()
	// The run waits this long before the last index rebuild; the tests do not need it.
	prevReindexWait := datamigrations.ReindexWait
	datamigrations.ReindexWait = 0
	t.Cleanup(func() { datamigrations.ReindexWait = prevReindexWait })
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
	_, err = pool.Exec(ctx, `INSERT INTO protocols (id, classification_status) VALUES ($1, 'success')`, protocolID)
	require.NoError(t, err)

	f := &historyFixture{
		pool:       pool,
		models:     models,
		metrics:    m.DataMigration,
		protocolID: protocolID,
		name:       ProtocolHistoryMigrationName(protocolID),
		ledgers:    map[uint32]xdr.LedgerCloseMeta{},
		day:        time.Date(2026, time.March, 1, 12, 0, 0, 0, time.UTC),
	}
	for seq := historyOldest; seq <= historyLatest; seq++ {
		closedAt := f.closedAt(seq)
		events := int(seq % 3)
		f.ledgers[seq] = historyLedger(t, seq, closedAt, events)
		for i := 1; i <= events; i++ {
			f.protocol = append(f.protocol, protocolRow(seq, int32(i), closedAt))
		}
		classic := historyRow{
			ToID:          toid.New(int32(seq), 1, 0).ToInt64(),
			OperationID:   toid.New(int32(seq), 1, 1).ToInt64(),
			StateChangeID: types.StateChangeOrdinalBaseIndexer + 1,
			Ledger:        seq,
			Amount:        fmt.Sprintf("c%d", seq),
			ClosedAt:      closedAt,
		}
		require.NoError(t, classic.insert(ctx, pool))
		f.classic = append(f.classic, classic)
	}
	_, err = pool.Exec(ctx, `INSERT INTO ingest_store (key, value) VALUES ($1, $2), ($3, $4)`,
		data.OldestLedgerCursorName, fmt.Sprint(historyOldest), data.LatestLedgerCursorName, fmt.Sprint(historyLatest))
	require.NoError(t, err)
	require.NoError(t, models.DataMigrations.InsertIfMissing(ctx, pool, f.name, data.DataMigrationPending, historyLatest+1))

	_, err = pool.Exec(ctx, `SELECT compress_chunk(c) FROM show_chunks('state_changes') c`)
	require.NoError(t, err)
	require.True(t, f.chunkCompressed(t, ctx), "the state_changes chunk starts compressed")

	workers := pond.NewPool(2)
	t.Cleanup(workers.StopAndWait)
	f.runner = &datamigrations.Runner{
		Deps:    datamigrations.Deps{Models: models, NetworkPassphrase: network.TestNetworkPassphrase, Pool: workers},
		Metrics: m.DataMigration,
		BackendFactory: func(context.Context) (ledgerbackend.LedgerBackend, error) {
			return &historyLedgerBackend{ledgers: f.ledgers}, nil
		},
	}
	return f
}

func (f *historyFixture) closedAt(seq uint32) time.Time {
	return f.day.Add(time.Duration(seq-historyOldest) * time.Minute)
}

// rows returns every state_changes row ordered by to_id, operation_id and state_change_id.
func (f *historyFixture) rows(t *testing.T, ctx context.Context) []historyRow {
	t.Helper()
	rows, err := db.QueryMany[historyRow](ctx, f.pool, `
		SELECT to_id, operation_id, state_change_id, ledger_number, amount, ledger_created_at
		FROM state_changes ORDER BY to_id, operation_id, state_change_id`)
	require.NoError(t, err)
	for i := range rows {
		rows[i].ClosedAt = rows[i].ClosedAt.UTC()
	}
	return rows
}

// want returns the rows a correct run leaves, in the order rows reads them.
func (f *historyFixture) want() []historyRow {
	want := slices.Concat(f.classic, f.protocol)
	slices.SortFunc(want, func(a, b historyRow) int {
		if a.ToID != b.ToID {
			return int(a.ToID - b.ToID)
		}
		if a.OperationID != b.OperationID {
			return int(a.OperationID - b.OperationID)
		}
		return int(a.StateChangeID - b.StateChangeID)
	})
	return want
}

func (f *historyFixture) row(t *testing.T, ctx context.Context) *data.DataMigration {
	t.Helper()
	row, err := f.models.DataMigrations.Get(ctx, f.name)
	require.NoError(t, err)
	require.NotNil(t, row)
	return row
}

// chunkCompressed reports whether the state_changes chunk of the fixture's day is fully
// compressed: listed as compressed and without the partial flag (status bit 8).
func (f *historyFixture) chunkCompressed(t *testing.T, ctx context.Context) bool {
	t.Helper()
	var compressed, partial bool
	err := f.pool.QueryRow(ctx, `
		SELECT is_compressed, (_timescaledb_functions.chunk_status(format('%I.%I', chunk_schema, chunk_name)::regclass) & 8) <> 0
		FROM timescaledb_information.chunks
		WHERE hypertable_name = 'state_changes' AND range_start <= $1 AND range_end > $1`, f.day).Scan(&compressed, &partial)
	require.NoError(t, err)
	return compressed && !partial
}

func (f *historyFixture) requireDone(t *testing.T, ctx context.Context) {
	t.Helper()
	row := f.row(t, ctx)
	assert.Equal(t, data.DataMigrationDone, row.Status)
	assert.Equal(t, historyOldest, row.CursorLedger)
	assert.Equal(t, historyLatest+1, row.BoundaryLedger)
	assert.Nil(t, row.LastError)
}

func TestProtocolHistory_WritesHistoryIntoACompressedChunk(t *testing.T) {
	ctx := context.Background()
	f := newHistoryFixture(t, ctx)

	require.NoError(t, f.runner.Run(ctx, f.name))

	assert.Equal(t, f.want(), f.rows(t, ctx), "protocol rows are written and classic rows are untouched")
	assert.True(t, f.chunkCompressed(t, ctx), "the chunk ends compressed")
	f.requireDone(t, ctx)
}

func TestProtocolHistory_RedoLeavesTheSameRows(t *testing.T) {
	ctx := context.Background()
	f := newHistoryFixture(t, ctx)
	require.NoError(t, f.runner.Run(ctx, f.name))
	first := f.rows(t, ctx)

	f.runner.Redo = true
	require.NoError(t, f.runner.Run(ctx, f.name))

	assert.Equal(t, first, f.rows(t, ctx))
	assert.Equal(t, f.want(), f.rows(t, ctx))
	assert.True(t, f.chunkCompressed(t, ctx))
	f.requireDone(t, ctx)
}

func TestProtocolHistory_ClearsALedgerWithoutEvents(t *testing.T) {
	ctx := context.Background()
	f := newHistoryFixture(t, ctx)
	// Ledger 102 has no contract events, yet holds a protocol row.
	require.Zero(t, 102%3)
	require.NoError(t, protocolRow(102, 1, f.closedAt(102)).insert(ctx, f.pool))

	require.NoError(t, f.runner.Run(ctx, f.name))

	assert.Equal(t, f.want(), f.rows(t, ctx))
	f.requireDone(t, ctx)
}

func TestProtocolHistory_PrepareRefusesAnUnclassifiedProtocol(t *testing.T) {
	ctx := context.Background()
	f := newHistoryFixture(t, ctx)
	_, err := f.pool.Exec(ctx, `UPDATE protocols SET classification_status = 'in_progress' WHERE id = $1`, f.protocolID)
	require.NoError(t, err)

	err = f.runner.Run(ctx, f.name)
	require.ErrorContains(t, err, "are not classified (status in_progress)")

	assert.Equal(t, f.classic, f.rows(t, ctx), "nothing is written")
	row := f.row(t, ctx)
	assert.Equal(t, data.DataMigrationPending, row.Status)
	assert.Nil(t, row.StartedAt)
}

// Two workers write different ledgers of one compressed chunk whose rows share accounts,
// so both rewrite the same compressed batches.
func TestProtocolHistory_TwoWorkersShareACompressedChunk(t *testing.T) {
	ctx := context.Background()
	f := newHistoryFixture(t, ctx)
	f.runner.Workers = 2

	require.NoError(t, f.runner.Run(ctx, f.name))
	// A worker that deadlocks with the other fails its slice, and the runner retries it.
	t.Logf("failed slice attempts: %v", testutil.ToFloat64(f.metrics.ErrorsTotal.WithLabelValues(f.name)))

	assert.Equal(t, f.want(), f.rows(t, ctx))
	assert.True(t, f.chunkCompressed(t, ctx))
	f.requireDone(t, ctx)
}

// The protocol history migration and a dated migration of another table share one walk.
func TestProtocolHistory_RunsWithTheMemoMigration(t *testing.T) {
	const memoMigration = "2026-11-10-transactions-memo"
	ctx := context.Background()
	f := newHistoryFixture(t, ctx)

	wantMemos := map[int64]string{}
	for seq := historyOldest; seq <= historyLatest; seq++ {
		for i := 1; i <= int(seq%3); i++ {
			toID := toid.New(int32(seq), int32(i), 0).ToInt64()
			hash := make([]byte, 32)
			_, err := rand.Read(hash)
			require.NoError(t, err)
			_, err = f.pool.Exec(ctx, `INSERT INTO transactions (hash, to_id, fee_charged, result_code, ledger_number, ledger_created_at, is_fee_bump)
				VALUES ($1, $2, 100, 'TransactionResultCodeTxSuccess', $3, $4, false)`, hash, toID, seq, f.closedAt(seq))
			require.NoError(t, err)
			_, memo := utils.EncodeMemo(xdr.MemoText(fmt.Sprintf("m%d-%d", seq, i)))
			wantMemos[toID] = string(memo)
		}
	}
	require.NoError(t, f.models.DataMigrations.InsertIfMissing(ctx, f.pool, memoMigration, data.DataMigrationPending, historyLatest+1))

	require.NoError(t, f.runner.Run(ctx, f.name, memoMigration))

	assert.Equal(t, f.want(), f.rows(t, ctx))
	f.requireDone(t, ctx)
	memoRow, err := f.models.DataMigrations.Get(ctx, memoMigration)
	require.NoError(t, err)
	assert.Equal(t, data.DataMigrationDone, memoRow.Status)

	type memoRowT struct {
		ToID int64  `db:"to_id"`
		Memo []byte `db:"memo"`
	}
	memos, err := db.QueryMany[memoRowT](ctx, f.pool, `SELECT to_id, memo FROM transactions`)
	require.NoError(t, err)
	got := map[int64]string{}
	for _, m := range memos {
		got[m.ToID] = string(m.Memo)
	}
	assert.Equal(t, wantMemos, got)
}

// A failed read of the protocol's contracts fails the slice, and the slice retry reads
// them again.
func TestProtocolHistory_RetriesAFailedContractsRead(t *testing.T) {
	ctx := context.Background()
	f := newHistoryFixture(t, ctx)
	contracts := data.NewProtocolContractsModelMock(t)
	contracts.On("GetByProtocolID", mock.Anything, mock.Anything, f.protocolID).Return(nil, errors.New("connection reset")).Once()
	contracts.On("GetByProtocolID", mock.Anything, mock.Anything, f.protocolID).Return(nil, nil)
	f.models.ProtocolContracts = contracts

	require.NoError(t, f.runner.Run(ctx, f.name))

	assert.Equal(t, f.want(), f.rows(t, ctx))
	f.requireDone(t, ctx)
}

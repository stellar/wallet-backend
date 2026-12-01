package datamigrations

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/alitto/pond/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stellar/go-stellar-sdk/ingest/ledgerbackend"
	"github.com/stellar/go-stellar-sdk/keypair"
	"github.com/stellar/go-stellar-sdk/network"
	"github.com/stellar/go-stellar-sdk/toid"
	"github.com/stellar/go-stellar-sdk/xdr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stellar/wallet-backend/internal/data"
	"github.com/stellar/wallet-backend/internal/db"
	"github.com/stellar/wallet-backend/internal/db/dbtest"
	"github.com/stellar/wallet-backend/internal/metrics"
)

const operationsSuccessfulMigration = "2026-12-01-operations-successful"

// ledgerTx describes one transaction of opsLedger.
type ledgerTx struct {
	ops     int
	failed  bool
	feeBump bool
}

// opsLedger builds a V0 ledger close meta holding the given transactions, in order, each
// with ops bump-sequence operations and a result that matches failed.
func opsLedger(t *testing.T, seq uint32, closedAt time.Time, txs ...ledgerTx) xdr.LedgerCloseMeta {
	t.Helper()
	source := keypair.MustRandom()
	var muxed xdr.MuxedAccount
	require.NoError(t, muxed.SetAddress(source.Address()))

	envs := make([]xdr.TransactionEnvelope, 0, len(txs))
	procs := make([]xdr.TransactionResultMeta, 0, len(txs))
	for i, ltx := range txs {
		ops := make([]xdr.Operation, ltx.ops)
		for j := range ops {
			ops[j] = xdr.Operation{Body: xdr.OperationBody{
				Type:           xdr.OperationTypeBumpSequence,
				BumpSequenceOp: &xdr.BumpSequenceOp{BumpTo: xdr.SequenceNumber(j + 1)},
			}}
		}
		inner := xdr.TransactionV1Envelope{Tx: xdr.Transaction{
			SourceAccount: muxed,
			Fee:           100,
			SeqNum:        xdr.SequenceNumber(i + 1),
			Operations:    ops,
		}}
		code := xdr.TransactionResultCodeTxSuccess
		if ltx.failed {
			code = xdr.TransactionResultCodeTxFailed
		}
		results := []xdr.OperationResult{}
		result := xdr.TransactionResult{Result: xdr.TransactionResultResult{Code: code, Results: &results}}

		env := xdr.TransactionEnvelope{Type: xdr.EnvelopeTypeEnvelopeTypeTx, V1: &inner}
		if ltx.feeBump {
			env = xdr.TransactionEnvelope{Type: xdr.EnvelopeTypeEnvelopeTypeTxFeeBump, FeeBump: &xdr.FeeBumpTransactionEnvelope{
				Tx: xdr.FeeBumpTransaction{
					FeeSource: muxed,
					Fee:       200,
					InnerTx:   xdr.FeeBumpTransactionInnerTx{Type: xdr.EnvelopeTypeEnvelopeTypeTx, V1: &inner},
				},
			}}
			innerHash, err := network.HashTransactionInEnvelope(xdr.TransactionEnvelope{Type: xdr.EnvelopeTypeEnvelopeTypeTx, V1: &inner}, network.TestNetworkPassphrase)
			require.NoError(t, err)
			feeBumpCode := xdr.TransactionResultCodeTxFeeBumpInnerSuccess
			if ltx.failed {
				feeBumpCode = xdr.TransactionResultCodeTxFeeBumpInnerFailed
			}
			result = xdr.TransactionResult{Result: xdr.TransactionResultResult{
				Code: feeBumpCode,
				InnerResultPair: &xdr.InnerTransactionResultPair{
					TransactionHash: xdr.Hash(innerHash),
					Result:          xdr.InnerTransactionResult{Result: xdr.InnerTransactionResultResult{Code: code, Results: &results}},
				},
			}}
		}
		hash, err := network.HashTransactionInEnvelope(env, network.TestNetworkPassphrase)
		require.NoError(t, err)
		envs = append(envs, env)
		procs = append(procs, xdr.TransactionResultMeta{
			Result: xdr.TransactionResultPair{TransactionHash: xdr.Hash(hash), Result: result},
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

func TestOperationsSuccessful_ExtractListsOperationsOfFailedTransactions(t *testing.T) {
	ctx := context.Background()
	const seq = 42
	closedAt := time.Date(2026, time.March, 1, 12, 0, 0, 0, time.UTC)
	ledger := opsLedger(t, seq, closedAt,
		ledgerTx{ops: 2, failed: true},
		ledgerTx{ops: 1},
		ledgerTx{ops: 1, failed: true, feeBump: true},
		ledgerTx{ops: 1, feeBump: true},
	)
	workers := pond.NewPool(2)
	t.Cleanup(workers.StopAndWait)

	rows, err := operationsSuccessful{}.Extract(ctx, Deps{NetworkPassphrase: network.TestNetworkPassphrase, Pool: workers}, ledger)
	require.NoError(t, err)

	assert.Equal(t, []any{
		data.OperationRef{ID: toid.New(seq, 1, 1).ToInt64(), LedgerCreatedAt: closedAt},
		data.OperationRef{ID: toid.New(seq, 1, 2).ToInt64(), LedgerCreatedAt: closedAt},
		data.OperationRef{ID: toid.New(seq, 3, 1).ToInt64(), LedgerCreatedAt: closedAt},
	}, rows)
}

// Operations of failed transactions stored as successful, in a compressed chunk and in the
// live chunk, are marked unsuccessful; operations of successful transactions are not.
func TestRunner_OperationsSuccessfulRewritesCompressedHistory(t *testing.T) {
	ctx := context.Background()
	withRunnerSizes(t, 3, 2)
	const oldest, latest uint32 = 100, 107
	dbt := dbtest.Open(t)
	t.Cleanup(func() { dbt.Close() })
	pool, err := db.OpenDBConnectionPool(ctx, dbt.DSN)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	m := metrics.NewMetrics(prometheus.NewRegistry())
	models, err := data.NewModels(pool, m.DB)
	require.NoError(t, err)

	day1 := time.Date(2026, time.March, 1, 12, 0, 0, 0, time.UTC)
	day2 := day1.Add(24 * time.Hour)
	ledgers := map[uint32]xdr.LedgerCloseMeta{}
	// want maps every operation id to the successful value it ends with.
	want := map[int64]bool{}
	for seq := oldest; seq <= latest; seq++ {
		closedAt := day1.Add(time.Duration(seq-oldest) * time.Minute)
		if seq > (oldest+latest)/2 {
			closedAt = day2.Add(time.Duration(seq-oldest) * time.Minute)
		}
		txs := []ledgerTx{{ops: 2, failed: true}, {ops: 1}}
		ledgers[seq] = opsLedger(t, seq, closedAt, txs...)
		for i, tx := range txs {
			for op := 1; op <= tx.ops; op++ {
				id := toid.New(int32(seq), int32(i+1), int32(op)).ToInt64()
				_, err = pool.Exec(ctx, `INSERT INTO operations (id, operation_type, operation_xdr, result_code, successful, ledger_number, ledger_created_at)
					VALUES ($1, 'BUMP_SEQUENCE', '\x00', 'op_success', true, $2, $3)`, id, seq, closedAt)
				require.NoError(t, err)
				want[id] = !tx.failed
			}
		}
	}
	_, err = pool.Exec(ctx, `INSERT INTO ingest_store (key, value) VALUES ($1, $2), ($3, $4)`,
		data.OldestLedgerCursorName, fmt.Sprint(oldest), data.LatestLedgerCursorName, fmt.Sprint(latest))
	require.NoError(t, err)
	require.NoError(t, models.DataMigrations.InsertIfMissing(ctx, pool, operationsSuccessfulMigration, data.DataMigrationPending, latest+1))

	compressed := func() bool {
		var compressed, partial bool
		require.NoError(t, pool.QueryRow(ctx, `
			SELECT is_compressed, (_timescaledb_functions.chunk_status(format('%I.%I', chunk_schema, chunk_name)::regclass) & 8) <> 0
			FROM timescaledb_information.chunks
			WHERE hypertable_name = 'operations' AND range_start <= $1 AND range_end > $1`, day1).Scan(&compressed, &partial))
		return compressed && !partial
	}
	_, err = pool.Exec(ctx, `SELECT compress_chunk(c) FROM show_chunks('operations', older_than => $1::timestamptz) c`, day2)
	require.NoError(t, err)
	require.True(t, compressed(), "day-1 chunk should start compressed")

	workers := pond.NewPool(2)
	t.Cleanup(workers.StopAndWait)
	runner := &Runner{
		Deps:    Deps{Models: models, NetworkPassphrase: network.TestNetworkPassphrase, Pool: workers},
		Metrics: m.DataMigration,
		BackendFactory: func(context.Context) (ledgerbackend.LedgerBackend, error) {
			return &fakeBackend{ledgers: ledgers}, nil
		},
	}

	require.NoError(t, runner.Run(ctx, operationsSuccessfulMigration))

	got := map[int64]bool{}
	rows, err := pool.Query(ctx, `SELECT id, successful FROM operations`)
	require.NoError(t, err)
	for rows.Next() {
		var id int64
		var successful bool
		require.NoError(t, rows.Scan(&id, &successful))
		got[id] = successful
	}
	require.NoError(t, rows.Err())
	assert.Equal(t, want, got)
	assert.True(t, compressed(), "the rewritten compressed chunk is compressed again")

	row, err := models.DataMigrations.Get(ctx, operationsSuccessfulMigration)
	require.NoError(t, err)
	require.NotNil(t, row)
	assert.Equal(t, data.DataMigrationDone, row.Status)
	assert.Equal(t, oldest, row.CursorLedger)
	assert.Nil(t, row.LastError)
}

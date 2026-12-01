package datamigrations

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stellar/go-stellar-sdk/xdr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stellar/wallet-backend/internal/data"
)

const feeMigration = "2026-11-11-test-fee"

// feeMigrationFake is a second migration for runs that walk two at once. It sets
// fee_charged to 200 on every transaction of the ledgers it is given.
type feeMigrationFake struct {
	applyErr error

	mu        sync.Mutex
	extracted []uint32
	// settings are plan_cache_mode and the decompression limit as Apply's transaction
	// sees them.
	settings [2]string
}

func (*feeMigrationFake) Name() string     { return feeMigration }
func (*feeMigrationFake) Tables() []string { return []string{"transactions"} }

func (m *feeMigrationFake) Extract(_ context.Context, _ Deps, ledger xdr.LedgerCloseMeta) ([]any, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.extracted = append(m.extracted, ledger.LedgerSequence())
	return []any{int32(ledger.LedgerSequence())}, nil
}

func (m *feeMigrationFake) Apply(ctx context.Context, _ Deps, dbTx pgx.Tx, rows []any) error {
	if m.applyErr != nil {
		return m.applyErr
	}
	var settings [2]string
	err := dbTx.QueryRow(ctx, `SELECT current_setting('plan_cache_mode'), current_setting('timescaledb.max_tuples_decompressed_per_dml_transaction')`).Scan(&settings[0], &settings[1])
	if err != nil {
		return err
	}
	m.mu.Lock()
	m.settings = settings
	m.mu.Unlock()

	ledgers := make([]int32, len(rows))
	for i, r := range rows {
		ledgers[i] = r.(int32)
	}
	_, err = dbTx.Exec(ctx, `UPDATE transactions SET fee_charged = 200 WHERE ledger_number = ANY($1)`, ledgers)
	return err
}

// withFeeMigration makes the fake known beside the memo migration and records it as
// pending with the memo migration's boundary.
func withFeeMigration(t *testing.T, ctx context.Context, f *runnerFixture, fake *feeMigrationFake) {
	t.Helper()
	prev := All
	All = append(slices.Clone(All), fake)
	t.Cleanup(func() { All = prev })
	require.NoError(t, f.models.DataMigrations.InsertIfMissing(ctx, f.pool, feeMigration, data.DataMigrationPending, f.latest+1))
}

// ledgersWithFee returns the ledgers that hold a transaction with the given fee.
func (f *runnerFixture) ledgersWithFee(t *testing.T, ctx context.Context, fee int64) []uint32 {
	t.Helper()
	rows, err := f.pool.Query(ctx, `SELECT DISTINCT ledger_number FROM transactions WHERE fee_charged = $1 ORDER BY 1`, fee)
	require.NoError(t, err)
	ledgers, err := pgx.CollectRows(rows, pgx.RowTo[uint32])
	require.NoError(t, err)
	return ledgers
}

func (f *runnerFixture) migrationRow(t *testing.T, ctx context.Context, name string) *data.DataMigration {
	t.Helper()
	row, err := f.models.DataMigrations.Get(ctx, name)
	require.NoError(t, err)
	require.NotNil(t, row)
	return row
}

func TestRunner_TwoMigrationsShareOneWalk(t *testing.T) {
	ctx := context.Background()
	withRunnerSizes(t, 3, 2)
	f := newRunnerFixture(t, ctx)
	fake := &feeMigrationFake{}
	withFeeMigration(t, ctx, f, fake)

	require.NoError(t, f.runner.Run(ctx, memoMigration, feeMigration))

	assert.Equal(t, f.want, f.memos(t, ctx))
	assert.Empty(t, f.ledgersWithFee(t, ctx, 100), "every transaction has the second migration's fee")
	assert.Len(t, fake.extracted, int(f.latest-f.oldest+1))
	assert.Equal(t, 5, f.factoryCalls, "one preflight read, then each ledger is read once for both migrations")
	assert.Equal(t, [2]string{"force_custom_plan", "0"}, fake.settings, "the runner prepares the transaction Apply writes in")
	for _, name := range []string{memoMigration, feeMigration} {
		row := f.migrationRow(t, ctx, name)
		assert.Equal(t, data.DataMigrationDone, row.Status, name)
		assert.Equal(t, f.oldest, row.CursorLedger, name)
		assert.Nil(t, row.LastError, name)
	}
	assert.True(t, f.chunkCompressed(t, ctx, f.day1))
}

func TestRunner_MigrationJoinsTheWalkAtItsCursor(t *testing.T) {
	ctx := context.Background()
	withRunnerSizes(t, 3, 2) // slices [109,111] [106,108] [103,105] [100,102]
	f := newRunnerFixture(t, ctx)
	fake := &feeMigrationFake{}
	withFeeMigration(t, ctx, f, fake)
	// An earlier run took the second migration down to ledger 104, inside a slice.
	const cursor = 104
	require.NoError(t, f.models.DataMigrations.Advance(ctx, feeMigration, cursor))

	require.NoError(t, f.runner.Run(ctx, memoMigration, feeMigration))

	assert.Equal(t, f.want, f.memos(t, ctx), "the first migration covers every ledger")
	slices.Sort(fake.extracted)
	assert.Equal(t, []uint32{100, 101, 102, 103}, fake.extracted, "the second only reads ledgers below its cursor")
	for _, seq := range f.ledgersWithFee(t, ctx, 200) {
		assert.Less(t, seq, uint32(cursor))
	}
	for _, name := range []string{memoMigration, feeMigration} {
		row := f.migrationRow(t, ctx, name)
		assert.Equal(t, data.DataMigrationDone, row.Status, name)
		assert.Equal(t, f.oldest, row.CursorLedger, name)
	}
}

func TestRunner_SkipsANamedMigrationThatIsDone(t *testing.T) {
	ctx := context.Background()
	withRunnerSizes(t, 3, 2)
	f := newRunnerFixture(t, ctx)
	fake := &feeMigrationFake{}
	withFeeMigration(t, ctx, f, fake)
	require.NoError(t, f.models.DataMigrations.MarkDone(ctx, feeMigration))

	require.NoError(t, f.runner.Run(ctx, memoMigration, feeMigration))

	assert.Equal(t, f.want, f.memos(t, ctx))
	assert.Empty(t, fake.extracted)
	assert.Equal(t, data.DataMigrationDone, f.migrationRow(t, ctx, memoMigration).Status)
}

func TestRunner_OneMigrationFailingRollsBackBoth(t *testing.T) {
	ctx := context.Background()
	withRunnerSizes(t, 3, 2)
	f := newRunnerFixture(t, ctx)
	fake := &feeMigrationFake{applyErr: errors.New("fee write failed")}
	withFeeMigration(t, ctx, f, fake)

	err := f.runner.Run(ctx, memoMigration, feeMigration)

	require.ErrorContains(t, err, "fee write failed")
	for _, memo := range f.memos(t, ctx) {
		assert.EqualValues(t, -1, memo.MemoType, "no memo is written by a batch the other migration failed")
	}
	for _, name := range []string{memoMigration, feeMigration} {
		row := f.migrationRow(t, ctx, name)
		assert.Equal(t, data.DataMigrationInProgress, row.Status, name)
		assert.Equal(t, f.latest+1, row.CursorLedger, name)
		require.NotNil(t, row.LastError, name)
		assert.Contains(t, *row.LastError, "fee write failed", name)
	}
}

func TestRunner_RejectsANameGivenTwice(t *testing.T) {
	err := (&Runner{}).Run(context.Background(), memoMigration, memoMigration)
	require.ErrorContains(t, err, "named twice")
}

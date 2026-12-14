package datamigrations

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stellar/go-stellar-sdk/toid"
	"github.com/stellar/go-stellar-sdk/xdr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stellar/wallet-backend/internal/data"
)

const onRequestMigration = "test-on-request"

// onRequestFake is a migration turned on by running it. It sets fee_charged to 200 on
// every transaction of the ledgers it is given.
type onRequestFake struct {
	prepareErr error
}

func (*onRequestFake) Name() string     { return onRequestMigration }
func (*onRequestFake) Tables() []string { return []string{"transactions"} }

func (m *onRequestFake) Prepare(context.Context, Deps) error { return m.prepareErr }

func (*onRequestFake) Extract(_ context.Context, _ Deps, ledger xdr.LedgerCloseMeta) ([]any, error) {
	return []any{int32(ledger.LedgerSequence())}, nil
}

func (*onRequestFake) Apply(ctx context.Context, _ Deps, dbTx pgx.Tx, rows []any) error {
	ledgers := make([]int32, len(rows))
	for i, r := range rows {
		ledgers[i] = r.(int32)
	}
	_, err := dbTx.Exec(ctx, `UPDATE transactions SET fee_charged = 200 WHERE ledger_number = ANY($1)`, ledgers)
	return err
}

// secondOnRequest is another migration turned on by running it.
type secondOnRequest struct{ onRequestFake }

const secondOnRequestMigration = "zz-second-on-request"

func (*secondOnRequest) Name() string { return secondOnRequestMigration }

// A run records the request of every migration it was given before it waits for any
// boundary, so the live ingester sets them all at its next look.
func TestRunner_OnRequest_RequestsAllBeforeWaiting(t *testing.T) {
	ctx := context.Background()
	withRunnerSizes(t, 4, 4)
	f := newRunnerFixture(t, ctx)
	withOnRequest(t, &onRequestFake{})
	onRequest = append(onRequest, &secondOnRequest{})

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	errCh := make(chan error, 1)
	go func() { errCh <- f.runner.Run(runCtx, onRequestMigration, secondOnRequestMigration) }()

	// No boundary is ever set here, so the second row can only appear if the run
	// requested it while still waiting for the first.
	require.Eventually(t, func() bool {
		second, err := f.models.DataMigrations.Get(ctx, secondOnRequestMigration)
		return err == nil && second != nil
	}, 5*time.Second, 10*time.Millisecond)
	first, err := f.models.DataMigrations.Get(ctx, onRequestMigration)
	require.NoError(t, err)
	require.NotNil(t, first)
	assert.Zero(t, first.BoundaryLedger)

	cancel()
	require.ErrorIs(t, <-errCh, context.Canceled)
}

// withOnRequest registers the fake as a migration turned on by running it, and makes a
// run look for its boundary every few milliseconds.
func withOnRequest(t *testing.T, fake *onRequestFake) {
	t.Helper()
	prev, prevPoll := onRequest, boundaryPoll
	onRequest = append(slices.Clone(onRequest), fake)
	boundaryPoll = 10 * time.Millisecond
	t.Cleanup(func() { onRequest, boundaryPoll = prev, prevPoll })
}

// ledgersWithTransactions returns the fixture's ledgers that hold a transaction.
func (f *runnerFixture) ledgersWithTransactions() []uint32 {
	var ledgers []uint32
	for toID := range f.want {
		seq := uint32(toid.Parse(toID).LedgerSequence)
		if !slices.Contains(ledgers, seq) {
			ledgers = append(ledgers, seq)
		}
	}
	slices.Sort(ledgers)
	return ledgers
}

// waitForRequest waits until a run has requested the migration and returns its row.
func (f *runnerFixture) waitForRequest(ctx context.Context) (*data.DataMigration, error) {
	for {
		row, err := f.models.DataMigrations.Get(ctx, onRequestMigration)
		if err != nil || row != nil {
			return row, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func TestRunner_OnRequest_WaitsForTheBoundary(t *testing.T) {
	ctx := context.Background()
	withRunnerSizes(t, 4, 4)
	f := newRunnerFixture(t, ctx)
	withOnRequest(t, &onRequestFake{})

	// The test plays the live ingester: once the run has requested the migration, it
	// sets the boundary.
	requested := make(chan *data.DataMigration, 1)
	ingesterErr := make(chan error, 1)
	go func() {
		row, err := f.waitForRequest(ctx)
		if err == nil {
			requested <- row
			_, err = f.models.DataMigrations.SetBoundary(ctx, f.pool, onRequestMigration, f.latest+1)
		}
		ingesterErr <- err
	}()

	require.NoError(t, f.runner.Run(ctx, onRequestMigration))
	require.NoError(t, <-ingesterErr)

	first := <-requested
	assert.Equal(t, data.DataMigrationPending, first.Status)
	assert.Zero(t, first.BoundaryLedger, "the run requests the migration without a boundary")

	assert.Equal(t, f.ledgersWithTransactions(), f.ledgersWithFee(t, ctx, 200))
	row, err := f.models.DataMigrations.Get(ctx, onRequestMigration)
	require.NoError(t, err)
	assert.Equal(t, data.DataMigrationDone, row.Status)
	assert.Equal(t, f.latest+1, row.BoundaryLedger)
	assert.Equal(t, f.oldest, row.CursorLedger)
}

func TestRunner_OnRequest_PrepareErrorStopsTheRun(t *testing.T) {
	ctx := context.Background()
	withRunnerSizes(t, 4, 4)
	f := newRunnerFixture(t, ctx)
	withOnRequest(t, &onRequestFake{prepareErr: errors.New("not classified")})

	err := f.runner.Run(ctx, onRequestMigration)
	require.EqualError(t, err, onRequestMigration+": not classified")

	row, err := f.models.DataMigrations.Get(ctx, onRequestMigration)
	require.NoError(t, err)
	assert.Nil(t, row, "nothing is requested")
	assert.Zero(t, f.factoryCalls)
}

// A redo rewrites every ledger ingested so far: the ones below the boundary and the ones
// live ingestion wrote from the boundary on.
func TestRunner_OnRequest_RedoWalksADoneMigrationAgain(t *testing.T) {
	ctx := context.Background()
	withRunnerSizes(t, 4, 4)
	f := newRunnerFixture(t, ctx)
	withOnRequest(t, &onRequestFake{})
	boundary := f.oldest + 4
	require.NoError(t, f.models.DataMigrations.InsertIfMissing(ctx, f.pool, onRequestMigration, data.DataMigrationDone, boundary))

	require.NoError(t, f.runner.Run(ctx, onRequestMigration))
	assert.Empty(t, f.ledgersWithFee(t, ctx, 200), "a done migration is skipped")

	f.runner.Redo = true
	require.NoError(t, f.runner.Run(ctx, onRequestMigration))
	assert.Equal(t, f.ledgersWithTransactions(), f.ledgersWithFee(t, ctx, 200))
	row, err := f.models.DataMigrations.Get(ctx, onRequestMigration)
	require.NoError(t, err)
	assert.Equal(t, data.DataMigrationDone, row.Status)
	assert.Equal(t, boundary, row.BoundaryLedger)
	assert.Equal(t, f.oldest, row.CursorLedger)
}

// A redo of a migration that is not done continues it from its cursor, so running the
// same command again after a failure keeps the progress of the earlier run.
func TestRunner_OnRequest_RedoContinuesAnUnfinishedMigration(t *testing.T) {
	for _, status := range []string{data.DataMigrationPending, data.DataMigrationInProgress} {
		t.Run(status, func(t *testing.T) {
			ctx := context.Background()
			withRunnerSizes(t, 4, 4)
			f := newRunnerFixture(t, ctx)
			withOnRequest(t, &onRequestFake{})
			cursor := f.oldest + 6
			require.NoError(t, f.models.DataMigrations.InsertIfMissing(ctx, f.pool, onRequestMigration, data.DataMigrationPending, f.latest+1))
			require.NoError(t, f.models.DataMigrations.Advance(ctx, onRequestMigration, cursor))
			if status == data.DataMigrationInProgress {
				require.NoError(t, f.models.DataMigrations.Start(ctx, onRequestMigration))
			}

			f.runner.Redo = true
			require.NoError(t, f.runner.Run(ctx, onRequestMigration))

			var below []uint32
			for _, seq := range f.ledgersWithTransactions() {
				if seq < cursor {
					below = append(below, seq)
				}
			}
			assert.Equal(t, below, f.ledgersWithFee(t, ctx, 200), "only the ledgers below the cursor are written")
			row := f.migrationRow(t, ctx, onRequestMigration)
			assert.Equal(t, data.DataMigrationDone, row.Status)
			assert.Equal(t, f.latest+1, row.BoundaryLedger)
			assert.Equal(t, f.oldest, row.CursorLedger)
		})
	}
}

func TestRunner_RedoOfADatedMigrationIsAnError(t *testing.T) {
	ctx := context.Background()
	withRunnerSizes(t, 4, 4)
	f := newRunnerFixture(t, ctx)
	f.runner.Redo = true

	err := f.runner.Run(ctx, memoMigration)
	require.ErrorContains(t, err, "cannot be redone")
	assert.Zero(t, f.factoryCalls)
	row := f.row(t, ctx)
	assert.Equal(t, data.DataMigrationPending, row.Status)
	assert.Equal(t, f.latest+1, row.CursorLedger)
}

// A run that is refused for any of its names requests none of them.
func TestRunner_OnRequest_RefusedRunRequestsNothing(t *testing.T) {
	testCases := []struct {
		name    string
		redo    bool
		names   []string
		wantErr string
	}{
		{name: "redo_of_a_dated_migration", redo: true, names: []string{onRequestMigration, memoMigration}, wantErr: "cannot be redone"},
		{name: "unknown_name", names: []string{onRequestMigration, "no-such-migration"}, wantErr: "unknown data migration"},
		{name: "named_twice", names: []string{onRequestMigration, onRequestMigration}, wantErr: "named twice"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			withRunnerSizes(t, 4, 4)
			f := newRunnerFixture(t, ctx)
			withOnRequest(t, &onRequestFake{})
			f.runner.Redo = tc.redo

			err := f.runner.Run(ctx, tc.names...)
			require.ErrorContains(t, err, tc.wantErr)

			row, err := f.models.DataMigrations.Get(ctx, onRequestMigration)
			require.NoError(t, err)
			assert.Nil(t, row, "nothing is requested")
			assert.Zero(t, f.factoryCalls)
		})
	}
}

// A run that waits for its boundary ledger does not hold the lock: a backfill or another
// run can take it meanwhile.
func TestRunner_OnRequest_WaitingDoesNotHoldTheLock(t *testing.T) {
	ctx := context.Background()
	withRunnerSizes(t, 4, 4)
	f := newRunnerFixture(t, ctx)
	withOnRequest(t, &onRequestFake{})

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	errCh := make(chan error, 1)
	go func() { errCh <- f.runner.Run(runCtx, onRequestMigration) }()

	_, err := f.waitForRequest(ctx)
	require.NoError(t, err)
	_, unlock, err := AcquireLock(ctx, f.pool)
	require.NoError(t, err, "the waiting run should not hold the lock")
	unlock()

	cancel()
	require.ErrorIs(t, <-errCh, context.Canceled)
}

func TestRunner_OnRequest_CancelWhileWaiting(t *testing.T) {
	ctx := context.Background()
	withRunnerSizes(t, 4, 4)
	f := newRunnerFixture(t, ctx)
	withOnRequest(t, &onRequestFake{})

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		// Cancel once the run is waiting; no boundary is ever set.
		if _, err := f.waitForRequest(runCtx); err == nil {
			cancel()
		}
	}()

	err := f.runner.Run(runCtx, onRequestMigration)
	require.ErrorIs(t, err, context.Canceled)
	assert.Zero(t, f.factoryCalls)

	row, err := f.models.DataMigrations.Get(ctx, onRequestMigration)
	require.NoError(t, err)
	require.NotNil(t, row)
	assert.Equal(t, data.DataMigrationPending, row.Status)
	assert.Zero(t, row.BoundaryLedger, "the row stays requested")
	assert.Nil(t, row.LastError)
}

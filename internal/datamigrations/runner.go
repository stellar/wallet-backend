package datamigrations

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stellar/go-stellar-sdk/ingest/ledgerbackend"
	"github.com/stellar/go-stellar-sdk/support/log"
	"golang.org/x/sync/errgroup"

	"github.com/stellar/wallet-backend/internal/data"
	"github.com/stellar/wallet-backend/internal/db"
	"github.com/stellar/wallet-backend/internal/metrics"
	"github.com/stellar/wallet-backend/internal/utils"
)

const sliceAttempts = 3

var (
	sliceLedgers uint32 = 10_000
	flushLedgers uint32 = 1_000
	retryWait           = 10 * time.Second
	// ReindexWait is how long the last recompressed chunks wait for their index rebuild.
	ReindexWait = 30 * time.Second
)

// writeSettings are set on every transaction a migration's Apply writes in.
var writeSettings = []string{
	// A batch decompresses more rows than TimescaleDB allows one transaction by default.
	"SET LOCAL timescaledb.max_tuples_decompressed_per_dml_transaction = 0",
	// A connection caches its statements, and from a statement's sixth execution
	// PostgreSQL may run it with a generic plan. A generic plan has no values to exclude
	// chunks with, so it targets every chunk of the hypertable.
	"SET LOCAL plan_cache_mode = force_custom_plan",
}

// boundaryPoll is how often a run looks for the boundary ledger it is waiting for.
var boundaryPoll = time.Second

// boundaryWaitLog is how often a run that waits for its boundary ledger logs that it waits.
const boundaryWaitLog = time.Minute

// ConnsBesidesWorkers is how many pool connections a run holds at once besides one writer
// per worker: the advisory-lock session, held for the whole run, and the recompressor. The
// cursor and oldest-ledger reads run between slices, while no worker writes.
const ConnsBesidesWorkers = 2

// errNotRecorded means the live ingester has not recorded the migration yet, so its
// boundary ledger is unknown.
var errNotRecorded = errors.New("data migration is not recorded yet: start the upgraded ingester first, then run it again")

// lockID is the advisory lock every data migration run takes. Changing the key stops
// excluding runs of older builds.
func lockID() int {
	h := fnv.New64a()
	h.Write([]byte("wallet-backend-data-migrate"))
	return int(h.Sum64())
}

// ErrLocked means another process holds the lock that every writer of old history takes.
var ErrLocked = errors.New("another data migration or a backfill is running")

// AcquireLock takes the lock that every process writing rows of already-ingested ledgers
// holds while it writes: a data migration run and a backfill. Only one of them runs at a
// time, so two processes never write the same compressed chunk in separate transactions.
// It returns ErrLocked when another process has the lock. The lock lives as long as its
// connection's session, which unlock closes.
//
// check reports whether that session is still alive, which means the lock is still held:
// nothing unlocks it but unlock. A database failover ends the session on the server
// without this process seeing the connection drop, which releases the lock while the
// process goes on writing through other pool connections.
func AcquireLock(ctx context.Context, pool *pgxpool.Pool) (check func(context.Context) error, unlock func(), err error) {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("acquiring the lock connection: %w", err)
	}
	unlock = func() {
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if closeErr := conn.Hijack().Close(closeCtx); closeErr != nil {
			log.Ctx(ctx).Warnf("closing the data migration lock connection: %v", closeErr)
		}
	}
	locked, err := db.AcquireAdvisoryLock(ctx, conn, lockID())
	if err != nil {
		unlock()
		return nil, nil, fmt.Errorf("acquiring the data migration lock: %w", err)
	}
	if !locked {
		unlock()
		return nil, nil, ErrLocked
	}
	check = func(probeCtx context.Context) error {
		var one int
		if probeErr := conn.QueryRow(probeCtx, "SELECT 1").Scan(&one); probeErr != nil {
			return fmt.Errorf("the data migration lock session is no longer alive, so another run may hold the lock: %w", probeErr)
		}
		return nil
	}
	return check, unlock, nil
}

// PrepareWriteTx sets what a transaction needs before it writes rows of already-ingested
// ledgers, which can be in compressed chunks (see writeSettings).
func PrepareWriteTx(ctx context.Context, dbTx pgx.Tx) error {
	for _, setting := range writeSettings {
		if _, err := dbTx.Exec(ctx, setting); err != nil {
			return fmt.Errorf("%s: %w", setting, err)
		}
	}
	return nil
}

// Runner walks one or more migrations over the ledgers below their boundaries.
//
// The walk is newest-first in slices, so recent history is rewritten first. A slice is
// split between the workers, each rewriting its own ledger range. A worker reads its range
// through a fresh backend (the SDK backends accept a single PrepareRange) and applies its
// rows every flushLedgers ledgers to bound memory, reading the next batch while one is
// written. The cursor moves once the whole slice has committed, so an interrupted run
// redoes at most one slice. A compressed chunk the walk wrote to is recompressed once the
// walk has passed it, while the walk goes on, so only the chunks of a few slices hold
// decompressed rows at a time.
//
// Live ingestion only writes ledgers from the boundary on and the walk only writes
// ledgers below it, so the two need no coordination.
type Runner struct {
	Deps
	// BackendFactory returns a new ledger backend for one bounded range.
	BackendFactory func(ctx context.Context) (ledgerbackend.LedgerBackend, error)
	Metrics        *metrics.DataMigrationMetrics
	// Workers is how many workers rewrite a slice at once; below 1 means 1. Each worker
	// reads and writes its own part of the slice, so the load on the ledger source and
	// on the database grows with it.
	Workers int
	// Redo writes a done migration again for every ledger ingested so far. A migration
	// that is not done is continued from its cursor, so running the same command again
	// after a failure does not throw away the progress of an earlier redo. Only migrations
	// that are turned on by running them can be redone.
	Redo bool
}

// Run walks the named migrations to completion in one walk, so each ledger is read once
// for all of them. A migration that is already done is skipped. It returns nil when every
// named migration is done and an error otherwise; the next Run resumes from the recorded
// cursors. Once it holds the lock, it records any error it returns as the last error of
// every migration it was walking, unless ctx was cancelled.
func (r *Runner) Run(ctx context.Context, names ...string) error {
	migrations, err := CheckNames(names, r.Redo)
	if err != nil {
		return err
	}

	// Every name and every migration's condition is checked before the first request, so
	// a refused run has requested nothing.
	for _, migration := range migrations {
		if preparer, ok := migration.(Preparer); ok && IsOnRequest(migration.Name()) {
			if err = preparer.Prepare(ctx, r.Deps); err != nil {
				return fmt.Errorf("%s: %w", migration.Name(), err)
			}
		}
	}
	// Every request is recorded before the run waits for any boundary, so the live
	// ingester sets them all at its next look and the run waits once.
	for _, migration := range migrations {
		if IsOnRequest(migration.Name()) {
			if err := r.request(ctx, migration); err != nil {
				return err
			}
		}
	}
	for _, migration := range migrations {
		if IsOnRequest(migration.Name()) {
			if err := r.waitForBoundary(ctx, migration.Name()); err != nil {
				return err
			}
		}
	}

	checkLock, unlock, err := AcquireLock(ctx, r.Models.DB)
	if err != nil {
		return err
	}
	defer unlock()

	var targets []*target
	for _, migration := range migrations {
		name := migration.Name()
		row, loadErr := r.loadRow(ctx, migration)
		if loadErr != nil {
			return loadErr
		}
		if row.Status == data.DataMigrationDone {
			log.Ctx(ctx).Infof("data migration %s is already done", name)
			continue
		}
		targets = append(targets, &target{Migration: migration, cursor: row.CursorLedger})
	}
	if len(targets) == 0 {
		return nil
	}

	if err = r.walk(ctx, targets, checkLock); err != nil {
		// A cancelled run (SIGTERM) did not fail: the next run resumes.
		if ctx.Err() == nil {
			for _, t := range targets {
				if setErr := r.Models.DataMigrations.SetError(ctx, t.Name(), err.Error()); setErr != nil {
					log.Ctx(ctx).Errorf("%v", setErr)
				}
			}
		}
		return err
	}
	return nil
}

// CheckNames returns the named migrations, or an error when a name is unknown, is given
// twice, or, with redo, names a migration that cannot be redone. Run calls it before it
// does anything, and a caller can call it to refuse a run before its own preparation.
func CheckNames(names []string, redo bool) ([]Migration, error) {
	migrations := make([]Migration, 0, len(names))
	for _, name := range names {
		migration, ok := Find(name)
		if !ok {
			return nil, fmt.Errorf("unknown data migration %q", name)
		}
		if slices.ContainsFunc(migrations, func(m Migration) bool { return m.Name() == name }) {
			return nil, fmt.Errorf("data migration %q is named twice", name)
		}
		if redo && !IsOnRequest(name) {
			return nil, fmt.Errorf("data migration %s cannot be redone: a correction to it is a new data migration", name)
		}
		migrations = append(migrations, migration)
	}
	return migrations, nil
}

// request records the request for a migration that is turned on by running it, if the
// migration has no row. It runs before the lock is taken.
func (r *Runner) request(ctx context.Context, migration Migration) error {
	name := migration.Name()
	if err := r.Models.DataMigrations.Request(ctx, name); err != nil {
		return fmt.Errorf("requesting %s: %w", name, err)
	}
	return nil
}

// waitForBoundary waits until the live ingester has set the boundary ledger of a
// requested migration, with no time limit, and logs once a minute while it waits. It
// runs before the lock is taken, so a run that is waiting keeps no backfill and no other
// run out.
func (r *Runner) waitForBoundary(ctx context.Context, name string) error {
	var loggedAt time.Time
	for {
		row, err := r.Models.DataMigrations.Get(ctx, name)
		if err != nil {
			return fmt.Errorf("loading the row of %s: %w", name, err)
		}
		if row != nil && row.BoundaryLedger > 0 {
			return nil
		}
		if time.Since(loggedAt) >= boundaryWaitLog {
			log.Ctx(ctx).Infof("data migration %s: waiting for the live ingester to set its boundary ledger. The live ingester must be running this release; it sets the boundary when it starts and after each batch of ledgers it writes", name)
			loggedAt = time.Now()
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for the boundary ledger of %s: %w", name, ctx.Err())
		case <-time.After(boundaryPoll):
		}
	}
}

// loadRow returns the migration's row, ready to walk from. A dated migration must have
// been recorded by the live ingester. A migration that is turned on by running it has its
// row and boundary by the time the lock is taken; with Redo a done migration's cursor is
// put above the latest ingested ledger first.
func (r *Runner) loadRow(ctx context.Context, migration Migration) (*data.DataMigration, error) {
	name := migration.Name()
	row, err := r.Models.DataMigrations.Get(ctx, name)
	if err != nil {
		return nil, fmt.Errorf("loading the row of %s: %w", name, err)
	}
	if row == nil {
		return nil, fmt.Errorf("%s: %w", name, errNotRecorded)
	}
	if !r.Redo {
		return row, nil
	}
	if row.Status != data.DataMigrationDone {
		log.Ctx(ctx).Infof("data migration %s is not done: the redo continues the unfinished run from ledger %d", name, row.CursorLedger)
		return row, nil
	}
	// A redo also rewrites the ledgers live ingestion wrote from the boundary on: every
	// ledger ingested so far. Live ingestion goes on writing the ledgers after them.
	latest, err := r.Models.IngestStore.Get(ctx, data.LatestLedgerCursorName)
	if err != nil {
		return nil, fmt.Errorf("reading latest ingested ledger: %w", err)
	}
	from := max(row.BoundaryLedger, latest+1)
	if err = r.Models.DataMigrations.Restart(ctx, name, from); err != nil {
		return nil, fmt.Errorf("restarting %s: %w", name, err)
	}
	row.Status, row.CursorLedger = data.DataMigrationPending, from
	return row, nil
}

// target is one migration of a run and the cursor it has reached. A ledger is rewritten
// for a target only while it is below the target's cursor, so migrations that start a run
// at different cursors share one walk: each joins when the walk reaches its cursor.
type target struct {
	Migration
	cursor uint32
}

// targetNames is the targets' names for log lines and errors.
func targetNames(targets []*target) string {
	names := make([]string, len(targets))
	for i, t := range targets {
		names[i] = t.Name()
	}
	return strings.Join(names, ", ")
}

// walk rewrites the ledgers from the highest cursor down to the oldest ingested ledger,
// recompresses the chunks it wrote, and marks every target done. It calls checkLock before
// each slice and stops when it fails.
func (r *Runner) walk(ctx context.Context, targets []*target, checkLock func(context.Context) error) error {
	name := targetNames(targets)
	var cursor uint32
	var tables []string
	for _, t := range targets {
		cursor = max(cursor, t.cursor)
		for _, table := range t.Tables() {
			if !slices.Contains(tables, table) {
				tables = append(tables, table)
			}
		}
	}

	floor, err := r.Models.IngestStore.Get(ctx, data.OldestLedgerCursorName)
	if err != nil {
		return fmt.Errorf("reading oldest ingested ledger: %w", err)
	}
	if cursor > floor {
		// The oldest ledger is the hardest for the source to serve; without it the walk
		// could not finish.
		if err = r.checkSource(ctx, floor); err != nil {
			return fmt.Errorf("the ledger backend cannot serve the oldest ingested ledger %d (history older than the RPC retention window needs --ledger-backend-type=datastore): %w", floor, err)
		}
	}
	for _, t := range targets {
		if err = r.Models.DataMigrations.Start(ctx, t.Name()); err != nil {
			return fmt.Errorf("marking the run in progress: %w", err)
		}
		r.Metrics.Cursor.WithLabelValues(t.Name()).Set(float64(t.cursor))
	}

	// Chunks compressed before the walk; each is handed to the recompressor once the walk
	// has passed its start, and recompressed if the walk wrote to it. The live chunk is
	// never compressed, so it is never in this list.
	compressed, err := data.ListCompressedChunks(ctx, r.Models.DB, tables)
	if err != nil {
		return fmt.Errorf("listing chunks to recompress: %w", err)
	}
	log.Ctx(ctx).Infof("data migration %s: rewriting ledgers [%d, %d] newest-first, %d compressed chunks to check", name, floor, cursor-1, len(compressed))

	// Chunks the walk has passed are recompressed off the walk, so the next slice does
	// not wait for them.
	recompress := r.startRecompressor(ctx)
	defer recompress.stop()

	for cursor > floor {
		hi := cursor - 1
		lo := floor
		// A slice gives every worker sliceLedgers ledgers.
		if span := sliceLedgers * uint32(r.workers()); cursor-floor > span {
			lo = cursor - span
		}

		if err = checkLock(ctx); err != nil {
			return err
		}
		start := time.Now()
		loClosedAt, err := r.runSlice(ctx, targets, lo, hi)
		if err != nil {
			return err
		}
		log.Ctx(ctx).Infof("data migration %s: ledgers [%d, %d] done in %s", name, lo, hi, time.Since(start).Round(time.Millisecond))

		for len(compressed) > 0 && !compressed[0].RangeStart.Before(loClosedAt) {
			if err := recompress.add(compressed[0].Name); err != nil {
				return fmt.Errorf("recompressing a chunk the walk has passed: %w", err)
			}
			compressed = compressed[1:]
		}

		cursor = lo
		// Retention raises the floor and a gap backfill lowers it while the walk runs.
		floor, err = r.Models.IngestStore.Get(ctx, data.OldestLedgerCursorName)
		if err != nil {
			return fmt.Errorf("reading oldest ingested ledger: %w", err)
		}
	}

	// The chunk holding the oldest ledger starts before any slice's lowest close time, so
	// it is recompressed here. The migration is done once every chunk is recompressed.
	for _, c := range compressed {
		if err := recompress.add(c.Name); err != nil {
			return fmt.Errorf("recompressing the remaining chunks: %w", err)
		}
	}
	if err := recompress.finish(); err != nil {
		return fmt.Errorf("recompressing the remaining chunks: %w", err)
	}
	for _, t := range targets {
		if err := r.Models.DataMigrations.MarkDone(ctx, t.Name()); err != nil {
			return fmt.Errorf("recording completion: %w", err)
		}
	}
	log.Ctx(ctx).Infof("data migration %s: done down to ledger %d", name, cursor)
	return nil
}

// recompressor recompresses the chunks the walk has passed, one at a time, while the walk
// goes on. A chunk is only handed to it once the cursor is below the whole chunk, so no
// worker writes to it again.
//
// A chunk is recompressed only when it is partially compressed, which a write to a
// compressed chunk makes it, and its indexes are rebuilt only when this run recompressed
// it. A chunk the walk did not write to (above the boundary, below the floor, or finished
// by an earlier run) costs one status check. So a run that stops after recompressing a
// chunk but before its delayed index rebuild leaves that chunk with its grown indexes: the
// next run finds it fully compressed and skips it.
type recompressor struct {
	// chunks is the backlog. Its capacity bounds how many passed chunks hold decompressed
	// rows: a full backlog holds the walk until a chunk is recompressed.
	chunks chan string
	cancel context.CancelFunc
	done   chan struct{}
	err    error // set before done closes
}

func (r *Runner) startRecompressor(ctx context.Context) *recompressor {
	ctx, cancel := context.WithCancel(ctx)
	rc := &recompressor{chunks: make(chan string, 4*r.workers()), cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(rc.done)
		// A chunk's indexes are rebuilt after the next chunk is recompressed: a rebuild
		// still indexes rows deleted after the oldest snapshot anyone holds, and a
		// standby reports its snapshot only every few seconds, so a rebuild straight
		// after recompression keeps most of what it should drop.
		previous := ""
		for open := true; open; {
			var chunk string
			select {
			case <-ctx.Done():
				rc.err = ctx.Err()
				return
			case chunk, open = <-rc.chunks:
			}
			if !open {
				break
			}
			recompressed, err := data.RecompressChunk(ctx, r.Models.DB, chunk)
			if err != nil {
				rc.err = err
				return
			}
			if !recompressed {
				continue
			}
			if previous != "" {
				r.reindex(ctx, previous)
			}
			previous = chunk
		}
		if previous != "" {
			select {
			case <-ctx.Done():
				rc.err = ctx.Err()
				return
			case <-time.After(ReindexWait):
			}
			r.reindex(ctx, previous)
		}
	}()
	return rc
}

// add queues a chunk, waiting while the backlog is full. It fails once a recompression
// has failed.
func (rc *recompressor) add(chunk string) error {
	select {
	case rc.chunks <- chunk:
		return nil
	case <-rc.done:
		return rc.err
	}
}

// finish waits for the backlog to drain and returns the first recompression error.
func (rc *recompressor) finish() error {
	close(rc.chunks)
	<-rc.done
	return rc.err
}

// stop abandons the backlog: a recompression in flight is cancelled. The chunks left
// partly decompressed are recompressed by the next run, which checks every chunk above its
// cursor.
func (rc *recompressor) stop() {
	rc.cancel()
	<-rc.done
}

// reindex rebuilds the indexes of a chunk the walk rewrote and recompressed. The rewritten
// rows grew them and recompression does not shrink them. A rebuild that fails, for
// example because it cannot take its lock, is logged and skipped: it only costs disk.
func (r *Runner) reindex(ctx context.Context, chunk string) {
	if err := data.ReindexChunk(ctx, r.Models.DB, chunk); err != nil {
		log.Ctx(ctx).Warnf("data migration: %v; its indexes keep their grown size", err)
	}
}

// workers is the number of workers a slice is split between.
func (r *Runner) workers() int {
	return max(r.Workers, 1)
}

// runSlice rewrites ledgers [lo, hi] and moves the cursors to lo, trying up to
// sliceAttempts times. It returns lo's close time, the lowest ledger_created_at written.
func (r *Runner) runSlice(ctx context.Context, targets []*target, lo, hi uint32) (time.Time, error) {
	name := targetNames(targets)
	var err error
	for attempt := 1; attempt <= sliceAttempts; attempt++ {
		var loClosedAt time.Time
		loClosedAt, err = r.rewriteSlice(ctx, targets, lo, hi)
		if err == nil {
			return loClosedAt, nil
		}
		if ctx.Err() != nil {
			return time.Time{}, fmt.Errorf("data migration %s interrupted at ledgers [%d, %d]: %w", name, lo, hi, ctx.Err())
		}
		for _, t := range targets {
			r.Metrics.ErrorsTotal.WithLabelValues(t.Name()).Inc()
		}
		log.Ctx(ctx).Errorf("data migration %s: ledgers [%d, %d], attempt %d of %d: %v", name, lo, hi, attempt, sliceAttempts, err)
		if attempt < sliceAttempts {
			select {
			case <-ctx.Done():
				return time.Time{}, fmt.Errorf("data migration %s interrupted at ledgers [%d, %d]: %w", name, lo, hi, ctx.Err())
			case <-time.After(retryWait):
			}
		}
	}
	return time.Time{}, fmt.Errorf("data migration %s: ledgers [%d, %d] failed %d times: %w", name, lo, hi, sliceAttempts, err)
}

// rewriteSlice splits ledgers [lo, hi] into one contiguous range per worker, rewrites the
// ranges at the same time, and moves the cursors to lo once every worker has committed. A
// worker that fails stops the others; the cursors stay, so the next attempt redoes the whole slice. It
// returns lo's close time.
//
// A batch is written for every target in one transaction, so a target whose write fails
// rolls the batch back for all of them.
func (r *Runner) rewriteSlice(ctx context.Context, targets []*target, lo, hi uint32) (time.Time, error) {
	apply := func(rows [][]any, from, to time.Time) error {
		var tables []string
		for i, t := range targets {
			if len(rows[i]) == 0 {
				continue
			}
			for _, table := range t.Tables() {
				if !slices.Contains(tables, table) {
					tables = append(tables, table)
				}
			}
		}
		if len(tables) == 0 {
			return nil
		}
		return db.RunInTransaction(ctx, r.Models.DB, func(dbTx pgx.Tx) error {
			if err := PrepareWriteTx(ctx, dbTx); err != nil {
				return err
			}
			// Workers write different ledgers, but ledgers of one day share a chunk.
			if err := data.LockChunksForWrite(ctx, dbTx, tables, from, to); err != nil {
				return fmt.Errorf("locking the chunks to write: %w", err)
			}
			for i, t := range targets {
				if len(rows[i]) == 0 {
					continue
				}
				if err := t.Apply(ctx, r.Deps, dbTx, rows[i]); err != nil {
					return fmt.Errorf("applying %s rows: %w", t.Name(), err)
				}
			}
			return nil
		})
	}

	// cursor_ledger is an INTEGER column, so ledger numbers here stay below 2^31 and
	// this arithmetic cannot overflow uint32.
	ledgers := hi - lo + 1
	workers := min(uint32(r.workers()), ledgers)
	perWorker := (ledgers + workers - 1) / workers

	var loClosedAt time.Time
	group, groupCtx := errgroup.WithContext(ctx)
	for rangeLo := lo; rangeLo <= hi; rangeLo += perWorker {
		from, to := rangeLo, min(rangeLo+perWorker-1, hi)
		group.Go(func() error {
			closedAt, err := r.readLedgers(groupCtx, targets, from, to, apply)
			if from == lo {
				loClosedAt = closedAt
			}
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return time.Time{}, err //nolint:wrapcheck // readLedgers names the worker's range
	}

	// A target whose cursor is at or below lo took no part in this slice.
	for _, t := range targets {
		if t.cursor <= lo {
			continue
		}
		if err := r.Models.DataMigrations.Advance(ctx, t.Name(), lo); err != nil {
			return time.Time{}, fmt.Errorf("moving the cursor: %w", err)
		}
		t.cursor = lo
		r.Metrics.Cursor.WithLabelValues(t.Name()).Set(float64(lo))
	}
	return loClosedAt, nil
}

// checkSource reads one ledger through a fresh backend, to prove the source can serve it.
func (r *Runner) checkSource(ctx context.Context, seq uint32) error {
	backend, err := r.BackendFactory(ctx)
	if err != nil {
		return fmt.Errorf("creating ledger backend: %w", err)
	}
	defer utils.DeferredClose(ctx, backend, "closing data migration ledger backend")
	if err := backend.PrepareRange(ctx, ledgerbackend.BoundedRange(seq, seq)); err != nil {
		return fmt.Errorf("preparing ledger range: %w", err)
	}
	if _, err := backend.GetLedger(ctx, seq); err != nil {
		return fmt.Errorf("fetching ledger %d: %w", seq, err)
	}
	return nil
}

// readLedgers reads ledgers [lo, hi] through a fresh bounded backend and hands the
// extracted rows, one list per target, to flush every flushLedgers ledgers. A ledger is
// extracted for a target only when it is below the target's cursor. It returns lo's close
// time.
//
// Reading and writing overlap: while flush writes one batch, the next is read and
// extracted. flush calls never overlap each other, so the database still sees one
// writer. At most three batches are in memory: one being written, one waiting, one
// being read.
func (r *Runner) readLedgers(ctx context.Context, targets []*target, lo, hi uint32, flush func(rows [][]any, from, to time.Time) error) (time.Time, error) {
	backend, err := r.BackendFactory(ctx)
	if err != nil {
		return time.Time{}, fmt.Errorf("creating ledger backend: %w", err)
	}
	defer utils.DeferredClose(ctx, backend, "closing data migration ledger backend")
	if err := backend.PrepareRange(ctx, ledgerbackend.BoundedRange(lo, hi)); err != nil {
		return time.Time{}, fmt.Errorf("preparing ledger range: %w", err)
	}

	type batch struct {
		rows            [][]any // indexed like targets
		from, to        uint32
		fromClosedAt    time.Time
		throughClosedAt time.Time
	}
	batches := make(chan batch, 1)
	group, groupCtx := errgroup.WithContext(ctx)

	var loClosedAt time.Time
	group.Go(func() error {
		defer close(batches)
		rows := make([][]any, len(targets))
		flushFrom := lo
		var flushFromClosedAt time.Time
		for seq := lo; seq <= hi; seq++ {
			meta, err := backend.GetLedger(groupCtx, seq)
			if err != nil {
				return fmt.Errorf("fetching ledger %d: %w", seq, err)
			}
			if seq == lo {
				loClosedAt = meta.ClosedAt()
			}
			if seq == flushFrom {
				flushFromClosedAt = meta.ClosedAt()
			}
			for i, t := range targets {
				if seq >= t.cursor {
					continue
				}
				extracted, err := t.Extract(groupCtx, r.Deps, meta)
				if err != nil {
					return fmt.Errorf("extracting ledger %d for %s: %w", seq, t.Name(), err)
				}
				rows[i] = append(rows[i], extracted...)
			}

			if seq == hi || seq-flushFrom+1 >= flushLedgers {
				select {
				case batches <- batch{rows: rows, from: flushFrom, to: seq, fromClosedAt: flushFromClosedAt, throughClosedAt: meta.ClosedAt()}:
				case <-groupCtx.Done():
					return groupCtx.Err()
				}
				rows = make([][]any, len(targets))
				flushFrom = seq + 1
			}
		}
		return nil
	})
	group.Go(func() error {
		for b := range batches {
			// A failed read ends the slice; nothing more of it is written.
			if groupCtx.Err() != nil {
				return groupCtx.Err()
			}
			if err := flush(b.rows, b.fromClosedAt, b.throughClosedAt); err != nil {
				return fmt.Errorf("writing ledgers [%d, %d]: %w", b.from, b.to, err)
			}
		}
		return nil
	})
	if err := group.Wait(); err != nil {
		return time.Time{}, fmt.Errorf("reading and writing ledgers [%d, %d]: %w", lo, hi, err)
	}
	return loClosedAt, nil
}

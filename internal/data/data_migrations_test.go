package data

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stellar/wallet-backend/internal/db"
	"github.com/stellar/wallet-backend/internal/db/dbtest"
)

func Test_DataMigrationModel(t *testing.T) {
	dbt := dbtest.Open(t)
	defer dbt.Close()
	ctx := context.Background()
	pool, err := db.OpenDBConnectionPool(ctx, dbt.DSN)
	require.NoError(t, err)
	defer pool.Close()
	m := &DataMigrationModel{DB: pool}

	get := func(t *testing.T, name string) *DataMigration {
		t.Helper()
		row, err := m.Get(ctx, name)
		require.NoError(t, err)
		require.NotNil(t, row)
		return row
	}
	advance := func(t *testing.T, name string, cursor uint32) {
		t.Helper()
		require.NoError(t, m.Advance(ctx, name, cursor))
	}

	t.Run("get_returns_nil_when_missing", func(t *testing.T) {
		row, err := m.Get(ctx, "missing")
		require.NoError(t, err)
		assert.Nil(t, row)
	})

	t.Run("insert_if_missing_keeps_the_first_boundary", func(t *testing.T) {
		require.NoError(t, m.InsertIfMissing(ctx, pool, "pending-mig", DataMigrationPending, 500))
		require.NoError(t, m.InsertIfMissing(ctx, pool, "pending-mig", DataMigrationDone, 900))

		row := get(t, "pending-mig")
		assert.Equal(t, DataMigrationPending, row.Status)
		assert.Equal(t, uint32(500), row.BoundaryLedger)
		assert.Equal(t, uint32(500), row.CursorLedger)
		assert.Nil(t, row.StartedAt)
		assert.Nil(t, row.FinishedAt, "a pending row is not finished")
		assert.Nil(t, row.LastError)
	})

	t.Run("insert_if_missing_as_done_sets_finished_at", func(t *testing.T) {
		require.NoError(t, m.InsertIfMissing(ctx, pool, "done-mig", DataMigrationDone, 700))

		row := get(t, "done-mig")
		assert.Equal(t, DataMigrationDone, row.Status)
		assert.Equal(t, uint32(700), row.BoundaryLedger)
		assert.NotNil(t, row.FinishedAt)
	})

	t.Run("advance_never_raises_the_cursor", func(t *testing.T) {
		require.NoError(t, m.InsertIfMissing(ctx, pool, "advance-mig", DataMigrationPending, 500))

		advance(t, "advance-mig", 400)
		assert.Equal(t, uint32(400), get(t, "advance-mig").CursorLedger)
		advance(t, "advance-mig", 450)
		assert.Equal(t, uint32(400), get(t, "advance-mig").CursorLedger, "a higher cursor is ignored")
		assert.Equal(t, uint32(500), get(t, "advance-mig").BoundaryLedger)
	})

	t.Run("start_set_error_mark_done", func(t *testing.T) {
		const name = "lifecycle-mig"
		require.NoError(t, m.InsertIfMissing(ctx, pool, name, DataMigrationPending, 500))

		require.NoError(t, m.Start(ctx, name))
		row := get(t, name)
		assert.Equal(t, DataMigrationInProgress, row.Status)
		require.NotNil(t, row.StartedAt)
		firstStart := *row.StartedAt

		require.NoError(t, m.SetError(ctx, name, "slice failed"))
		row = get(t, name)
		assert.Equal(t, DataMigrationInProgress, row.Status, "an error leaves the run resumable")
		require.NotNil(t, row.LastError)
		assert.Equal(t, "slice failed", *row.LastError)

		// A later run keeps the first start time and clears the error.
		time.Sleep(10 * time.Millisecond)
		require.NoError(t, m.Start(ctx, name))
		row = get(t, name)
		assert.Nil(t, row.LastError)
		require.NotNil(t, row.StartedAt)
		assert.True(t, firstStart.Equal(*row.StartedAt))

		require.NoError(t, m.SetError(ctx, name, "slice failed again"))
		require.NoError(t, m.MarkDone(ctx, name))
		row = get(t, name)
		assert.Equal(t, DataMigrationDone, row.Status)
		assert.NotNil(t, row.FinishedAt)
		assert.Nil(t, row.LastError)
	})

	t.Run("list_orders_by_name", func(t *testing.T) {
		rows, err := m.List(ctx)
		require.NoError(t, err)
		names := make([]string, len(rows))
		for i, r := range rows {
			names[i] = r.Name
		}
		assert.Equal(t, []string{"advance-mig", "done-mig", "lifecycle-mig", "pending-mig"}, names)
	})

	t.Run("request_set_boundary_restart", func(t *testing.T) {
		const name = "requested-mig"
		require.NoError(t, m.Request(ctx, name))
		row := get(t, name)
		assert.Equal(t, DataMigrationPending, row.Status)
		assert.Zero(t, row.BoundaryLedger, "a requested migration has no boundary")
		assert.Zero(t, row.CursorLedger)

		set, err := m.SetBoundary(ctx, pool, name, 500)
		require.NoError(t, err)
		assert.True(t, set)
		row = get(t, name)
		assert.Equal(t, uint32(500), row.BoundaryLedger)
		assert.Equal(t, uint32(500), row.CursorLedger)

		set, err = m.SetBoundary(ctx, pool, name, 900)
		require.NoError(t, err)
		assert.False(t, set, "a row with a boundary keeps it")
		assert.Equal(t, uint32(500), get(t, name).BoundaryLedger)

		// A second request leaves the row alone.
		require.NoError(t, m.Request(ctx, name))
		assert.Equal(t, uint32(500), get(t, name).BoundaryLedger)

		// A finished run with an error recorded on the way is put back to the given ledger.
		require.NoError(t, m.Start(ctx, name))
		advance(t, name, 100)
		require.NoError(t, m.SetError(ctx, name, "slice failed"))
		require.NoError(t, m.MarkDone(ctx, name))
		require.NoError(t, m.SetError(ctx, name, "late error"))

		require.NoError(t, m.Restart(ctx, name, 700))
		row = get(t, name)
		assert.Equal(t, DataMigrationPending, row.Status)
		assert.Equal(t, uint32(500), row.BoundaryLedger)
		assert.Equal(t, uint32(700), row.CursorLedger)
		assert.Nil(t, row.StartedAt)
		assert.Nil(t, row.FinishedAt)
		assert.Nil(t, row.LastError)
	})
}

func Test_ListCompressedChunksAndRecompressChunk(t *testing.T) {
	dbt := dbtest.Open(t)
	defer dbt.Close()
	ctx := context.Background()
	pool, err := db.OpenDBConnectionPool(ctx, dbt.DSN)
	require.NoError(t, err)
	defer pool.Close()

	// Three transactions on three days: one chunk each.
	day1 := time.Date(2026, time.March, 1, 12, 0, 0, 0, time.UTC)
	for i := range 3 {
		closedAt := day1.Add(time.Duration(i) * 24 * time.Hour)
		hash := make([]byte, 32)
		hash[0] = byte(i)
		_, err = pool.Exec(ctx, `INSERT INTO transactions (hash, to_id, fee_charged, result_code, ledger_number, ledger_created_at, is_fee_bump)
			VALUES ($1, $2, 100, 'TransactionResultCodeTxSuccess', $3, $4, false)`, hash, int64(i+1)<<32, 100+i, closedAt)
		require.NoError(t, err)
	}
	// Compress days 1 and 2.
	_, err = pool.Exec(ctx, `SELECT compress_chunk(c) FROM show_chunks('transactions', older_than => $1::timestamptz) c`, day1.Add(48*time.Hour))
	require.NoError(t, err)

	chunks, err := ListCompressedChunks(ctx, pool, []string{"transactions", "operations"})
	require.NoError(t, err)
	require.Len(t, chunks, 2)
	assert.True(t, chunks[0].RangeStart.After(chunks[1].RangeStart), "newest first")
	assert.False(t, chunks[0].RangeStart.After(day1.Add(24*time.Hour)))
	assert.False(t, chunks[1].RangeStart.After(day1))

	status := func(t *testing.T, chunk string) int {
		t.Helper()
		var s int
		require.NoError(t, pool.QueryRow(ctx, `SELECT _timescaledb_functions.chunk_status($1::regclass)`, chunk).Scan(&s))
		return s
	}

	t.Run("recompresses_a_partially_compressed_chunk", func(t *testing.T) {
		_, err := pool.Exec(ctx, `UPDATE transactions SET memo_type = 0 WHERE ledger_created_at = $1`, day1)
		require.NoError(t, err)
		require.NotZero(t, status(t, chunks[1].Name)&8, "the update leaves the chunk partially compressed")

		recompressed, err := RecompressChunk(ctx, pool, chunks[1].Name)
		require.NoError(t, err)
		assert.True(t, recompressed)
		assert.Zero(t, status(t, chunks[1].Name)&8, "the chunk is fully compressed")
	})

	t.Run("fully_compressed_chunk_is_skipped", func(t *testing.T) {
		recompressed, err := RecompressChunk(ctx, pool, chunks[0].Name)
		require.NoError(t, err)
		assert.False(t, recompressed)
	})

	t.Run("uncompressed_chunk_is_skipped", func(t *testing.T) {
		var day3 string
		require.NoError(t, pool.QueryRow(ctx, `SELECT c::text FROM show_chunks('transactions', newer_than => $1::timestamptz) c`, day1.Add(24*time.Hour)).Scan(&day3))
		recompressed, err := RecompressChunk(ctx, pool, day3)
		require.NoError(t, err)
		assert.False(t, recompressed)

		chunks, err := ListCompressedChunks(ctx, pool, []string{"transactions"})
		require.NoError(t, err)
		assert.Len(t, chunks, 2, "the uncompressed chunk stays uncompressed")
	})

	t.Run("missing_chunk_is_skipped", func(t *testing.T) {
		recompressed, err := RecompressChunk(ctx, pool, "_timescaledb_internal._hyper_1_999_chunk")
		require.NoError(t, err)
		assert.False(t, recompressed)
	})
}

// Rows updated in a compressed chunk pass through its rowstore and grow the chunk's own
// indexes. Recompression empties the rowstore but leaves the index files at their grown
// size; ReindexChunk gives that space back.
func Test_ReindexChunk_ReclaimsIndexesLeftByRecompression(t *testing.T) {
	dbt := dbtest.Open(t)
	defer dbt.Close()
	ctx := context.Background()
	pool, err := db.OpenDBConnectionPool(ctx, dbt.DSN)
	require.NoError(t, err)
	defer pool.Close()

	day := time.Date(2026, time.March, 1, 12, 0, 0, 0, time.UTC)
	_, err = pool.Exec(ctx, `
		INSERT INTO transactions (hash, to_id, fee_charged, result_code, ledger_number, ledger_created_at, is_fee_bump)
		SELECT decode(md5(i::text), 'hex'), i, 100, 'TransactionResultCodeTxSuccess', 100, $1, false
		FROM generate_series(1, 20000) AS i`, day)
	require.NoError(t, err)
	var chunk string
	require.NoError(t, pool.QueryRow(ctx, `SELECT c::text FROM show_chunks('transactions') c`).Scan(&chunk))
	_, err = pool.Exec(ctx, `SELECT compress_chunk($1::regclass)`, chunk)
	require.NoError(t, err)

	// Update every row in the compressed chunk, then recompress, as a data migration does.
	require.NoError(t, db.RunInTransaction(ctx, pool, func(dbTx pgx.Tx) error {
		if _, execErr := dbTx.Exec(ctx, "SET LOCAL timescaledb.max_tuples_decompressed_per_dml_transaction = 0"); execErr != nil {
			return execErr
		}
		_, execErr := dbTx.Exec(ctx, `UPDATE transactions SET memo_type = 0`)
		return execErr
	}))
	recompressed, err := RecompressChunk(ctx, pool, chunk)
	require.NoError(t, err)
	require.True(t, recompressed)

	indexBytes := func() int64 {
		var size int64
		require.NoError(t, pool.QueryRow(ctx, `SELECT pg_indexes_size($1::regclass)`, chunk).Scan(&size))
		return size
	}
	before := indexBytes()
	require.Greater(t, before, int64(256*1024), "recompression left the chunk's indexes grown")

	// A rebuild still indexes rows deleted after the oldest open snapshot began, so one
	// that overlaps a background transaction reclaims less; the next one reclaims the rest.
	require.Eventually(t, func() bool {
		require.NoError(t, ReindexChunk(ctx, pool, chunk))
		return indexBytes() < before/4
	}, 30*time.Second, 200*time.Millisecond)

	var withMemo int
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM transactions WHERE memo_type = 0`).Scan(&withMemo))
	assert.Equal(t, 20000, withMemo, "the rows read back after the rebuild")

	t.Run("missing_chunk_is_a_no_op", func(t *testing.T) {
		require.NoError(t, ReindexChunk(ctx, pool, "_timescaledb_internal._hyper_1_999_chunk"))
	})
}

func Test_LockChunksForWrite(t *testing.T) {
	dbt := dbtest.Open(t)
	defer dbt.Close()
	ctx := context.Background()
	pool, err := db.OpenDBConnectionPool(ctx, dbt.DSN)
	require.NoError(t, err)
	defer pool.Close()

	_, err = pool.Exec(ctx, `
		CREATE TABLE lock_probe (ts TIMESTAMPTZ NOT NULL)
		WITH (tsdb.hypertable, tsdb.partition_column = 'ts', tsdb.chunk_interval = '1 day')`)
	require.NoError(t, err)
	day1 := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	day2 := day1.Add(24 * time.Hour)
	_, err = pool.Exec(ctx, `INSERT INTO lock_probe VALUES ($1), ($2)`, day1, day2)
	require.NoError(t, err)

	begin := func(t *testing.T) pgx.Tx {
		t.Helper()
		tx, err := pool.Begin(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback(ctx) }) //nolint:errcheck // already committed or rolled back
		_, err = tx.Exec(ctx, "SET LOCAL lock_timeout = '300ms'")
		require.NoError(t, err)
		return tx
	}
	tables := []string{"lock_probe"}

	holder := begin(t)
	require.NoError(t, LockChunksForWrite(ctx, holder, tables, day1, day1))

	otherDay := begin(t)
	assert.NoError(t, LockChunksForWrite(ctx, otherDay, tables, day2, day2), "a writer of another chunk does not wait")
	require.NoError(t, otherDay.Rollback(ctx))

	sameDay := begin(t)
	err = LockChunksForWrite(ctx, sameDay, tables, day1.Add(time.Hour), day1.Add(2*time.Hour))
	assert.ErrorContains(t, err, "lock timeout", "a writer of the same chunk waits")
	require.NoError(t, sameDay.Rollback(ctx))

	bothDays := begin(t)
	err = LockChunksForWrite(ctx, bothDays, tables, day1, day2)
	assert.ErrorContains(t, err, "lock timeout", "a write that spans two chunks waits for either")
	require.NoError(t, bothDays.Rollback(ctx))

	require.NoError(t, holder.Rollback(ctx))
	afterRelease := begin(t)
	assert.NoError(t, LockChunksForWrite(ctx, afterRelease, tables, day1, day1), "the lock ends with the holder's transaction")
	require.NoError(t, afterRelease.Rollback(ctx))
}

// Chunks are half-open [range_start, range_end), so a write locks a chunk only when its
// time range overlaps the chunk's.
func Test_LockChunksForWrite_chunkBoundaries(t *testing.T) {
	dbt := dbtest.Open(t)
	defer dbt.Close()
	ctx := context.Background()
	pool, err := db.OpenDBConnectionPool(ctx, dbt.DSN)
	require.NoError(t, err)
	defer pool.Close()

	_, err = pool.Exec(ctx, `
		CREATE TABLE lock_probe (ts TIMESTAMPTZ NOT NULL)
		WITH (tsdb.hypertable, tsdb.partition_column = 'ts', tsdb.chunk_interval = '1 day')`)
	require.NoError(t, err)
	// Chunks for days 1-3, each [midnight, next midnight).
	day1 := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	day2 := day1.Add(24 * time.Hour)
	day3 := day2.Add(24 * time.Hour)
	_, err = pool.Exec(ctx, `INSERT INTO lock_probe VALUES ($1), ($2), ($3)`,
		day1.Add(12*time.Hour), day2.Add(12*time.Hour), day3.Add(12*time.Hour))
	require.NoError(t, err)

	// chunkKey is the lock key of the chunk starting at rangeStart.
	chunkKey := func(t *testing.T, rangeStart time.Time) int64 {
		t.Helper()
		var key int64
		err := pool.QueryRow(ctx, `
			SELECT hashtextextended('data-migration-write:' || chunk_schema || '.' || chunk_name, 0)
			FROM timescaledb_information.chunks
			WHERE hypertable_name = 'lock_probe' AND range_start = $1`, rangeStart).Scan(&key)
		require.NoError(t, err)
		return key
	}

	testCases := []struct {
		name     string
		from, to time.Time
		want     []time.Time // range starts of the chunks locked
	}{
		{
			name: "from_at_a_chunk_end_leaves_that_chunk",
			from: day2, to: day2.Add(6 * time.Hour),
			want: []time.Time{day2},
		},
		{
			name: "to_at_a_chunk_start_locks_that_chunk",
			from: day1.Add(18 * time.Hour), to: day2,
			want: []time.Time{day1, day2},
		},
		{
			name: "from_and_to_at_a_chunk_boundary",
			from: day2, to: day2,
			want: []time.Time{day2},
		},
		{
			name: "spans_two_chunks",
			from: day2.Add(12 * time.Hour), to: day3.Add(12 * time.Hour),
			want: []time.Time{day2, day3},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			want := make([]int64, 0, len(tc.want))
			for _, start := range tc.want {
				want = append(want, chunkKey(t, start))
			}

			tx, err := pool.Begin(ctx)
			require.NoError(t, err)
			defer tx.Rollback(ctx) //nolint:errcheck // rolled back only to release the locks
			require.NoError(t, LockChunksForWrite(ctx, tx, []string{"lock_probe"}, tc.from, tc.to))

			// A bigint advisory key is held as classid (high 32 bits) and objid (low 32 bits).
			var held []int64
			err = tx.QueryRow(ctx, `
				SELECT coalesce(array_agg(classid::bigint << 32 | objid::bigint), '{}')
				FROM pg_locks
				WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND granted`).Scan(&held)
			require.NoError(t, err)
			assert.ElementsMatch(t, want, held)
		})
	}
}

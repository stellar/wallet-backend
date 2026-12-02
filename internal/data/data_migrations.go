package data

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/stellar/wallet-backend/internal/db"
)

const (
	DataMigrationPending    = "pending"
	DataMigrationInProgress = "in_progress"
	DataMigrationDone       = "done"
)

// DataMigration is one row of data_migrations: the progress of a named data migration
// (see internal/datamigrations).
type DataMigration struct {
	Name   string `db:"name"`
	Status string `db:"status"`
	// BoundaryLedger is the first ledger written by a binary that knows the migration.
	BoundaryLedger uint32 `db:"boundary_ledger"`
	// CursorLedger is the lowest ledger rewritten so far.
	CursorLedger uint32     `db:"cursor_ledger"`
	StartedAt    *time.Time `db:"started_at"`
	FinishedAt   *time.Time `db:"finished_at"`
	LastError    *string    `db:"last_error"`
}

type DataMigrationModel struct {
	DB *pgxpool.Pool
}

// InsertIfMissing records a migration with its boundary ledger. An existing row is left
// alone, so the boundary is fixed by the first caller. A row inserted as done has nothing
// to rewrite (a database with no history older than the boundary).
func (m *DataMigrationModel) InsertIfMissing(ctx context.Context, q db.Querier, name, status string, boundary uint32) error {
	const query = `
		INSERT INTO data_migrations (name, status, boundary_ledger, cursor_ledger, finished_at)
		VALUES ($1, $2, $3, $3, CASE WHEN $2 = 'done' THEN NOW() END)
		ON CONFLICT (name) DO NOTHING
	`
	if _, err := q.Exec(ctx, query, name, status, int64(boundary)); err != nil {
		return fmt.Errorf("inserting data migration %s: %w", name, err)
	}
	return nil
}

// Request records a migration that an operator asked for, with no boundary ledger yet.
// The live ingester sets the boundary (see SetBoundary). An existing row is left alone.
func (m *DataMigrationModel) Request(ctx context.Context, name string) error {
	return m.InsertIfMissing(ctx, m.DB, name, DataMigrationPending, 0)
}

// SetBoundary gives a requested migration its boundary ledger: the first ledger whose
// rows the live ingester writes. It reports whether it set one; a row that has a
// boundary keeps it.
func (m *DataMigrationModel) SetBoundary(ctx context.Context, q db.Querier, name string, boundary uint32) (bool, error) {
	const query = `
		UPDATE data_migrations SET boundary_ledger = $2, cursor_ledger = $2
		WHERE name = $1 AND boundary_ledger = 0
	`
	tag, err := q.Exec(ctx, query, name, int64(boundary))
	if err != nil {
		return false, fmt.Errorf("setting the boundary of data migration %s: %w", name, err)
	}
	return tag.RowsAffected() > 0, nil
}

// Restart puts a migration back to pending with its cursor at the given ledger, so the
// next run rewrites every ledger below it again.
func (m *DataMigrationModel) Restart(ctx context.Context, name string, cursor uint32) error {
	const query = `
		UPDATE data_migrations
		SET status = 'pending', cursor_ledger = $2, started_at = NULL, finished_at = NULL, last_error = NULL
		WHERE name = $1
	`
	if _, err := m.DB.Exec(ctx, query, name, int64(cursor)); err != nil {
		return fmt.Errorf("restarting data migration %s: %w", name, err)
	}
	return nil
}

// Get returns the migration's row, or nil when it has not been recorded yet.
func (m *DataMigrationModel) Get(ctx context.Context, name string) (*DataMigration, error) {
	row, err := db.QueryOne[DataMigration](ctx, m.DB, `SELECT * FROM data_migrations WHERE name = $1`, name)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("getting data migration %s: %w", name, err)
	}
	return &row, nil
}

func (m *DataMigrationModel) List(ctx context.Context) ([]DataMigration, error) {
	rows, err := db.QueryMany[DataMigration](ctx, m.DB, `SELECT * FROM data_migrations ORDER BY name`)
	if err != nil {
		return nil, fmt.Errorf("listing data migrations: %w", err)
	}
	return rows, nil
}

// Start marks a run as in progress and clears the error of an earlier run.
func (m *DataMigrationModel) Start(ctx context.Context, name string) error {
	const query = `
		UPDATE data_migrations
		SET status = 'in_progress', started_at = COALESCE(started_at, NOW()), last_error = NULL
		WHERE name = $1
	`
	if _, err := m.DB.Exec(ctx, query, name); err != nil {
		return fmt.Errorf("starting data migration %s: %w", name, err)
	}
	return nil
}

// Advance lowers the cursor. The runner calls it once every worker of a slice has
// committed. The cursor never moves up, so a stale writer cannot undo recorded progress.
func (m *DataMigrationModel) Advance(ctx context.Context, name string, cursor uint32) error {
	const query = `UPDATE data_migrations SET cursor_ledger = LEAST(cursor_ledger, $2) WHERE name = $1`
	if _, err := m.DB.Exec(ctx, query, name, int64(cursor)); err != nil {
		return fmt.Errorf("advancing data migration %s to ledger %d: %w", name, cursor, err)
	}
	return nil
}

// SetError records why a run stopped. The status stays in_progress: the next run resumes.
func (m *DataMigrationModel) SetError(ctx context.Context, name, message string) error {
	if _, err := m.DB.Exec(ctx, `UPDATE data_migrations SET last_error = $2 WHERE name = $1`, name, message); err != nil {
		return fmt.Errorf("recording error of data migration %s: %w", name, err)
	}
	return nil
}

func (m *DataMigrationModel) MarkDone(ctx context.Context, name string) error {
	const query = `UPDATE data_migrations SET status = 'done', finished_at = NOW(), last_error = NULL WHERE name = $1`
	if _, err := m.DB.Exec(ctx, query, name); err != nil {
		return fmt.Errorf("marking data migration %s done: %w", name, err)
	}
	return nil
}

// Chunk is one hypertable chunk.
type Chunk struct {
	Name       string    `db:"name"`
	RangeStart time.Time `db:"range_start"`
}

// ListCompressedChunks returns the compressed chunks of the given hypertables, newest
// first. A partially compressed chunk (one that received DML) is included.
func ListCompressedChunks(ctx context.Context, q db.Querier, hypertables []string) ([]Chunk, error) {
	const query = `
		SELECT chunk_schema || '.' || chunk_name AS name, range_start
		FROM timescaledb_information.chunks
		WHERE hypertable_name = ANY($1) AND is_compressed
		ORDER BY range_start DESC
	`
	chunks, err := db.QueryMany[Chunk](ctx, q, query, hypertables)
	if err != nil {
		return nil, fmt.Errorf("listing compressed chunks of %v: %w", hypertables, err)
	}
	return chunks, nil
}

// LockChunksForWrite takes a transaction-level advisory lock on every chunk of the
// hypertables that covers a time between from and to, always in the same order. Two
// transactions that write the same chunk then run one after the other, and transactions
// that write different chunks do not wait for each other.
//
// TimescaleDB can leave rows out of an UPDATE without an error when another transaction
// rewrites the same compressed batch at the same time. A batch never spans chunks, so
// holding a chunk's lock for the whole write keeps two writers off the same batch.
func LockChunksForWrite(ctx context.Context, dbTx pgx.Tx, hypertables []string, from, to time.Time) error {
	const query = `
		SELECT pg_advisory_xact_lock(key) FROM (
			SELECT hashtextextended('data-migration-write:' || chunk_schema || '.' || chunk_name, 0) AS key
			FROM timescaledb_information.chunks
			WHERE hypertable_name = ANY($1) AND range_start <= $3 AND range_end > $2
			ORDER BY 1
		) AS chunks
	`
	if _, err := dbTx.Exec(ctx, query, hypertables, from, to); err != nil {
		return fmt.Errorf("locking the chunks of %v between %s and %s: %w", hypertables, from, to, err)
	}
	return nil
}

// RecompressChunk recompresses one partially compressed chunk (TimescaleDB chunk status
// bit 8, set by DML on a compressed chunk), folding the rows DML left in the rowstore back
// into the columnstore. It reports whether it did. A fully compressed chunk, an
// uncompressed chunk, and a chunk that no longer exists (dropped by retention) are left
// alone.
func RecompressChunk(ctx context.Context, q db.Querier, chunk string) (bool, error) {
	const query = `
		SELECT compress_chunk(c, if_not_compressed => true)
		FROM (SELECT to_regclass($1) AS c) AS s
		WHERE c IS NOT NULL AND (_timescaledb_functions.chunk_status(c) & 8) <> 0
	`
	tag, err := q.Exec(ctx, query, chunk)
	if err != nil {
		return false, fmt.Errorf("compressing chunk %s: %w", chunk, err)
	}
	return tag.RowsAffected() > 0, nil
}

// ReindexChunk rebuilds the chunk's own indexes. Rows updated in a compressed chunk pass
// through its rowstore and grow those indexes; recompression empties the rowstore but
// leaves the index files at their grown size. Rebuilding them over the empty rowstore
// gives the space back, except for rows deleted after the oldest open transaction began,
// which a rebuild still indexes. The rebuild briefly locks the chunk's indexes, so it
// gives up after a short wait rather than queue behind a long reader. A chunk that no
// longer exists is a no-op.
func ReindexChunk(ctx context.Context, pool *pgxpool.Pool, chunk string) error {
	err := db.RunInTransaction(ctx, pool, func(dbTx pgx.Tx) error {
		// The regclass renders as a quoted, schema-qualified name.
		var relation *string
		if err := dbTx.QueryRow(ctx, `SELECT to_regclass($1)::text`, chunk).Scan(&relation); err != nil {
			return fmt.Errorf("resolving the chunk: %w", err)
		}
		if relation == nil {
			return nil
		}
		if _, err := dbTx.Exec(ctx, "SET LOCAL lock_timeout = '5s'"); err != nil {
			return fmt.Errorf("setting the lock timeout: %w", err)
		}
		if _, err := dbTx.Exec(ctx, "REINDEX TABLE "+*relation); err != nil {
			return fmt.Errorf("rebuilding indexes: %w", err)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("reindexing chunk %s: %w", chunk, err)
	}
	return nil
}

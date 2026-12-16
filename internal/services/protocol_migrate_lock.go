package services

import (
	"context"
	"fmt"
	"hash/fnv"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stellar/go-stellar-sdk/support/log"

	"github.com/stellar/wallet-backend/internal/db"
)

// dedupePreservingOrder removes duplicate protocol IDs, keeping first
// occurrences in order, so a repeated ID cannot double-acquire its own lock.
func dedupePreservingOrder(protocolIDs []string) []string {
	seen := make(map[string]struct{}, len(protocolIDs))
	unique := make([]string, 0, len(protocolIDs))
	for _, pid := range protocolIDs {
		if _, dup := seen[pid]; !dup {
			seen[pid] = struct{}{}
			unique = append(unique, pid)
		}
	}
	return unique
}

// advisoryLockID hashes a wire-level key into a Postgres advisory lock ID.
// Changing a key silently stops excluding runs of older builds.
func advisoryLockID(key string) int {
	h := fnv.New64a()
	h.Write([]byte(key))
	return int(h.Sum64())
}

// migrateAdvisoryLockID derives a protocol's current-state advisory lock key. One lock
// per protocol: a current-state run excludes other current-state runs for the same
// protocol. Live ingestion takes no lock — the per-ledger cursor CAS already decides
// which writer lands each ledger.
func migrateAdvisoryLockID(protocolID string) int {
	return advisoryLockID("wallet-backend-current-state-" + protocolID)
}

// migrateLocks is a held set of advisory locks. Not safe for concurrent use,
// and conn must not be used after release.
type migrateLocks struct {
	// conn is the connection that holds the locks. Every write that no cursor
	// CAS protects (the rebuild wipes) runs in a transaction begun on it, so the
	// write commits only while the session, and with it every lock, is alive. A
	// CNPG failover ends the session server-side without this process seeing
	// the disconnect, and pgxpool keeps handing out other, healthy connections:
	// a transaction on one of those would commit after another run had taken
	// the same locks.
	conn *pgxpool.Conn

	// release unlocks every key and returns the connection to the pool.
	release func()
}

// acquireMigrateLocks try-locks every protocol's current-state lock on
// one dedicated connection and returns the held set, whose release is the func
// to defer. A held lock means another current-state run owns that
// protocol — do not proceed.
func acquireMigrateLocks(ctx context.Context, pool *pgxpool.Pool, protocolIDs []string) (*migrateLocks, error) {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquiring a connection for current-state locks: %w", err)
	}

	// destroyConn ends the session, which frees any locks already taken —
	// Release() would instead hand a lock-holding connection back to the
	// pool. Detached from ctx (pgx refuses cancelled contexts) with a finite
	// deadline so a wedged session cannot block forever.
	destroyConn := func() {
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), advisoryUnlockTimeout)
		defer cancel()
		if closeErr := conn.Hijack().Close(closeCtx); closeErr != nil {
			log.Ctx(ctx).Warnf("closing current-state lock connection: %v", closeErr)
		}
	}

	lockIDs := make([]int, 0, len(protocolIDs))
	for _, pid := range protocolIDs {
		lockID := migrateAdvisoryLockID(pid)
		acquired, lockErr := db.AcquireAdvisoryLock(ctx, conn, lockID)
		if lockErr != nil {
			destroyConn()
			return nil, fmt.Errorf("acquiring current-state lock for protocol %q: %w", pid, lockErr)
		}
		if !acquired {
			destroyConn()
			return nil, fmt.Errorf("current-state lock for protocol %q is held: another migration or rebuild is running", pid)
		}
		lockIDs = append(lockIDs, lockID)
	}

	return &migrateLocks{
		conn: conn,
		release: func() {
			releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), advisoryUnlockTimeout)
			defer cancel()
			for _, lockID := range lockIDs {
				if unlockErr := db.ReleaseAdvisoryLock(releaseCtx, conn, lockID); unlockErr != nil {
					log.Ctx(ctx).Errorf("releasing current-state lock, destroying connection to end its session: %v", unlockErr)
					destroyConn()
					return
				}
			}
			conn.Release()
		},
	}, nil
}

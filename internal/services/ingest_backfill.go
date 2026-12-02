package services

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stellar/go-stellar-sdk/ingest/ledgerbackend"
	"github.com/stellar/go-stellar-sdk/support/log"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/stellar/wallet-backend/internal/data"
	"github.com/stellar/wallet-backend/internal/datamigrations"
	"github.com/stellar/wallet-backend/internal/db"
	"github.com/stellar/wallet-backend/internal/indexer"
	"github.com/stellar/wallet-backend/internal/utils"
)

// errBackfillBatchNotStarted prevents a task closure skipped by Pond from
// leaving an untouched result that looks successful.
var errBackfillBatchNotStarted = errors.New("backfill batch was cancelled before starting")

// BackfillBatch represents a contiguous range of ledgers to process as a unit.
type BackfillBatch struct {
	StartLedger uint32
	EndLedger   uint32
}

// BackfillResult tracks the outcome of processing a single batch.
type BackfillResult struct {
	Batch        BackfillBatch
	LedgersCount int
	Transactions int // transactions persisted, each with one transaction_hashes row
	Duration     time.Duration
	Error        error
	StartTime    time.Time // First ledger close time in batch (for compression)
	EndTime      time.Time // Last ledger close time in batch (for compression)
}

// analyzeBatchResults aggregates backfill batch results and logs any failures.
func analyzeBatchResults(ctx context.Context, results []BackfillResult) int {
	numFailed := 0
	numNotStarted := 0
	var notStartedMinLedger, notStartedMaxLedger uint32
	for _, result := range results {
		if result.Error == nil {
			continue
		}

		numFailed++
		if errors.Is(result.Error, errBackfillBatchNotStarted) {
			if numNotStarted == 0 {
				notStartedMinLedger = result.Batch.StartLedger
				notStartedMaxLedger = result.Batch.EndLedger
			} else {
				notStartedMinLedger = min(notStartedMinLedger, result.Batch.StartLedger)
				notStartedMaxLedger = max(notStartedMaxLedger, result.Batch.EndLedger)
			}
			numNotStarted++
			continue
		}

		log.Ctx(ctx).Errorf("Batch [%d-%d] failed: %v",
			result.Batch.StartLedger, result.Batch.EndLedger, result.Error)
	}
	if numNotStarted > 0 {
		log.Ctx(ctx).Errorf("Backfill batches cancelled before starting: count=%d, ledger range=[%d-%d]",
			numNotStarted, notStartedMinLedger, notStartedMaxLedger)
	}
	log.Ctx(ctx).Infof("Backfilling completed: %d/%d batches failed", numFailed, len(results))
	return numFailed
}

// startBackfilling fills gaps within the already-ingested range [startLedger, endLedger],
// processing them in parallel batches. Data is inserted uncompressed and a progressive
// recompressor compresses chunks as contiguous batches complete.
func (m *ingestService) startBackfilling(ctx context.Context, startLedger, endLedger uint32) error {
	if startLedger > endLedger {
		return fmt.Errorf("start ledger cannot be greater than end ledger")
	}

	latestIngestedLedger, err := m.models.IngestStore.Get(ctx, data.LatestLedgerCursorName)
	if err != nil {
		return fmt.Errorf("getting latest ledger cursor: %w", err)
	}
	if endLedger > latestIngestedLedger {
		return fmt.Errorf("end ledger %d cannot be greater than latest ingested ledger %d for backfilling", endLedger, latestIngestedLedger)
	}

	gaps, err := m.calculateBackfillGaps(ctx, startLedger, endLedger)
	if err != nil {
		return fmt.Errorf("calculating backfill gaps: %w", err)
	}
	if len(gaps) == 0 {
		log.Ctx(ctx).Infof("No gaps to backfill in range [%d - %d]", startLedger, endLedger)
		return nil
	}

	// A backfill writes rows of already-ingested ledger ranges, as a data migration run
	// does, so the two take the same lock and never run at the same time.
	_, unlock, err := datamigrations.AcquireLock(ctx, m.models.DB)
	if err != nil {
		return fmt.Errorf("locking out data migration runs: %w", err)
	}
	defer unlock()

	// Protocols whose history is turned on get their history rows for the backfilled
	// ledgers here: their history data migration does not walk these ledgers again.
	protocolIDs := make([]string, 0, len(m.protocolProcessors))
	for protocolID := range m.protocolProcessors {
		protocolIDs = append(protocolIDs, protocolID)
	}
	sort.Strings(protocolIDs)
	if m.backfillHistories, err = enabledProtocolHistories(ctx, m.models, protocolIDs); err != nil {
		return fmt.Errorf("finding protocols with history turned on: %w", err)
	}

	backfillBatches := m.splitGapsIntoBatches(gaps)

	// Recompress chunks as contiguous batches complete rather than waiting until the end.
	recompressor := newProgressiveRecompressor(ctx, m.models.DB, data.BulkCopyTableNames(), len(backfillBatches))

	startTime := time.Now()
	results, groupErr := m.processBackfillBatchesParallel(ctx, backfillBatches, recompressor)
	duration := time.Since(startTime)

	numFailed := analyzeBatchResults(ctx, results)

	// Wait for progressive compression to finish. Compression proceeds even if some
	// batches failed — already-compressed chunks contain valid data and compress_chunk
	// is idempotent.
	recompressor.Wait()

	if groupErr != nil {
		return fmt.Errorf("processing backfill batches: %w", groupErr)
	}
	// A failed batch leaves its ledgers missing. The error makes the process exit non-zero;
	// running the same range again fills only the missing ledgers.
	if numFailed > 0 {
		return fmt.Errorf("%d of %d backfill batches failed; run the same range again to fill the missing ledgers", numFailed, len(backfillBatches))
	}

	log.Ctx(ctx).Infof("Backfilling completed in %v: %d batches", duration, len(backfillBatches))
	return nil
}

// calculateBackfillGaps determines which ledger ranges need to be backfilled based on
// the requested range, oldest ingested ledger, and any existing gaps in the data.
func (m *ingestService) calculateBackfillGaps(ctx context.Context, startLedger, endLedger uint32) ([]data.LedgerRange, error) {
	oldestIngestedLedger, err := m.models.IngestStore.GetOldestLedger(ctx)
	if err != nil {
		return nil, fmt.Errorf("getting oldest ingest ledger: %w", err)
	}

	// Window at oldestIngestedLedger (guaranteed to be a present ledger_number, never inside a
	// gap) rather than startLedger: this lets GetLedgerGaps's chunk-skipping-friendly WHERE
	// clause bound the scan without duplicating the explicit "before history began" gap that
	// case 2 below already appends, and without ever needing to synthesize a leading gap.
	currentGaps, err := m.models.IngestStore.GetLedgerGaps(ctx, oldestIngestedLedger, endLedger)
	if err != nil {
		return nil, fmt.Errorf("calculating gaps in ledger range: %w", err)
	}

	newGaps := make([]data.LedgerRange, 0)
	switch {
	case endLedger <= oldestIngestedLedger:
		// Case 1: End ledger matches/less than oldest - backfill [start, min(end, oldest-1)]
		if oldestIngestedLedger > 0 {
			newGaps = append(newGaps, data.LedgerRange{
				GapStart: startLedger,
				GapEnd:   min(endLedger, oldestIngestedLedger-1),
			})
		}

	case startLedger < oldestIngestedLedger:
		// Case 2: Overlaps with existing range - backfill before oldest + internal gaps
		if oldestIngestedLedger > 0 {
			newGaps = append(newGaps, data.LedgerRange{
				GapStart: startLedger,
				GapEnd:   oldestIngestedLedger - 1,
			})
		}
		for _, gap := range currentGaps {
			if gap.GapStart > endLedger {
				break
			}
			newGaps = append(newGaps, data.LedgerRange{
				GapStart: gap.GapStart,
				GapEnd:   min(gap.GapEnd, endLedger),
			})
		}

	default:
		// Case 3: Entirely within existing range - only fill internal gaps
		for _, gap := range currentGaps {
			if gap.GapEnd < startLedger {
				continue
			}
			if gap.GapStart > endLedger {
				break
			}
			newGaps = append(newGaps, data.LedgerRange{
				GapStart: max(gap.GapStart, startLedger),
				GapEnd:   min(gap.GapEnd, endLedger),
			})
		}
	}

	return newGaps, nil
}

// splitGapsIntoBatches divides ledger gaps into fixed-size batches for parallel processing.
func (m *ingestService) splitGapsIntoBatches(gaps []data.LedgerRange) []BackfillBatch {
	var batches []BackfillBatch

	for _, gap := range gaps {
		start := gap.GapStart
		for start <= gap.GapEnd {
			// Compute the batch end without overflowing uint32 near the ceiling.
			end := gap.GapEnd
			if gap.GapEnd-start >= m.backfillBatchSize {
				end = start + m.backfillBatchSize - 1
			}
			batches = append(batches, BackfillBatch{
				StartLedger: start,
				EndLedger:   end,
			})
			if end == math.MaxUint32 {
				break
			}
			start = end + 1
		}
	}

	return batches
}

// processBackfillBatchesParallel processes backfill batches in parallel using a worker pool.
// Data is inserted uncompressed; the progressive recompressor compresses chunks via
// compress_chunk() as contiguous batches complete.
func (m *ingestService) processBackfillBatchesParallel(ctx context.Context, batches []BackfillBatch, recompressor *progressiveRecompressor) ([]BackfillResult, error) {
	results := make([]BackfillResult, len(batches))
	for i, batch := range batches {
		results[i] = BackfillResult{
			Batch: batch,
			Error: errBackfillBatchNotStarted,
		}
	}

	group := m.backfillPool.NewGroupContext(ctx)

	for i, batch := range batches {
		group.Submit(func() {
			results[i] = m.processSingleBatch(ctx, batch, i, len(batches))
			if recompressor != nil && results[i].Error == nil {
				recompressor.MarkDone(i, results[i].StartTime, results[i].EndTime, results[i].Transactions)
			}
		})
	}

	groupErr := group.Wait()
	if groupErr != nil {
		groupErr = fmt.Errorf("waiting for backfill task group: %w", groupErr)
		for i := range results {
			if errors.Is(results[i].Error, errBackfillBatchNotStarted) {
				results[i].Error = fmt.Errorf("%w: %w", errBackfillBatchNotStarted, groupErr)
			}
		}
	}

	return results, groupErr
}

// processSingleBatch processes a single backfill batch with its own ledger backend.
func (m *ingestService) processSingleBatch(ctx context.Context, batch BackfillBatch, batchIndex, totalBatches int) BackfillResult {
	start := time.Now()
	result := BackfillResult{Batch: batch}

	// Setup backend
	backend, err := m.setupBatchBackend(ctx, batch)
	if err != nil {
		result.Error = err
		result.Duration = time.Since(start)
		return result
	}
	defer func() {
		if closeErr := backend.Close(); closeErr != nil {
			log.Ctx(ctx).Warnf("Error closing ledger backend for batch [%d-%d]: %v", batch.StartLedger, batch.EndLedger, closeErr)
		}
	}()

	// Process all ledgers in batch (cursor is updated atomically with the final flush)
	ledgersCount, transactions, batchStartTime, batchEndTime, err := m.processLedgersInBatch(ctx, backend, batch)
	result.LedgersCount = ledgersCount
	result.Transactions = transactions
	result.StartTime = batchStartTime
	result.EndTime = batchEndTime
	if err != nil {
		result.Error = err
		result.Duration = time.Since(start)
		return result
	}

	m.appMetrics.Ingestion.OldestLedger.Set(float64(batch.StartLedger))

	result.Duration = time.Since(start)
	log.Ctx(ctx).Infof("Batch %d/%d [%d - %d] completed: %d ledgers in %v",
		batchIndex+1, totalBatches, batch.StartLedger, batch.EndLedger, result.LedgersCount, result.Duration)

	return result
}

// setupBatchBackend creates and prepares a ledger backend for a batch range.
// Caller is responsible for calling Close() on the returned backend.
func (m *ingestService) setupBatchBackend(ctx context.Context, batch BackfillBatch) (ledgerbackend.LedgerBackend, error) {
	backend, err := m.ledgerBackendFactory(ctx)
	if err != nil {
		return nil, fmt.Errorf("creating ledger backend: %w", err)
	}

	ledgerRange := ledgerbackend.BoundedRange(batch.StartLedger, batch.EndLedger)
	if err := backend.PrepareRange(ctx, ledgerRange); err != nil {
		return nil, fmt.Errorf("preparing backend range: %w", err)
	}

	return backend, nil
}

// flushBatchBufferWithRetry persists buffered data to the database within a transaction.
// If updateCursorTo is non-nil, it also updates the oldest cursor atomically.
//
// history holds, per entry of m.backfillHistories, the protocol history rows extracted
// from the buffered ledgers. They are written in the same transaction.
func (m *ingestService) flushBatchBufferWithRetry(ctx context.Context, buffer *indexer.IndexerBuffer, history [][]any, updateCursorTo *uint32) error {
	var lastErr error
	for attempt := 0; attempt < maxIngestProcessedDataRetries; attempt++ {
		select {
		case <-ctx.Done():
			return fmt.Errorf("context cancelled: %w", ctx.Err())
		default:
		}

		err := db.RunInTransaction(ctx, m.models.DB, func(dbTx pgx.Tx) error {
			// Disable synchronous commit for this transaction only — safe for backfill
			// since data can be re-ingested if a crash occurs before WAL flush.
			if _, txErr := dbTx.Exec(ctx, "SET LOCAL synchronous_commit = off"); txErr != nil {
				return fmt.Errorf("setting synchronous_commit=off: %w", txErr)
			}
			if err := m.insertIntoDB(ctx, dbTx, buffer); err != nil {
				return fmt.Errorf("inserting processed data into db: %w", err)
			}
			if err := m.applyBackfillHistory(ctx, dbTx, history); err != nil {
				return err
			}
			// Update cursor atomically with data insertion if requested
			if updateCursorTo != nil {
				if err := m.models.IngestStore.UpdateMin(ctx, dbTx, data.OldestLedgerCursorName, *updateCursorTo); err != nil {
					return fmt.Errorf("updating oldest cursor: %w", err)
				}
			}
			return nil
		})
		if err == nil {
			return nil
		}
		lastErr = err
		if isPermanentPersistError(err) {
			m.appMetrics.Ingestion.ErrorsTotal.WithLabelValues("batch_flush").Inc()
			return fmt.Errorf("flushing batch buffer failed with a permanent error: %w", err)
		}
		m.appMetrics.Ingestion.RetriesTotal.WithLabelValues("batch_flush").Inc()
		if attempt == maxIngestProcessedDataRetries-1 {
			break
		}

		backoff := time.Duration(1<<attempt) * time.Second
		if backoff > maxIngestProcessedDataRetryBackoff {
			backoff = maxIngestProcessedDataRetryBackoff
		}
		log.Ctx(ctx).Warnf("Error flushing batch buffer (attempt %d/%d): %v, retrying in %v...",
			attempt+1, maxIngestProcessedDataRetries, lastErr, backoff)

		select {
		case <-ctx.Done():
			return fmt.Errorf("context cancelled during backoff: %w", ctx.Err())
		case <-time.After(backoff):
		}
	}
	m.appMetrics.Ingestion.RetryExhaustionsTotal.WithLabelValues("batch_flush").Inc()
	return lastErr
}

// backfillHistoryDeps is what a protocol history data migration needs from a backfill.
func (m *ingestService) backfillHistoryDeps() datamigrations.Deps {
	return datamigrations.Deps{Models: m.models, NetworkPassphrase: m.networkPassphrase}
}

// applyBackfillHistory writes the protocol history rows of the buffered ledgers on dbTx.
func (m *ingestService) applyBackfillHistory(ctx context.Context, dbTx pgx.Tx, history [][]any) error {
	for i, migration := range m.backfillHistories {
		if len(history[i]) == 0 {
			continue
		}
		if err := datamigrations.PrepareWriteTx(ctx, dbTx); err != nil {
			return fmt.Errorf("preparing the transaction for protocol history: %w", err)
		}
		if err := migration.Apply(ctx, m.backfillHistoryDeps(), dbTx, history[i]); err != nil {
			return fmt.Errorf("writing %s rows: %w", migration.Name(), err)
		}
	}
	return nil
}

// processLedgersInBatch processes all ledgers in a batch, flushing to DB periodically.
// The oldest-ledger cursor is updated atomically with the final data flush.
// Returns the count of ledgers processed, the count of transactions persisted and the batch's
// ledger close-time range.
func (m *ingestService) processLedgersInBatch(
	ctx context.Context,
	backend ledgerbackend.LedgerBackend,
	batch BackfillBatch,
) (int, int, time.Time, time.Time, error) {
	batchBuffer := indexer.NewIndexerBuffer()
	history := make([][]any, len(m.backfillHistories))
	ledgersInBuffer := uint32(0)
	ledgersProcessed := 0
	transactions := 0
	var startTime, endTime time.Time

	// The loop ends after EndLedger is processed; a plain `<=` with a uint32 counter would wrap at the ceiling.
	for ledgerSeq := batch.StartLedger; ; ledgerSeq++ {
		ledgerMeta, err := utils.RetryWithBackoff(ctx, maxLedgerFetchRetries, maxRetryBackoff,
			func(ctx context.Context) (xdr.LedgerCloseMeta, error) {
				return backend.GetLedger(ctx, ledgerSeq)
			},
			func(attempt int, err error, backoff time.Duration) {
				log.Ctx(ctx).Warnf("Error fetching ledger %d (attempt %d/%d): %v, retrying in %v...",
					ledgerSeq, attempt+1, maxLedgerFetchRetries, err, backoff)
			},
		)
		if err != nil {
			return ledgersProcessed, transactions, startTime, endTime, fmt.Errorf("getting ledger %d: %w", ledgerSeq, err)
		}

		// Track time range for compression
		ledgerTime := ledgerMeta.ClosedAt()
		if startTime.IsZero() {
			startTime = ledgerTime
		}
		endTime = ledgerTime

		if err := m.processLedger(ctx, ledgerMeta, batchBuffer); err != nil {
			return ledgersProcessed, transactions, startTime, endTime, fmt.Errorf("processing ledger %d: %w", ledgerSeq, err)
		}
		for i, migration := range m.backfillHistories {
			rows, extractErr := migration.Extract(ctx, m.backfillHistoryDeps(), ledgerMeta)
			if extractErr != nil {
				return ledgersProcessed, transactions, startTime, endTime, fmt.Errorf("extracting %s rows of ledger %d: %w", migration.Name(), ledgerSeq, extractErr)
			}
			history[i] = append(history[i], rows...)
		}
		ledgersProcessed++
		ledgersInBuffer++

		// Flush buffer periodically to control memory usage (intermediate flushes, no cursor update)
		if ledgersInBuffer >= m.backfillDBInsertBatchSize {
			transactions += len(batchBuffer.GetTransactions())
			if err := m.flushBatchBufferWithRetry(ctx, batchBuffer, history, nil); err != nil {
				return ledgersProcessed, transactions, startTime, endTime, err
			}
			batchBuffer.Clear()
			history = make([][]any, len(m.backfillHistories))
			ledgersInBuffer = 0
		}

		if ledgerSeq == batch.EndLedger {
			break
		}
	}

	// Final flush with cursor update
	if ledgersInBuffer > 0 {
		transactions += len(batchBuffer.GetTransactions())
		if err := m.flushBatchBufferWithRetry(ctx, batchBuffer, history, &batch.StartLedger); err != nil {
			return ledgersProcessed, transactions, startTime, endTime, err
		}
	} else {
		// All data was flushed in intermediate batches, but we still need to update the cursor.
		// This happens when ledgersInBuffer == 0 (exact multiple of batch size).
		if err := m.updateOldestCursor(ctx, batch.StartLedger); err != nil {
			return ledgersProcessed, transactions, startTime, endTime, err
		}
	}

	return ledgersProcessed, transactions, startTime, endTime, nil
}

// updateOldestCursor updates the oldest ledger cursor to the given ledger.
func (m *ingestService) updateOldestCursor(ctx context.Context, ledgerSeq uint32) error {
	err := db.RunInTransaction(ctx, m.models.DB, func(dbTx pgx.Tx) error {
		return m.models.IngestStore.UpdateMin(ctx, dbTx, data.OldestLedgerCursorName, ledgerSeq)
	})
	if err != nil {
		return fmt.Errorf("updating oldest ledger cursor: %w", err)
	}
	return nil
}

// lookupRecompressRows is how many transaction_hashes rows a backfill writes between two runs of
// the maintenance procedure. A backfill's lookup rows land in the rowstore part of every chunk of
// that hash-partitioned table, and only a maintenance run folds them into the columnstore. The
// live schedule is a day apart, so the backfill runs the procedure itself, after every 500 million
// rows: about 45 GB of rowstore with its index at the measured 90 bytes per row, the same pass
// size as the fill script. Counting rows, not ledgers, keeps that bound at any transaction rate.
const lookupRecompressRows = 500_000_000

// progressiveRecompressor compresses uncompressed TimescaleDB chunks as they become safe during backfill.
// Tracks batch completion via a watermark to determine when chunks are fully written.
type progressiveRecompressor struct {
	pool   *pgxpool.Pool
	tables []string
	ctx    context.Context

	mu           sync.Mutex
	completed    []bool
	endTimes     []time.Time
	watermarkIdx int       // index of highest contiguous completed batch (-1 = none)
	globalStart  time.Time // lower bound for chunk queries (batch 0's StartTime)

	triggerCh chan time.Time // safeEnd for recompression window
	done      chan struct{}

	lookupRowsPending int // transaction_hashes rows written since the last recompression (under mu)
}

// newProgressiveRecompressor creates a compressor that progressively compresses uncompressed chunks
// as contiguous batches complete. Starts a background goroutine for compression work.
func newProgressiveRecompressor(ctx context.Context, pool *pgxpool.Pool, tables []string, totalBatches int) *progressiveRecompressor {
	r := &progressiveRecompressor{
		pool:         pool,
		tables:       tables,
		ctx:          ctx,
		completed:    make([]bool, totalBatches),
		endTimes:     make([]time.Time, totalBatches),
		watermarkIdx: -1,
		triggerCh:    make(chan time.Time, totalBatches),
		done:         make(chan struct{}),
	}
	go r.runCompression()
	return r
}

// MarkDone records a batch as complete and advances the watermark if possible. If the watermark
// advances, or the batch's lookupRows bring the pending transaction_hashes rows to the recompress
// threshold, it triggers the background pass.
func (r *progressiveRecompressor) MarkDone(batchIdx int, startTime, endTime time.Time, lookupRows int) {
	var safeEnd time.Time
	r.mu.Lock()
	r.completed[batchIdx] = true
	r.endTimes[batchIdx] = endTime
	r.lookupRowsPending += lookupRows

	// Record global start from batch 0 (earliest time boundary for queries)
	if batchIdx == 0 {
		r.globalStart = startTime
	}

	// Advance watermark past contiguous completed batches
	oldWatermark := r.watermarkIdx
	for r.watermarkIdx+1 < len(r.completed) && r.completed[r.watermarkIdx+1] {
		r.watermarkIdx++
	}

	advanced := r.watermarkIdx > oldWatermark
	if advanced {
		safeEnd = r.endTimes[r.watermarkIdx]
	}
	sendToChannel := advanced || lookupRecompressDue(r.lookupRowsPending)
	r.mu.Unlock()

	// The trigger is sent outside the lock. A zero safeEnd carries only the lookup threshold.
	if sendToChannel {
		r.triggerCh <- safeEnd
	}
}

// Wait closes the trigger channel and waits for background compression to finish.
func (r *progressiveRecompressor) Wait() {
	close(r.triggerCh)
	<-r.done
}

// runCompression processes compression triggers in the background.
// For each safe window, queries and compresses uncompressed chunks per table.
func (r *progressiveRecompressor) runCompression() {
	defer close(r.done)

	totalCompressed := 0
	for safeEnd := range r.triggerCh {
		if !safeEnd.IsZero() {
			for _, table := range r.tables {
				count := r.compressTableChunks(table, safeEnd)
				totalCompressed += count
			}
		}
		if lookupRecompressDue(r.pendingLookupRows()) {
			r.recompressLookupChunks()
		}
	}
	if r.pendingLookupRows() > 0 {
		r.recompressLookupChunks()
	}

	log.Ctx(r.ctx).Infof("Progressive compression complete: %d total chunks compressed", totalCompressed)
}

// lookupRecompressDue reports whether the pending transaction_hashes rows have reached
// lookupRecompressRows.
func lookupRecompressDue(pendingRows int) bool {
	return pendingRows >= lookupRecompressRows
}

func (r *progressiveRecompressor) pendingLookupRows() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lookupRowsPending
}

// recompressLookupChunks runs the transaction_hashes maintenance procedure as one worker with
// job_id 0, which recompresses every chunk and skips retention, and clears the pending row count
// it set out with; rows written while it runs count towards the next pass. The procedure commits
// per chunk, so it runs outside a transaction and through the simple protocol.
func (r *progressiveRecompressor) recompressLookupChunks() {
	start := time.Now()
	r.mu.Lock()
	rows := r.lookupRowsPending
	r.mu.Unlock()
	if err := r.callLookupMaintenance(); err != nil {
		log.Ctx(r.ctx).Warnf("Failed to recompress %s chunks: %v", data.TransactionHashesTable, err)
		return
	}
	r.mu.Lock()
	r.lookupRowsPending -= rows
	r.mu.Unlock()
	log.Ctx(r.ctx).Infof("Recompressed %s chunks in %s after %d rows", data.TransactionHashesTable, time.Since(start).Round(time.Second), rows)
}

// compressTableChunks compresses uncompressed chunks for a single table within the safe window.
// Queries chunks where range_end falls within (globalStart, safeEnd) to catch the leading
// boundary chunk that overlaps globalStart.
func (r *progressiveRecompressor) compressTableChunks(table string, safeEnd time.Time) int {
	rows, err := r.pool.Query(r.ctx,
		`SELECT c.chunk_schema || '.' || c.chunk_name
		 FROM timescaledb_information.chunks c
		 WHERE c.hypertable_name = $1
		   AND NOT c.is_compressed
		   AND c.range_end < $2::timestamptz
		   AND c.range_end > $3::timestamptz`,
		table, safeEnd, r.globalStart)
	if err != nil {
		log.Ctx(r.ctx).Warnf("Failed to get chunks for %s: %v", table, err)
		return 0
	}
	defer rows.Close()

	var chunks []string
	for rows.Next() {
		var chunk string
		if err := rows.Scan(&chunk); err != nil {
			log.Ctx(r.ctx).Warnf("Failed to scan chunk row for table %s: %v", table, err)
			continue
		}
		chunks = append(chunks, chunk)
	}

	compressed := 0
	for _, chunk := range chunks {
		select {
		case <-r.ctx.Done():
			log.Ctx(r.ctx).Warnf("Compression cancelled for %s after %d chunks", table, compressed)
			return compressed
		default:
		}

		_, err := r.pool.Exec(r.ctx, `SELECT compress_chunk($1::regclass)`, chunk)
		if err != nil {
			log.Ctx(r.ctx).Warnf("Failed to compress chunk %s: %v", chunk, err)
			continue
		}
		compressed++
		log.Ctx(r.ctx).Debugf("Compressed chunk for %s: %s", table, chunk)
	}

	if compressed > 0 {
		log.Ctx(r.ctx).Infof("Compressed %d chunks for table %s (window end: %s)",
			compressed, table, safeEnd.Format(time.RFC3339))
	}

	return compressed
}

// callLookupMaintenance runs the maintenance procedure on one connection with statement_timeout
// off. The call is a single statement that takes minutes to hours on a large table, so a
// statement_timeout set on the role or the database would cancel every pass.
func (r *progressiveRecompressor) callLookupMaintenance() error {
	conn, err := r.pool.Acquire(r.ctx)
	if err != nil {
		return fmt.Errorf("acquiring connection: %w", err)
	}
	defer conn.Release()

	if _, err = conn.Exec(r.ctx, "SET statement_timeout = 0"); err != nil {
		return fmt.Errorf("disabling statement_timeout: %w", err)
	}
	// The connection goes back to the pool, so it gets its configured timeout back even when
	// the call was cancelled.
	defer func() {
		if _, resetErr := conn.Exec(context.WithoutCancel(r.ctx), "RESET statement_timeout"); resetErr != nil {
			log.Ctx(r.ctx).Warnf("Failed to reset statement_timeout: %v", resetErr)
		}
	}()

	if _, err = conn.Exec(r.ctx, `CALL transaction_hashes_maintenance(0, '{"workers": 1, "worker": 0}')`, pgx.QueryExecModeSimpleProtocol); err != nil {
		return fmt.Errorf("calling transaction_hashes_maintenance: %w", err)
	}
	return nil
}

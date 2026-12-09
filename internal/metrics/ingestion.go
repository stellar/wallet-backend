package metrics

import "github.com/prometheus/client_golang/prometheus"

// IngestionMetrics holds Prometheus collectors for ledger ingestion.
type IngestionMetrics struct {
	// LatestLedger tracks the most recently ingested ledger sequence number.
	// PromQL: wallet_ingestion_latest_ledger
	LatestLedger prometheus.Gauge
	// OldestLedger tracks the oldest ingested ledger (backfill boundary).
	// PromQL: wallet_ingestion_oldest_ledger
	OldestLedger prometheus.Gauge
	// Duration observes one ledger's processing time: its process_ledger plus
	// its amortized share of the batch's prepare_classification and
	// insert_into_db. With batches > 1 it therefore does not equal the sum of
	// the PhaseDuration observations, which record whole-batch wall time. It
	// excludes the ledger-fetch phase (including tip-wait) by design — see
	// LedgerFetchDuration for that — since fetch time is bounded by
	// backend/tip latency, not by this process's own work.
	// PromQL: histogram_quantile(0.99, rate(wallet_ingestion_duration_seconds_bucket[5m]))
	Duration prometheus.Histogram
	// PhaseDuration observes per-phase ingestion time, labeled by phase.
	// process_ledger is one observation per ledger; prepare_classification
	// and insert_into_db are one observation per persist batch at the batch's
	// full wall time (see persistBatch for why). insert_into_db includes
	// failed attempts and retry backoff. PersistBatchSize carries how many
	// ledgers each commit coalesced.
	// PromQL: histogram_quantile(0.99, rate(wallet_ingestion_phase_duration_seconds_bucket{phase="process_ledger"}[5m]))
	PhaseDuration *prometheus.HistogramVec
	// PhaseDurationPerLedger observes each phase's per-ledger share, labeled by
	// phase. process_ledger is the ledger's own processing time; the batch
	// phases (prepare_classification, insert_into_db) are the batch's duration
	// divided by the ledgers in that batch, observed once per ledger. The mean
	// of the slowest phase over the ledger close time is that phase's
	// utilisation and bounds sustained throughput; PhaseDuration keeps the
	// undivided commit latency.
	// PromQL: rate(wallet_ingestion_phase_duration_per_ledger_seconds_sum{phase="insert_into_db"}[15m]) / rate(wallet_ingestion_phase_duration_per_ledger_seconds_count{phase="insert_into_db"}[15m])
	PhaseDurationPerLedger *prometheus.HistogramVec
	// Freshness observes, per ledger, the time from fetch completion to the
	// commit that made the ledger queryable, including every inter-stage
	// queue wait. It excludes tip-wait and datastore publish delay.
	// PromQL: histogram_quantile(0.99, rate(wallet_ingestion_freshness_seconds_bucket[15m]))
	Freshness prometheus.Histogram
	// LedgersProcessed counts total ledgers ingested.
	// PromQL: rate(wallet_ingestion_ledgers_total[5m])
	LedgersProcessed prometheus.Counter
	// PersistBatchSize observes how many ledgers each persist commit coalesced.
	// Sits at 1 while the pipeline keeps pace; larger values mean the persist
	// stage found a backlog and amortized it into one commit.
	// PromQL: histogram_quantile(0.5, rate(wallet_ingestion_persist_batch_size_bucket[5m]))
	PersistBatchSize prometheus.Histogram
	// TransactionsTotal counts total transactions ingested.
	// PromQL: rate(wallet_ingestion_transactions_total[5m])
	TransactionsTotal prometheus.Counter
	// OperationsTotal counts total operations ingested.
	// PromQL: rate(wallet_ingestion_operations_total[5m])
	OperationsTotal prometheus.Counter
	// ParticipantsCount observes unique participants per ledger.
	// PromQL: histogram_quantile(0.5, rate(wallet_ingestion_participants_per_ledger_bucket[5m]))
	ParticipantsCount prometheus.Histogram
	// LagLedgers tracks how far behind ingestion is from the backend tip.
	// PromQL: wallet_ingestion_lag_ledgers > 100
	LagLedgers prometheus.Gauge
	// LedgerFetchDuration observes time to fetch a ledger from the backend, including retry
	// overhead AND tip-wait: at the live tip, the backend blocks GetLedger until the next ledger
	// closes, so this metric's steady-state floor tracks ledger close cadence (~5-6s) rather than
	// pure I/O latency — that is the intended semantics, not a measurement bug.
	// PromQL: histogram_quantile(0.99, rate(wallet_ingestion_ledger_fetch_duration_seconds_bucket[5m]))
	LedgerFetchDuration prometheus.Histogram
	// RetriesTotal counts individual retry attempts by operation.
	// PromQL: rate(wallet_ingestion_retries_total{operation="ledger_fetch"}[5m])
	RetriesTotal *prometheus.CounterVec
	// RetryExhaustionsTotal counts when all retries are exhausted (fatal) by operation.
	// PromQL: increase(wallet_ingestion_retry_exhaustions_total[1h]) > 0
	RetryExhaustionsTotal *prometheus.CounterVec
	// ErrorsTotal counts ingestion errors by operation.
	// PromQL: rate(wallet_ingestion_errors_total[5m])
	ErrorsTotal *prometheus.CounterVec
	// State change metrics
	StateChangeProcessingDuration *prometheus.HistogramVec
	StateChangesTotal             *prometheus.CounterVec
	// Protocol state production metrics
	ProtocolStateProcessingDuration *prometheus.HistogramVec
	// WasmClassificationFailuresTotal counts WASM classification failures —
	// genuine internal errors, not legitimate non-matches. The protocol_id
	// label is the validator that was attempted (e.g. "sep41"), or "unknown"
	// when spec extraction failed before any validator ran; it is never NULL.
	// The reason label distinguishes spec_extraction_error from
	// validate_error. Independently of this metric, the protocol_wasms row
	// for the affected WASM is left with its protocol_id column NULL. A
	// data-migrate run for a protocol whose classification is not done
	// classifies stored WASMs again.
	// PromQL: rate(wallet_ingestion_wasm_classification_failures_total[5m]) > 0
	WasmClassificationFailuresTotal *prometheus.CounterVec
	// ExternalRefContractsTotal counts contract instances whose executable is a
	// CAP-0085 external reference: an (owner, tag) pair naming an entry in
	// another contract's storage rather than a WASM hash. Such a contract is
	// recorded nowhere and stays unclassified, so a SEP-41 token or Blend pool
	// deployed this way is absent from contract_tokens and blend_pools.
	// Any non-zero value means that gap is real and resolution needs building.
	// PromQL: increase(wallet_ingestion_external_ref_contracts_total[1h]) > 0
	ExternalRefContractsTotal prometheus.Counter
	// ProtocolDecodeFailuresTotal counts protocol events and ledger entries that
	// carry a recognized key/topic symbol but fail to decode. A recognized symbol
	// with an unexpected payload shape means the on-chain contract no longer
	// matches what the decoder models — probable contract drift (an upgrade of a
	// tracked contract), not routine noise. The dropped event or entry is skipped
	// entirely, so a nonzero rate means silent data loss for that protocol until
	// the decoder is updated. The protocol_id label is the owning protocol (e.g.
	// "BLEND"); kind is "event" or "entry".
	// PromQL: rate(wallet_ingestion_protocol_decode_failures_total[5m]) > 0
	ProtocolDecodeFailuresTotal *prometheus.CounterVec
}

func newIngestionMetrics(reg prometheus.Registerer) *IngestionMetrics {
	m := &IngestionMetrics{
		LatestLedger: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "wallet_ingestion_latest_ledger",
			Help: "Latest ledger ingested.",
		}),
		OldestLedger: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "wallet_ingestion_oldest_ledger",
			Help: "Oldest ledger ingested (backfill boundary).",
		}),
		Duration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "wallet_ingestion_duration_seconds",
			Help:    "Duration of ledger processing (process + amortized share of the batch's classify and persist). Excludes the ledger-fetch phase, including tip-wait; see wallet_ingestion_ledger_fetch_duration_seconds for that.",
			Buckets: []float64{0.05, 0.1, 0.15, 0.25, 0.5, 0.75, 1, 1.5, 2, 3, 5, 7, 10},
		}),
		PhaseDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "wallet_ingestion_phase_duration_seconds",
			Help: "Duration of each ingestion phase. prepare_classification and insert_into_db record whole-batch wall time once per batch; insert_into_db includes retries and backoff. See wallet_ingestion_phase_duration_per_ledger_seconds for the per-ledger share.",
			// The 0.6 and 1 boundaries are the grading bars: the pipeline's
			// contract is that the slowest stage's p99 stays under the ledger
			// close time, and those two bracket the close times this service
			// ingests at. 0.5 and 0.75 sit just below them so movement between
			// runs is visible rather than rounded away.
			Buckets: []float64{0.01, 0.05, 0.1, 0.25, 0.5, 0.6, 0.75, 1, 1.5, 2, 3, 5, 10, 30, 60},
		}, []string{"phase"}),
		PhaseDurationPerLedger: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "wallet_ingestion_phase_duration_per_ledger_seconds",
			Help: "Per-ledger share of each ingestion phase's duration; batch phases are divided by the ledgers in the batch. The slowest phase's mean share over the ledger close time is its utilisation and bounds sustained throughput.",
			// PhaseDuration's buckets plus 0.48, 0.8 and 1.6: 0.8x the
			// 0.6s / 1s / 2s ledger close times, the utilisation bars the
			// SLA grades the mean against, so the tail can be read on the
			// same edges.
			Buckets: []float64{0.01, 0.05, 0.1, 0.25, 0.48, 0.5, 0.6, 0.75, 0.8, 1, 1.5, 1.6, 2, 3, 5, 10},
		}, []string{"phase"}),
		Freshness: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "wallet_ingestion_freshness_seconds",
			Help:    "Per-ledger time from fetch completion to the persist commit that made the ledger queryable, including inter-stage queueing. Excludes tip-wait and datastore publish delay.",
			Buckets: []float64{0.1, 0.25, 0.5, 0.75, 1, 1.5, 2, 3, 5, 10},
		}),
		LedgersProcessed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "wallet_ingestion_ledgers_total",
			Help: "Total number of ledgers processed during ingestion.",
		}),
		PersistBatchSize: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "wallet_ingestion_persist_batch_size",
			Help:    "Ledgers coalesced into one persist commit. 1 while the pipeline keeps pace; larger under backlog.",
			Buckets: []float64{1, 2, 3, 4, 5, 8, 12, 16, 24, 32, 48, 64},
		}),
		TransactionsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "wallet_ingestion_transactions_total",
			Help: "Total number of transactions processed during ingestion.",
		}),
		OperationsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "wallet_ingestion_operations_total",
			Help: "Total number of operations processed during ingestion.",
		}),
		ParticipantsCount: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "wallet_ingestion_participants_per_ledger",
			Help:    "Number of unique participants per ingestion batch.",
			Buckets: prometheus.ExponentialBuckets(1, 2, 12),
		}),
		LagLedgers: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "wallet_ingestion_lag_ledgers",
			Help: "Ledger backend tip minus current ingestion position.",
		}),
		LedgerFetchDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "wallet_ingestion_ledger_fetch_duration_seconds",
			Help:    "Time to fetch a ledger from the backend, including retry overhead and tip-wait. At the live tip, this tracks ledger close cadence rather than pure fetch latency — that is the intended semantics.",
			Buckets: []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30},
		}),
		RetriesTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "wallet_ingestion_retries_total",
			Help: "Individual retry attempts by operation.",
		}, []string{"operation"}),
		RetryExhaustionsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "wallet_ingestion_retry_exhaustions_total",
			Help: "Retry exhaustions (all attempts failed) by operation.",
		}, []string{"operation"}),
		ErrorsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "wallet_ingestion_errors_total",
			Help: "Ingestion errors by operation.",
		}, []string{"operation"}),
		StateChangeProcessingDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "wallet_ingestion_state_change_processing_duration_seconds",
			Help:    "Duration of state change processing by processor type.",
			Buckets: []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 2, 5},
		}, []string{"processor"}),
		StateChangesTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "wallet_ingestion_state_changes_total",
			Help: "Total number of state changes persisted to database by type and category.",
		}, []string{"type", "category"}),
		ProtocolStateProcessingDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "wallet_ingestion_protocol_state_processing_duration_seconds",
			Help:    "Duration of protocol state persistence by protocol ID and phase (process_ledger, persist_history, persist_current_state).",
			Buckets: []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 2, 5},
		}, []string{"protocol_id", "phase"}),
		WasmClassificationFailuresTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "wallet_ingestion_wasm_classification_failures_total",
			Help: "WASM classification failures by attempted validator (protocol_id label; \"unknown\" if spec extraction failed) and reason. The corresponding protocol_wasms.protocol_id column is left NULL; a data-migrate run for a protocol whose classification is not done classifies stored WASMs again.",
		}, []string{"protocol_id", "reason"}),
		ExternalRefContractsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "wallet_ingestion_external_ref_contracts_total",
			Help: "Contract instances skipped because their executable is a CAP-0085 external reference, which carries no WASM hash. These contracts are left unclassified.",
		}),
		ProtocolDecodeFailuresTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "wallet_ingestion_protocol_decode_failures_total",
			Help: "Contract events and ledger entries with a recognized key/topic symbol that failed to decode, by protocol_id and kind (\"event\" or \"entry\"). A recognized symbol with an unexpected payload signals probable contract drift; the affected event or entry is dropped.",
		}, []string{"protocol_id", "kind"}),
	}
	reg.MustRegister(
		m.LatestLedger,
		m.OldestLedger,
		m.Duration,
		m.PhaseDuration,
		m.PhaseDurationPerLedger,
		m.Freshness,
		m.LedgersProcessed,
		m.PersistBatchSize,
		m.TransactionsTotal,
		m.OperationsTotal,
		m.ParticipantsCount,
		m.LagLedgers,
		m.LedgerFetchDuration,
		m.RetriesTotal,
		m.RetryExhaustionsTotal,
		m.ErrorsTotal,
		m.StateChangeProcessingDuration,
		m.StateChangesTotal,
		m.ProtocolStateProcessingDuration,
		m.WasmClassificationFailuresTotal,
		m.ExternalRefContractsTotal,
		m.ProtocolDecodeFailuresTotal,
	)
	return m
}

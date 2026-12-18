// Package blend — prices.go implements the periodic SEP-40 oracle price
// snapshot task: on a fixed interval, it discovers every (oracle, asset) pair
// some tracked pool's reserve prices against (blenddata.OraclePriceModel.
// GetPriceTargets), fetches each oracle's decimals() once and every target's
// lastprice(asset) (scval.go's buildSep40StellarAsset/decodePriceData), and
// derives, for each pinned backstop (BackstopPins), its Comet BLND:USDC LP
// deposit token's BLND and LP-share USD prices from the pool's own on-chain
// state (comet.go) — no on-chain oracle prices a Comet LP token directly.
// Every row from one pass is written in a single
// blenddata.OraclePriceModel.BatchUpsert call.
//
// Comet leg row convention (locked cross-PR contract — the GraphQL resolvers
// read these rows): each backstop's two rows are stored under
// oracle_contract_id = the backstop contract's C-address (a schema
// convenience key, not a claim the backstop implements SEP-40). The LP-share
// row is self-priced: asset_contract_id == oracle_contract_id. The BLND row's
// asset_contract_id is the BLND leg's token address read from the Comet
// records (cometState.BLNDAddress). Both are recorded at Comet's
// 7-decimal STROOP scale (cometPriceDecimals) with PriceTimestamp set to the
// snapshot's own wall-clock time (unix seconds), since the Comet pool state
// carries no oracle-reported timestamp of its own.
//
// A price the pool contract itself would reject is never persisted: an
// oracle-reported timestamp older than MaxPriceAge is skipped as "stale" and
// a price ≤ 0 as "invalid". A price timestamped more than MaxPriceFutureSkew
// ahead of this service's clock is also skipped as "invalid", since it would
// otherwise stay fresh indefinitely (all observable via the fetch-outcome
// counter, staleness additionally via the oldest-price-age gauge).
//
// A failure fetching one oracle's decimals or any of its lastprice targets
// is isolated to that oracle: it never aborts the rest of the pass. All such
// failures (and each failed backstop's Comet leg) are joined with
// errors.Join and returned to the caller for logging; SnapshotOnce still
// upserts whatever rows the pass did manage to collect.
package blend

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"time"

	"github.com/stellar/go-stellar-sdk/support/log"

	blenddata "github.com/stellar/wallet-backend/internal/data/blend"
	"github.com/stellar/wallet-backend/internal/indexer/types"
	"github.com/stellar/wallet-backend/internal/metrics"
	"github.com/stellar/wallet-backend/internal/services"
)

// MaxPriceAge is how old an oracle-reported price may be and still be
// persisted. It mirrors the Blend v2 pool contract's own rejection window:
// pool.rs::load_price panics on prices older than 24h (and on prices ≤ 0),
// so a price past this age could never be used by the pool it prices for.
const MaxPriceAge = 24 * time.Hour

// MaxPriceFutureSkew is how far past this service's clock an oracle-reported
// timestamp may be and still be accepted: the allowance for clock difference
// between the oracle's ledger time and this service's clock. A price dated
// further ahead is never persisted and never served as fresh.
const MaxPriceFutureSkew = 5 * time.Minute

// PriceSnapshotConfig configures a PriceSnapshotService.
type PriceSnapshotConfig struct {
	// OraclePrices is the blend_oracle_prices data access layer: GetPriceTargets
	// discovers what to fetch, BatchUpsert persists what was fetched.
	OraclePrices *blenddata.OraclePriceModel
	// Metadata performs the SEP-40 RPC simulation calls (decimals, lastprice)
	// against oracle contracts.
	Metadata services.ContractMetadataService
	// Interval is the wait between the end of one snapshot pass and the start
	// of the next.
	Interval time.Duration
	// NetworkPassphrase selects the pinned backstops (BackstopPins) whose
	// Comet LP and BLND prices the snapshot derives. A network with no pins
	// skips the Comet leg.
	NetworkPassphrase string
	// RPC reads the backstop and Comet ContractData ledger entries. Required
	// when the network has pinned backstops.
	RPC services.RPCService
	// Metrics receives per-pass duration, per-fetch outcome, and tracked-row-
	// count observations.
	Metrics *metrics.BlendPriceMetrics
}

// PriceSnapshotService periodically snapshots SEP-40 oracle prices and each
// pinned backstop's Comet LP/BLND prices into blend_oracle_prices.
// See the package doc for the persistence and error-isolation contract.
type PriceSnapshotService struct {
	oraclePrices *blenddata.OraclePriceModel
	metadata     services.ContractMetadataService
	interval     time.Duration
	backstops    []BackstopPin
	rpc          services.RPCService
	metrics      *metrics.BlendPriceMetrics
}

// NewPriceSnapshotService validates cfg and constructs a PriceSnapshotService.
// RPC is required when cfg.NetworkPassphrase has pinned backstops.
func NewPriceSnapshotService(cfg PriceSnapshotConfig) (*PriceSnapshotService, error) {
	if cfg.OraclePrices == nil {
		return nil, fmt.Errorf("blend: PriceSnapshotConfig.OraclePrices is required")
	}
	if cfg.Metadata == nil {
		return nil, fmt.Errorf("blend: PriceSnapshotConfig.Metadata is required")
	}
	if cfg.Interval <= 0 {
		return nil, fmt.Errorf("blend: PriceSnapshotConfig.Interval must be positive, got %s", cfg.Interval)
	}
	backstops := BackstopPins(cfg.NetworkPassphrase)
	if len(backstops) > 0 && cfg.RPC == nil {
		return nil, fmt.Errorf("blend: PriceSnapshotConfig.RPC is required when the network has pinned backstops")
	}
	if cfg.Metrics == nil {
		return nil, fmt.Errorf("blend: PriceSnapshotConfig.Metrics is required")
	}
	return &PriceSnapshotService{
		oraclePrices: cfg.OraclePrices,
		metadata:     cfg.Metadata,
		interval:     cfg.Interval,
		backstops:    backstops,
		rpc:          cfg.RPC,
		metrics:      cfg.Metrics,
	}, nil
}

// Run snapshots once immediately, then repeatedly until ctx is cancelled,
// waiting s.interval AFTER each pass completes (end-to-start delay). A
// ticker would queue a tick while a slow pass runs — many oracle targets
// plus RPC retries can exceed the interval — and the next pass would then
// start immediately, hammering RPC/DB back-to-back. A failed pass is
// logged, never fatal — the next pass tries again.
func (s *PriceSnapshotService) Run(ctx context.Context) {
	timer := time.NewTimer(0) // fires immediately: the first pass runs at startup
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		if err := s.snapshotPass(ctx); err != nil {
			log.Ctx(ctx).Warnf("blend: price snapshot pass failed: %v", err)
		}
		timer.Reset(s.interval)
	}
}

// snapshotPass runs one SnapshotOnce pass and turns a panic into an error, so
// a failing pass cannot end the process this task shares with live ingestion.
func (s *PriceSnapshotService) snapshotPass(ctx context.Context) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v\n%s", r, debug.Stack())
		}
	}()
	return s.SnapshotOnce(ctx)
}

// SnapshotOnce runs a single price-snapshot pass: discover targets, fetch
// every oracle's prices (isolating per-oracle failures), derive each pinned
// backstop's Comet leg (isolating per-backstop failures), and upsert everything collected in one BatchUpsert call.
// Returns an errors.Join of every isolated failure (nil if there were none);
// a non-nil error does not mean no rows were written.
func (s *PriceSnapshotService) SnapshotOnce(ctx context.Context) error {
	start := time.Now()
	defer func() {
		s.metrics.SnapshotDuration.Observe(time.Since(start).Seconds())
	}()

	targets, err := s.oraclePrices.GetPriceTargets(ctx)
	if err != nil {
		return fmt.Errorf("blend: price snapshot: fetching price targets: %w", err)
	}

	byOracle := make(map[string][]blenddata.PriceTarget)
	for _, target := range targets {
		oracle := string(target.OracleContractID)
		byOracle[oracle] = append(byOracle[oracle], target)
	}

	now := time.Now().Unix()
	var rows []blenddata.OraclePrice
	var errs []error
	var oldestAge int64
	var decodedAnyPrice bool
	for oracle, oracleTargets := range byOracle {
		oracleRows, oracleOldestAge, oracleErr := s.snapshotOracle(ctx, oracle, oracleTargets, now)
		if oracleErr != nil {
			errs = append(errs, fmt.Errorf("blend: price snapshot: oracle %s: %w", oracle, oracleErr))
		}
		// A decoded positive price either yields a row or, when skipped as
		// stale, pushes the oldest age past zero — so this disjunction is
		// exactly "this oracle reported at least one usable-looking price".
		if len(oracleRows) > 0 || oracleOldestAge > 0 {
			decodedAnyPrice = true
		}
		if oracleOldestAge > oldestAge {
			oldestAge = oracleOldestAge
		}
		rows = append(rows, oracleRows...)
	}
	// The gauge measures SEP-40 lastprice staleness only — the Comet leg's
	// prices are derived from ledger entries and carry the snapshot's own
	// clock, so they say nothing about oracle freshness and are not counted
	// here. A pass that decoded no oracle price at all (every fetch failed,
	// or there were no targets) has nothing to report: writing 0 would read
	// as "every price is current", inverting the signal. Skipping the write
	// keeps the last real reading, which Prometheus then shows ageing, while
	// FetchesTotal{result="error"} carries the failure.
	if decodedAnyPrice {
		s.metrics.OldestPriceAge.Set(float64(oldestAge))
	}

	if len(s.backstops) > 0 {
		cometRows, cometErr := s.snapshotComet(ctx)
		if cometErr != nil {
			errs = append(errs, fmt.Errorf("blend: price snapshot: comet leg: %w", cometErr))
		}
		rows = append(rows, cometRows...)
	}

	written := len(rows)
	if len(rows) > 0 {
		if upsertErr := s.oraclePrices.BatchUpsert(ctx, rows); upsertErr != nil {
			errs = append(errs, fmt.Errorf("blend: price snapshot: persisting %d rows: %w", len(rows), upsertErr))
			written = 0
		}
	}
	s.metrics.PricesTracked.Set(float64(written))

	return errors.Join(errs...)
}

// snapshotOracle fetches decimals() once for oracle, then lastprice(asset)
// for each of targets, skipping (not erroring on) a SEP-40 Option::None
// response, a price the pool contract would reject as stale (older than
// MaxPriceAge against now) or invalid (≤ 0), and a price timestamped more
// than MaxPriceFutureSkew after now (also counted invalid). A decimals()
// failure aborts this oracle's whole batch — every target's price is
// meaningless without it — but is isolated to this oracle by the caller. A single target's
// lastprice failure is isolated to that target: the rest of this oracle's
// targets are still attempted. The second return value is the age in
// seconds of the oldest positive price decoded (including skipped-as-stale
// ones — that growth is the dead-oracle signal the gauge exists for;
// invalid ≤ 0 prices and prices dated beyond the future allowance are
// excluded, their timestamps mean nothing).
func (s *PriceSnapshotService) snapshotOracle(ctx context.Context, oracle string, targets []blenddata.PriceTarget, now int64) ([]blenddata.OraclePrice, int64, error) {
	decimalsVal, err := s.metadata.FetchSingleField(ctx, oracle, "decimals")
	if err != nil {
		s.metrics.FetchesTotal.WithLabelValues("error").Inc()
		return nil, 0, fmt.Errorf("fetching decimals: %w", err)
	}
	decimals, ok := u32Val(decimalsVal)
	if !ok {
		s.metrics.FetchesTotal.WithLabelValues("error").Inc()
		return nil, 0, fmt.Errorf("decimals: expected u32, got %v", decimalsVal.Type)
	}
	if decimals > MaxDecimals {
		s.metrics.FetchesTotal.WithLabelValues("error").Inc()
		return nil, 0, fmt.Errorf("decimals %d exceeds cap of %d", decimals, MaxDecimals)
	}

	rows := make([]blenddata.OraclePrice, 0, len(targets))
	var errs []error
	var oldestAge int64
	for _, target := range targets {
		assetArg, buildErr := buildSep40StellarAsset(string(target.AssetContractID))
		if buildErr != nil {
			s.metrics.FetchesTotal.WithLabelValues("error").Inc()
			errs = append(errs, fmt.Errorf("asset %s: building lastprice argument: %w", target.AssetContractID, buildErr))
			continue
		}

		priceVal, fetchErr := s.metadata.FetchSingleField(ctx, oracle, "lastprice", assetArg)
		if fetchErr != nil {
			s.metrics.FetchesTotal.WithLabelValues("error").Inc()
			errs = append(errs, fmt.Errorf("asset %s: fetching lastprice: %w", target.AssetContractID, fetchErr))
			continue
		}

		priceData, decodeErr := decodePriceData(priceVal)
		if decodeErr != nil {
			s.metrics.FetchesTotal.WithLabelValues("error").Inc()
			errs = append(errs, fmt.Errorf("asset %s: decoding lastprice: %w", target.AssetContractID, decodeErr))
			continue
		}
		if priceData == nil {
			s.metrics.FetchesTotal.WithLabelValues("none").Inc()
			continue
		}
		if priceData.Price.Sign() <= 0 {
			s.metrics.FetchesTotal.WithLabelValues("invalid").Inc()
			continue
		}
		// Checked first and as uint64, so no u64 timestamp can wrap: now is a
		// positive unix time, so the bound cannot overflow, and every timestamp
		// that passes fits the int64 arithmetic below.
		if priceData.Timestamp > uint64(now)+uint64(MaxPriceFutureSkew/time.Second) {
			s.metrics.FetchesTotal.WithLabelValues("invalid").Inc()
			continue
		}
		if age := now - int64(priceData.Timestamp); age > oldestAge {
			oldestAge = age
		}
		if int64(priceData.Timestamp) < now-int64(MaxPriceAge/time.Second) {
			s.metrics.FetchesTotal.WithLabelValues("stale").Inc()
			continue
		}

		s.metrics.FetchesTotal.WithLabelValues("success").Inc()
		rows = append(rows, blenddata.OraclePrice{
			OracleContractID: target.OracleContractID,
			AssetContractID:  target.AssetContractID,
			Price:            priceData.Price.String(),
			PriceDecimals:    int32(decimals),
			PriceTimestamp:   int64(priceData.Timestamp),
		})
	}

	return rows, oldestAge, errors.Join(errs...)
}

// snapshotComet derives the BLND and Comet LP-share USD prices for every
// pinned backstop from its Comet pool's raw on-chain state
// (fetchBackstopLPTokens, fetchCometState, cometValuation) and returns their
// blend_oracle_prices rows. One backstop's failure, in discovery or in
// valuation, does not stop the others: each failure counts one
// FetchesTotal{error} and is joined into the returned error, and each row
// counts one FetchesTotal{success}. See the package doc for the row-key
// convention.
func (s *PriceSnapshotService) snapshotComet(ctx context.Context) ([]blenddata.OraclePrice, error) {
	backstopIDs := make([]string, len(s.backstops))
	for i, pin := range s.backstops {
		backstopIDs[i] = pin.Address
	}
	lpTokens, err := fetchBackstopLPTokens(ctx, s.rpc, backstopIDs)
	if lpTokens == nil {
		s.metrics.FetchesTotal.WithLabelValues("error").Add(float64(len(backstopIDs)))
		return nil, fmt.Errorf("discovering backstop LP tokens: %w", err)
	}

	now := time.Now().Unix()
	var rows []blenddata.OraclePrice
	var errs []error
	if err != nil {
		errs = append(errs, fmt.Errorf("discovering backstop LP tokens: %w", err))
	}
	for _, backstopID := range backstopIDs {
		cometID, found := lpTokens[backstopID]
		if !found {
			// Its discovery error is already in errs.
			s.metrics.FetchesTotal.WithLabelValues("error").Inc()
			continue
		}
		backstopRows, backstopErr := snapshotBackstopComet(ctx, s.rpc, backstopID, cometID, now)
		if backstopErr != nil {
			s.metrics.FetchesTotal.WithLabelValues("error").Inc()
			errs = append(errs, fmt.Errorf("backstop %s: %w", backstopID, backstopErr))
			continue
		}
		s.metrics.FetchesTotal.WithLabelValues("success").Add(float64(len(backstopRows)))
		rows = append(rows, backstopRows...)
	}
	return rows, errors.Join(errs...)
}

// snapshotBackstopComet values the Comet pool at cometID backing backstopID
// and returns its two rows: the self-priced LP share and BLND.
func snapshotBackstopComet(ctx context.Context, rpc services.RPCService, backstopID, cometID string, now int64) ([]blenddata.OraclePrice, error) {
	state, err := fetchCometState(ctx, rpc, cometID)
	if err != nil {
		return nil, fmt.Errorf("fetching comet state: %w", err)
	}

	blndPrice, lpPrice, err := cometValuation(state.BLNDBalance, state.USDCBalance, state.BLNDWeight, state.USDCWeight, state.LPSupply)
	if err != nil {
		return nil, fmt.Errorf("valuing comet pool %s: %w", cometID, err)
	}

	backstopAddr := types.AddressBytea(backstopID)
	return []blenddata.OraclePrice{
		{
			OracleContractID: backstopAddr,
			AssetContractID:  types.AddressBytea(state.BLNDAddress),
			Price:            blndPrice,
			PriceDecimals:    cometPriceDecimals,
			PriceTimestamp:   now,
		},
		{
			// The LP share is self-priced: this row's asset is the backstop
			// itself, matching the locked cross-PR row-key convention.
			OracleContractID: backstopAddr,
			AssetContractID:  backstopAddr,
			Price:            lpPrice,
			PriceDecimals:    cometPriceDecimals,
			PriceTimestamp:   now,
		},
	}, nil
}

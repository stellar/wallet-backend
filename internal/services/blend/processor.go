// processor.go implements services.ProtocolProcessor for the Blend v2
// lending protocol: it folds pool/backstop ContractData entries (current
// state) and ContractEvents (Blend history) into staged sets, then
// persists them inside the CAS-guarded transaction. See entries.go for the
// ContractData decode and events.go for the event decode this file consumes.
package blend

import (
	"cmp"
	"context"
	"encoding/hex"
	"fmt"
	"maps"
	"math/big"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stellar/go-stellar-sdk/ingest"
	"github.com/stellar/go-stellar-sdk/strkey"
	"github.com/stellar/go-stellar-sdk/support/log"
	"github.com/stellar/go-stellar-sdk/toid"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/stellar/wallet-backend/internal/data"
	blenddata "github.com/stellar/wallet-backend/internal/data/blend"
	"github.com/stellar/wallet-backend/internal/indexer"
	"github.com/stellar/wallet-backend/internal/indexer/processors"
	"github.com/stellar/wallet-backend/internal/indexer/types"
	"github.com/stellar/wallet-backend/internal/services"
)

// tokenTriple holds one reserve_index's three token-holding columns, each
// defaulting to "0" for a map a given reserve_index isn't present in (see
// PositionsData's godoc).
type tokenTriple struct {
	supply, collateral, liability string
}

// stagedPositions is the LWW-staged state for one (pool, user) Positions
// entry: either a full snapshot replacement (present, keyed by reserve_index)
// or a removal. A later entry for the same key fully replaces the prior one.
//
// balances keeps, for every ledger of the window in which the entry changed,
// what each reserve held on each side at the end of that ledger. It is the one
// part that is not last-write-wins: the cost-basis fold needs the balance
// around every withdrawal and repayment, not only the last one of the window.
type stagedPositions struct {
	removed  bool
	present  map[uint32]tokenTriple
	ledger   uint32
	balances []balancesAtLedger
}

// balancesAtLedger holds, per reserve index, the supply-side tokens (supply +
// collateral bTokens) and the debt-side tokens (liability dTokens) at the end
// of one ledger. An index absent from a map holds nothing on that side, and a
// removed entry has two empty maps.
type balancesAtLedger struct {
	ledger uint32
	supply map[uint32]*big.Int
	debt   map[uint32]*big.Int
}

// balancesAt returns what the reserve at idx held on each side at the end of
// ledger. ok is false when the entry did not change in that ledger, in which
// case the balance is not known.
func (sp *stagedPositions) balancesAt(ledger, idx uint32) (supply, debt *big.Int, ok bool) {
	for i := len(sp.balances) - 1; i >= 0; i-- {
		b := sp.balances[i]
		if b.ledger != ledger {
			continue
		}
		supply, debt = new(big.Int), new(big.Int)
		if v, held := b.supply[idx]; held {
			supply.Set(v)
		}
		if v, held := b.debt[idx]; held {
			debt.Set(v)
		}
		return supply, debt, true
	}
	return nil, nil, false
}

// netKey identifies the cost basis of one (pool, user, asset) position.
type netKey struct {
	Pool, User, Asset string
}

// basisOpKind is what a basisOp does to a cost basis.
type basisOpKind int

const (
	// basisAdd adds an underlying amount that came into the position
	// (supply, borrow).
	basisAdd basisOpKind = iota
	// basisAddTokens adds protocol tokens that came in without an underlying
	// amount of their own (an auction filler receiving collateral or taking on
	// a liability). They are valued at the reserve's rate when persisted.
	basisAddTokens
	// basisRemove takes out the same share of the cost basis as left the
	// position (withdraw, repay, an auction taking collateral or liability).
	basisRemove
	// basisClear sets the cost basis to zero (bad_debt clears the liability).
	basisClear
)

// basisOp is one event's effect on one side of a netKey's cost basis. Ops are
// staged in chain order and folded when the window is persisted (see
// costBasisRows), because a removal needs the position's balance around it.
type basisOp struct {
	ledger uint32
	debt   bool // false: supply side (net_supplied); true: debt side (net_borrowed)
	kind   basisOpKind
	// amount is the signed underlying that moved; nil when the event carries
	// none (auction fills).
	amount *big.Int
	// tokens is the signed change in the position's protocol tokens: positive
	// minted or received, negative burnt or taken.
	tokens *big.Int
}

// poolAssetKey identifies one pool reserve by (pool, asset).
type poolAssetKey struct {
	Pool, Asset string
}

// stagedReserve holds the ResConfig and ResData halves of one poolAssetKey's
// reserve row, each LWW independently. config and data both nil never
// happens (routing only creates an entry when at least one is decoded).
type stagedReserve struct {
	config *ReserveConfigData
	data   *ReserveDataData
	ledger uint32
}

// stagedBackstopPosition is the LWW-staged state for one (pool, user)
// backstop UserBalance entry: either a full snapshot replacement or a
// removal, mirroring stagedPositions.
type stagedBackstopPosition struct {
	removed bool
	shares  string
	q4w     []blenddata.Q4W
	ledger  uint32
}

// stagedBackstopPool holds the PoolBalance and BEmisData halves of one pool's
// blend_backstop_pools row, each LWW independently.
type stagedBackstopPool struct {
	balance *BackstopPoolBalanceData
	emis    *EmissionData
	ledger  uint32
}

// poolTokenKey identifies one pool's reserve-token emission stream.
type poolTokenKey struct {
	Pool    string
	TokenID uint32
}

// stagedResEmission is the LWW-staged EmisData for one poolTokenKey.
type stagedResEmission struct {
	data   *EmissionData
	ledger uint32
}

// emisKey identifies one user's raw emission accrual stream: Source is the
// pool contract for a reserve-emission stream, or the backstopped pool's
// address for a backstop-emission stream (TokenID ==
// blenddata.BackstopEmissionTokenID in that case).
type emisKey struct {
	Source, User string
	TokenID      int32
}

// stagedUserEmission is the LWW-staged UserEmissionData for one emisKey.
type stagedUserEmission struct {
	data   *UserEmissionData
	ledger uint32
}

// stagedClaim accumulates additive lifetime-claimed amounts across a window:
// BLND for a pool-source claim (keyed by blenddata.PoolUserKey), Comet LP for a
// backstop-source claim (keyed by backstopClaimKey: user and emitting backstop,
// since the backstop claim event carries no pool address).
type stagedClaim struct {
	amount *big.Int
	ledger uint32
}

// auctionStageKey identifies one (pool, user, auction_type) staged auction.
type auctionStageKey struct {
	Pool        string
	User        string
	AuctionType int32
}

// stagedAuction is the LWW-staged state for one auctionStageKey: either the
// latest active-auction snapshot or a removal. A later entry for the same key
// fully replaces the prior one, so a created-then-filled auction within one
// window nets to removed, while a created-then-partially-filled one nets to the
// latest snapshot.
type stagedAuction struct {
	data    *AuctionData
	removed bool
	ledger  uint32
}

// stagedRewardZone is one backstop's LWW-staged reward-zone membership list.
// Entries arrive in tx-application order, so a straight overwrite (the later
// ledger's list wins within the window) is the correct fold. The list is the
// absolute membership set for that backstop's pools — see
// PoolModelInterface.SetRewardZone.
type stagedRewardZone struct {
	pools  []string
	ledger uint32
}

// processor implements services.ProtocolProcessor for the Blend v2 lending
// protocol.
type processor struct {
	networkPassphrase string
	// pinnedBackstops is the set of pinned Blend backstop C-addresses for this
	// network (see BackstopPins). Backstop-shaped events and entries are folded
	// only from these contracts. Empty on an unrecognized network, in which
	// case all backstop-shaped state is dropped.
	pinnedBackstops map[string]struct{}

	pools             blenddata.PoolModelInterface
	positions         blenddata.PositionModelInterface
	reserves          blenddata.ReserveModelInterface
	backstopPositions blenddata.BackstopPositionModelInterface
	backstopPools     blenddata.BackstopPoolModelInterface
	reserveEmissions  blenddata.ReserveEmissionModelInterface
	emissions         blenddata.EmissionModelInterface
	poolClaimed       blenddata.PoolClaimedModelInterface
	backstopClaimed   blenddata.BackstopClaimedModelInterface
	auctions          blenddata.AuctionModelInterface
	stateChanges      data.StateChangeWriter
	protocolContracts data.ProtocolContractsModelInterface

	// decodeFailures counts events/entries whose key or topic symbol this
	// package recognizes but whose payload fails to decode — probable contract
	// drift. Nil when the caller supplied no metrics service.
	decodeFailures *prometheus.CounterVec

	// Contracts (pools and backstops) classified as Blend.
	// Populated from input.ProtocolContracts each ledger.
	blendContracts map[string]struct{}
	// contractWasmHash maps a tracked contract's C-address to its wasm hash,
	// so a pool-instance Name discovered mid-window can be enriched into
	// protocol_contracts (which requires a known, already-classified wasm_hash).
	contractWasmHash map[string]types.HashBytea

	// Staged sets that accumulate across ProcessLedger calls within a window and
	// are cleared by the caller via Reset().
	ledgerNumber            uint32
	stagedStateChanges      []types.StateChange
	stagedPools             map[string]*blenddata.Pool
	stagedPositions         map[blenddata.PoolUserKey]*stagedPositions
	stagedBasisOps          map[netKey][]basisOp
	stagedReserves          map[poolAssetKey]*stagedReserve
	stagedBackstopPositions map[blenddata.PoolUserKey]*stagedBackstopPosition
	stagedBackstopPools     map[string]*stagedBackstopPool
	stagedReserveEmissions  map[poolTokenKey]*stagedResEmission
	stagedUserEmissions     map[emisKey]*stagedUserEmission
	stagedPoolClaims        map[blenddata.PoolUserKey]*stagedClaim
	stagedBackstopClaims    map[backstopClaimKey]*stagedClaim
	stagedAuctions          map[auctionStageKey]*stagedAuction
	// stagedRewardZones is keyed by the emitting backstop's C-address.
	stagedRewardZones map[string]*stagedRewardZone

	// loggedImpostorBackstops dedups the "skipped unpinned backstop" debug
	// log to once per contract per window: it records which unpinned
	// contracts have already had a backstop-shaped entry or event skipped this
	// Reset cycle, so a contract emitting many such changes logs a single line.
	loggedImpostorBackstops map[string]struct{}

	// needsReset is set by Persist* and cleared by Reset(). ProcessLedger refuses
	// to fold while it is set: folding after a Persist without an intervening
	// Reset would re-add already-committed state and silently double-count. Both
	// callers Reset() before folding again, so this only fires on misuse by a
	// future caller.
	needsReset bool
}

// newProcessor constructs a Blend processor from generic ProtocolDeps. The
// data layer paths are pulled from deps.Models.
func newProcessor(deps services.ProtocolDeps) *processor {
	p := &processor{
		networkPassphrase: deps.NetworkPassphrase,
		pinnedBackstops:   pinnedBackstopSet(deps.NetworkPassphrase),
	}
	if deps.Models != nil {
		p.pools = deps.Models.Blend.Pools
		p.positions = deps.Models.Blend.Positions
		p.reserves = deps.Models.Blend.Reserves
		p.backstopPositions = deps.Models.Blend.BackstopPositions
		p.backstopPools = deps.Models.Blend.BackstopPools
		p.reserveEmissions = deps.Models.Blend.ReserveEmissions
		p.emissions = deps.Models.Blend.Emissions
		p.poolClaimed = deps.Models.Blend.PoolClaimed
		p.backstopClaimed = deps.Models.Blend.BackstopClaimed
		p.auctions = deps.Models.Blend.Auctions
		p.stateChanges = deps.Models.StateChanges
		p.protocolContracts = deps.Models.ProtocolContracts
	}
	if deps.MetricsService != nil {
		p.decodeFailures = deps.MetricsService.Ingestion.ProtocolDecodeFailuresTotal
	}
	p.Reset()
	return p
}

// Compile-time interface check.
var _ services.ProtocolProcessor = (*processor)(nil)

func (p *processor) ProtocolID() string { return ProtocolID }

// countDecodeFailure records one dropped event ("event") or ContractData entry
// ("entry") whose recognized symbol failed to decode. It is a no-op when the
// processor was built without a metrics service.
func (p *processor) countDecodeFailure(kind string) {
	if p.decodeFailures == nil {
		return
	}
	p.decodeFailures.WithLabelValues(ProtocolID, kind).Inc()
}

// StateChangeOrdinalBase returns the Blend state_change_id namespace base.
func (p *processor) StateChangeOrdinalBase() int64 { return types.StateChangeOrdinalBaseBlend }

// RequiresContractData reports true: Blend's truth lives in ContractData
// entries (pool/backstop instance and persistent storage) — events alone
// carry Blend history rows and cost-basis fold instructions, but never the
// current-state snapshot itself.
func (p *processor) RequiresContractData() bool { return true }

// ProcessLedger folds this ledger's Blend contract events (Blend history
// and cost-basis folds) and, when current state is needed, ContractData
// entries (pool/reserve/position/backstop/emission snapshots) into the
// staged sets. See services.ProtocolProcessor for the folding/batch-
// equivalence contract.
func (p *processor) ProcessLedger(_ context.Context, input services.ProtocolProcessorInput) error {
	if p.needsReset {
		return fmt.Errorf("blend: ProcessLedger called after Persist without Reset(); staged state would double-count")
	}
	p.ledgerNumber = input.LedgerSequence
	p.indexContracts(input.ProtocolContracts)

	if len(p.blendContracts) == 0 {
		return nil
	}

	blndToken := blndTokenAddress(p.networkPassphrase)
	// Iterate event groups in on-chain (tx, op) order, not map order: unlike
	// history rows (whose ordinals are per-group and immune to iteration
	// order), the cost-basis folds accumulate across groups into shared
	// staged state, and ZeroBorrowed (bad_debt) makes that fold destructive —
	// a borrow and a bad_debt for the same (pool, user, asset) in different
	// groups of one ledger must fold in chain order to net correctly.
	keys := make([]indexer.ContractEventKey, 0, len(input.ContractEvents))
	for key := range input.ContractEvents {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b indexer.ContractEventKey) int {
		if a.TxIdx != b.TxIdx {
			return cmp.Compare(a.TxIdx, b.TxIdx)
		}
		return cmp.Compare(a.OpIdx, b.OpIdx)
	})
	for _, key := range keys {
		events := input.ContractEvents[key]
		// tx.ID() in stellar/go is toid.New(ledgerSeq, txIdx, 0); recompute it
		// here so PersistHistory's state-change rows carry the same txID a full
		// tx walk would have produced (mirrors sep41's processor).
		txID := toid.New(int32(input.LedgerSequence), int32(key.TxIdx), 0).ToInt64()
		opID := toid.New(int32(input.LedgerSequence), int32(key.TxIdx), int32(key.OpIdx+1)).ToInt64()
		opBuilder := processors.NewStateChangeBuilder(input.LedgerSequence, input.LedgerCloseTime, txID).
			WithOperationID(opID)

		for _, event := range events {
			if err := p.processEvent(event, opBuilder, input.StagingMode, blndToken); err != nil {
				// Log and continue — a malformed event must not abort the whole ledger.
				// The topic symbol is one this package models, so a decode failure
				// means the emitting contract's shape drifted from the decoder; the
				// event is dropped, so surface it loudly.
				p.countDecodeFailure("event")
				log.Warnf("blend: skipping malformed event at tx=%d op=%d: %v", key.TxIdx, key.OpIdx, err)
				continue
			}
		}
	}

	if input.StagingMode.NeedsCurrentState() {
		p.processContractDataChanges(input.ContractDataChanges)
	}

	return nil
}

// processEvent decodes one contract event and stages its Blend history
// rows and/or cost-basis folds per mode. Events from contracts this run
// doesn't track are silently skipped (not an error).
func (p *processor) processEvent(event xdr.ContractEvent, opBuilder processors.StateChangeBuilder, mode services.StagingMode, blndToken string) error {
	contractStr, ok := contractIDAddress(event)
	if !ok {
		return fmt.Errorf("event has no resolvable contract id")
	}
	if _, tracked := p.blendContracts[contractStr]; !tracked {
		return nil // not a contract we track; silently skip
	}

	decoded, err := ParseEvent(event, blndToken, p.isTracked)
	if err != nil {
		return err
	}
	if decoded == nil {
		return nil // event type this package doesn't model
	}

	// Backstop-shaped events fold into pool/user-keyed tables (backstop history
	// rows, claimed totals), so they are honored only from a pinned backstop. An
	// impostor sharing the backstop WASM is tracked but not pinned; drop its
	// backstop-shaped events entirely.
	if decoded.IsBackstop() && !p.isPinnedBackstop(contractStr) {
		p.logSkippedImpostorBackstop(contractStr)
		return nil
	}

	if mode.NeedsHistory() {
		for _, row := range decoded.Rows {
			p.stageHistoryRow(opBuilder, row)
		}
	}

	if mode.NeedsCurrentState() && (len(decoded.NetDeltas) > 0 || len(decoded.AuctionAdjs) > 0) {
		// Every event that produces a fold also produces at least one row sharing
		// the same PoolID (see NetDeltaFold/AuctionFold's godoc in events.go).
		poolID := ""
		if len(decoded.Rows) > 0 {
			poolID = decoded.Rows[0].PoolID
		}
		for _, nd := range decoded.NetDeltas {
			p.foldNetDelta(poolID, nd)
		}
		for _, aa := range decoded.AuctionAdjs {
			p.foldAuctionAdj(poolID, aa)
		}
	}

	// Claim folds accumulate lifetime-claimed totals. A pool claim is keyed by the
	// emitting pool contract (== contractStr, since a pool emits its own events);
	// a backstop claim is keyed by user and emitting backstop (its event carries
	// no pool address).
	if mode.NeedsCurrentState() {
		for _, cf := range decoded.ClaimFolds {
			switch cf.Source {
			case claimSourcePool:
				p.foldPoolClaim(contractStr, cf.Account, cf.Amount)
			case claimSourceBackstop:
				p.foldBackstopClaim(cf.Account, contractStr, cf.Amount)
			}
		}
	}

	return nil
}

// isTracked reports whether addr is a contract this run classifies as Blend
// (pool or backstop) — passed to ParseEvent for the withdraw/claim
// disambiguation it needs.
func (p *processor) isTracked(addr string) bool {
	_, ok := p.blendContracts[addr]
	return ok
}

// stageHistoryRow appends one Blend state-change row built from row onto
// the staged history set. row.Token == "" and row.Amount == "" leave their
// respective columns NULL; row.PoolID == "" omits the poolId key_value entry.
func (p *processor) stageHistoryRow(opBuilder processors.StateChangeBuilder, row EventRow) {
	b := opBuilder.
		WithCategory(row.Category).
		WithReason(row.Reason).
		WithAccount(row.Account)
	if row.Token != "" {
		b = b.WithToken(row.Token)
	}
	if row.Amount != "" {
		b = b.WithAmount(row.Amount)
	}

	kv := row.Extra
	if row.PoolID != "" {
		if kv == nil {
			kv = make(map[string]any, 1)
		}
		kv["poolId"] = row.PoolID
	}
	if kv != nil {
		b = b.WithKeyValue(kv)
	}

	p.stagedStateChanges = append(p.stagedStateChanges, b.Build())
}

// foldNetDelta stages fold's effect on the cost basis of (pool, fold.User,
// fold.Asset): an amount that came in is added, an amount that went out removes
// its share, and a bad_debt (ZeroBorrowed) clears the debt side.
func (p *processor) foldNetDelta(pool string, fold NetDeltaFold) {
	key := netKey{Pool: pool, User: fold.User, Asset: fold.Asset}
	if fold.ZeroBorrowed {
		p.stagedBasisOps[key] = append(p.stagedBasisOps[key], basisOp{
			ledger: p.ledgerNumber, debt: true, kind: basisClear, tokens: parseTokens(fold.DTokensDelta),
		})
	}
	p.stageMovement(key, false, fold.NetSuppliedDelta, fold.BTokensDelta)
	p.stageMovement(key, true, fold.NetBorrowedDelta, fold.DTokensDelta)
}

// stageMovement stages one side of a NetDeltaFold: a basisAdd when underlying
// came in, a basisRemove when underlying or protocol tokens went out. The
// tokens decide when the amount is zero: a withdrawal can burn bTokens that are
// worth less than one unit of underlying. A side with no amount and no tokens
// stages nothing.
func (p *processor) stageMovement(key netKey, debt bool, underlying, tokens string) {
	amount, parsed := new(big.Int).SetString(underlying, 10)
	if !parsed {
		log.Debugf("blend: skipping unparseable cost-basis amount %q for pool=%s user=%s asset=%s", underlying, key.Pool, key.User, key.Asset)
		return
	}
	tokenDelta := parseTokens(tokens)
	if amount.Sign() == 0 && tokenDelta.Sign() == 0 {
		return
	}
	kind := basisAdd
	if amount.Sign() < 0 || (amount.Sign() == 0 && tokenDelta.Sign() < 0) {
		kind = basisRemove
	}
	p.stagedBasisOps[key] = append(p.stagedBasisOps[key], basisOp{
		ledger: p.ledgerNumber, debt: debt, kind: kind, amount: amount, tokens: tokenDelta,
	})
}

// foldAuctionAdj stages an auction fill's effect on the cost basis of (pool,
// fold.User, fold.Asset). The account that lost collateral or liability loses
// the same share of its cost basis. The filler that received them gains their
// value at the reserve's rate (see blenddata.BasisChange.AddTokens).
func (p *processor) foldAuctionAdj(pool string, fold AuctionFold) {
	key := netKey{Pool: pool, User: fold.User, Asset: fold.Asset}
	for _, side := range []struct {
		debt   bool
		tokens string
	}{{false, fold.LotBTokensDelta}, {true, fold.BidDTokensDelta}} {
		tokens, parsed := new(big.Int).SetString(side.tokens, 10)
		if !parsed {
			log.Debugf("blend: skipping unparseable auction amount %q for pool=%s user=%s asset=%s", side.tokens, pool, fold.User, fold.Asset)
			continue
		}
		if tokens.Sign() == 0 {
			continue
		}
		kind := basisAddTokens
		if tokens.Sign() < 0 {
			kind = basisRemove
		}
		p.stagedBasisOps[key] = append(p.stagedBasisOps[key], basisOp{ledger: p.ledgerNumber, debt: side.debt, kind: kind, tokens: tokens})
	}
}

// parseTokens parses a signed protocol-token amount, reading an empty or
// malformed one as zero.
func parseTokens(s string) *big.Int {
	if n, ok := new(big.Int).SetString(s, 10); ok {
		return n
	}
	return new(big.Int)
}

// foldPoolClaim accumulates a pool-source claim's BLND amount into the staged
// lifetime-claimed total for (pool, user).
func (p *processor) foldPoolClaim(pool, user, amount string) {
	key := blenddata.PoolUserKey{Pool: pool, User: user}
	sc, ok := p.stagedPoolClaims[key]
	if !ok {
		sc = &stagedClaim{amount: new(big.Int)}
		p.stagedPoolClaims[key] = sc
	}
	if delta, parsed := new(big.Int).SetString(amount, 10); parsed {
		sc.amount.Add(sc.amount, delta)
	} else {
		log.Debugf("blend: skipping unparseable pool claim amount %q for pool=%s user=%s", amount, pool, user)
	}
	sc.ledger = p.ledgerNumber
}

// backstopClaimKey identifies one staged backstop-source claimed total.
type backstopClaimKey struct {
	user, backstop string
}

// foldBackstopClaim accumulates a backstop-source claim's Comet LP amount into
// the staged lifetime-claimed total for (user, backstop).
func (p *processor) foldBackstopClaim(user, backstop, amount string) {
	key := backstopClaimKey{user: user, backstop: backstop}
	sc, ok := p.stagedBackstopClaims[key]
	if !ok {
		sc = &stagedClaim{amount: new(big.Int)}
		p.stagedBackstopClaims[key] = sc
	}
	if delta, parsed := new(big.Int).SetString(amount, 10); parsed {
		sc.amount.Add(sc.amount, delta)
	} else {
		log.Debugf("blend: skipping unparseable backstop claim amount %q for user=%s backstop=%s", amount, user, backstop)
	}
	sc.ledger = p.ledgerNumber
}

// processContractDataChanges walks changes for every tracked contract and
// stages the decoded entries. Iteration order within each contract's slice
// is preserved (transaction application order), which is what makes LWW
// staging correct: a later entry in the slice always wins.
func (p *processor) processContractDataChanges(changes map[string][]ingest.Change) {
	for addr, entries := range changes {
		if _, tracked := p.blendContracts[addr]; !tracked {
			continue
		}
		for _, change := range entries {
			decoded, err := DecodeEntry(change)
			if err != nil {
				// The key symbol is one this package models, so a decode failure
				// means the owning contract's storage shape drifted from the
				// decoder; the entry is dropped, so surface it loudly.
				p.countDecodeFailure("entry")
				log.Warnf("blend: skipping malformed contract data entry on %s: %v", addr, err)
				continue
			}
			p.routeEntry(addr, decoded)
		}
	}
}

// routeEntry stages decoded per its Kind. addr is the contract that owns the
// ContractData change (the caller's map key into ContractDataChanges) — the
// correct pool identity for every kind except the backstop kinds, which
// carry their own Pool identity field (see DecodedEntry's godoc).
func (p *processor) routeEntry(addr string, decoded DecodedEntry) {
	// Backstop-shaped entries stage into pool/user-keyed tables, so they are
	// honored only from a pinned backstop; an impostor sharing the backstop
	// WASM (tracked but not pinned) is dropped. Pool-shaped entries key rows under their owning
	// pool address, so a junk pool only corrupts its own rows and stays open.
	if isBackstopKind(decoded.Kind) && !p.isPinnedBackstop(addr) {
		p.logSkippedImpostorBackstop(addr)
		return
	}

	switch decoded.Kind {
	case KindPoolInstance:
		p.stagePoolInstance(addr, decoded)
	case KindPositions:
		p.stagePositions(addr, decoded)
	case KindResConfig:
		p.stageResConfig(addr, decoded)
	case KindResData:
		p.stageResData(addr, decoded)
	case KindEmisData:
		p.stageEmisData(addr, decoded)
	case KindUserEmis:
		p.stageUserEmis(addr, decoded)
	case KindBackstopUserBalance:
		p.stageBackstopUserBalance(decoded)
	case KindBackstopPoolBalance:
		p.stageBackstopPoolBalance(decoded)
	case KindBackstopBEmisData:
		p.stageBackstopBEmisData(decoded)
	case KindBackstopUEmisData:
		p.stageBackstopUEmis(decoded)
	case KindAuction:
		p.stageAuction(addr, decoded)
	case KindRewardZone:
		p.stageRewardZone(addr, decoded)
	case KindIgnored:
		// KindIgnored never has anything to stage.
	}
}

// isBackstopKind reports whether kind is one of the backstop-owned entry kinds
// whose staged rows key on pool and/or user — the set gated to the pinned
// backstops (see BackstopPins).
func isBackstopKind(kind EntryKind) bool {
	switch kind {
	case KindBackstopUserBalance, KindBackstopPoolBalance, KindBackstopBEmisData, KindBackstopUEmisData, KindRewardZone:
		return true
	default:
		return false
	}
}

// logSkippedImpostorBackstop emits one debug log per unpinned contract per
// window when its backstop-shaped entries/events are dropped, deduped via
// loggedImpostorBackstops so a contract with many such changes logs once.
func (p *processor) logSkippedImpostorBackstop(addr string) {
	if _, done := p.loggedImpostorBackstops[addr]; done {
		return
	}
	p.loggedImpostorBackstops[addr] = struct{}{}
	log.Debugf("blend: skipping backstop-shaped state from unpinned contract %s", addr)
}

// isPinnedBackstop reports whether addr is one of this network's pinned
// backstop contracts.
func (p *processor) isPinnedBackstop(addr string) bool {
	_, ok := p.pinnedBackstops[addr]
	return ok
}

// stagePoolInstance merges a pool's instance-storage snapshot into its
// staged blend_pools row. Name, Admin, Backstop, and the PoolConfig fields are
// LWW independently: a later entry only overwrites Name, Admin, or Backstop
// when it decoded one (best-effort per entries.go), so a transient miss never
// clobbers an earlier known value. Removal is ignored — a pool's instance entry going
// away mid-window doesn't delete history, unlike Positions/BackstopUserBalance.
func (p *processor) stagePoolInstance(addr string, decoded DecodedEntry) {
	if decoded.PoolInstance == nil {
		return
	}
	sp, ok := p.stagedPools[addr]
	if !ok {
		sp = &blenddata.Pool{PoolContractID: types.AddressBytea(addr)}
		p.stagedPools[addr] = sp
	}
	inst := decoded.PoolInstance
	if inst.Name != nil {
		sp.Name = inst.Name
	}
	if inst.Admin != nil {
		sp.Admin = types.AddressBytea(*inst.Admin)
	}
	if inst.Backstop != nil {
		sp.BackstopContractID = types.AddressBytea(*inst.Backstop)
	}
	if inst.Oracle != "" {
		sp.OracleContractID = types.AddressBytea(inst.Oracle)
	}
	bstopRate := int32(inst.BstopRate)
	sp.BackstopRate = &bstopRate
	status := int32(inst.Status)
	sp.Status = &status
	maxPositions := int32(inst.MaxPositions)
	sp.MaxPositions = &maxPositions
	minCollateral := inst.MinCollateral
	sp.MinCollateral = &minCollateral
	sp.LastModifiedLedger = p.ledgerNumber
}

// stagePositions replaces (LWW) or removes the staged Positions snapshot for
// (pool, decoded.User). A snapshot's present set is the union of reserve
// indexes across Collateral/Liabilities/Supply, each defaulting to "0" in
// whichever of the three maps didn't carry that index. Either way it records
// what each reserve held at the end of this ledger (see stagedPositions.balances).
func (p *processor) stagePositions(pool string, decoded DecodedEntry) {
	key := blenddata.PoolUserKey{Pool: pool, User: decoded.User}
	if !decoded.Removed && decoded.Positions == nil {
		return
	}

	// Carry the balance history over from the entry this one replaces. A second
	// change in the same ledger replaces that ledger's record: only the balance
	// at the end of a ledger counts.
	var balances []balancesAtLedger
	if prev, ok := p.stagedPositions[key]; ok {
		balances = prev.balances
	}
	if n := len(balances); n > 0 && balances[n-1].ledger == p.ledgerNumber {
		balances = balances[:n-1]
	}
	now := balancesAtLedger{ledger: p.ledgerNumber, supply: map[uint32]*big.Int{}, debt: map[uint32]*big.Int{}}

	if decoded.Removed {
		p.stagedPositions[key] = &stagedPositions{removed: true, ledger: p.ledgerNumber, balances: append(balances, now)}
		return
	}

	present := make(map[uint32]tokenTriple)
	ensure := func(idx uint32) tokenTriple {
		if t, ok := present[idx]; ok {
			return t
		}
		return tokenTriple{supply: "0", collateral: "0", liability: "0"}
	}
	for idx, v := range decoded.Positions.Supply {
		t := ensure(idx)
		t.supply = v
		present[idx] = t
	}
	for idx, v := range decoded.Positions.Collateral {
		t := ensure(idx)
		t.collateral = v
		present[idx] = t
	}
	for idx, v := range decoded.Positions.Liabilities {
		t := ensure(idx)
		t.liability = v
		present[idx] = t
	}
	for idx, t := range present {
		now.supply[idx] = new(big.Int).Add(parseTokens(t.supply), parseTokens(t.collateral))
		now.debt[idx] = parseTokens(t.liability)
	}
	p.stagedPositions[key] = &stagedPositions{present: present, ledger: p.ledgerNumber, balances: append(balances, now)}
}

// stageResConfig merges (LWW) a reserve's config half into its staged row,
// independently of any data half already staged for the same (pool, asset).
func (p *processor) stageResConfig(pool string, decoded DecodedEntry) {
	if decoded.ResConfig == nil {
		return
	}
	key := poolAssetKey{Pool: pool, Asset: decoded.Asset}
	sr, ok := p.stagedReserves[key]
	if !ok {
		sr = &stagedReserve{}
		p.stagedReserves[key] = sr
	}
	sr.config = decoded.ResConfig
	sr.ledger = p.ledgerNumber
}

// stageResData merges (LWW) a reserve's data half into its staged row,
// independently of any config half already staged for the same (pool, asset).
func (p *processor) stageResData(pool string, decoded DecodedEntry) {
	if decoded.ResData == nil {
		return
	}
	key := poolAssetKey{Pool: pool, Asset: decoded.Asset}
	sr, ok := p.stagedReserves[key]
	if !ok {
		sr = &stagedReserve{}
		p.stagedReserves[key] = sr
	}
	sr.data = decoded.ResData
	sr.ledger = p.ledgerNumber
}

// stageEmisData replaces (LWW) the staged reserve-emission row for one
// pool's reserve token.
func (p *processor) stageEmisData(pool string, decoded DecodedEntry) {
	if decoded.EmisData == nil {
		return
	}
	key := poolTokenKey{Pool: pool, TokenID: decoded.TokenID}
	p.stagedReserveEmissions[key] = &stagedResEmission{data: decoded.EmisData, ledger: p.ledgerNumber}
}

// stageUserEmis replaces (LWW) the staged user reserve-emission accrual,
// keyed with Source = pool (the emitting contract).
func (p *processor) stageUserEmis(pool string, decoded DecodedEntry) {
	if decoded.UserEmis == nil {
		return
	}
	key := emisKey{Source: pool, User: decoded.User, TokenID: int32(decoded.TokenID)}
	p.stagedUserEmissions[key] = &stagedUserEmission{data: decoded.UserEmis, ledger: p.ledgerNumber}
}

// stageBackstopUserBalance replaces (LWW) or removes the staged backstop
// position for (decoded.Pool, decoded.User), mirroring stagePositions.
func (p *processor) stageBackstopUserBalance(decoded DecodedEntry) {
	key := blenddata.PoolUserKey{Pool: decoded.Pool, User: decoded.User}
	if decoded.Removed {
		p.stagedBackstopPositions[key] = &stagedBackstopPosition{removed: true, ledger: p.ledgerNumber}
		return
	}
	if decoded.BackstopUserBalance == nil {
		return
	}
	q4w := make([]blenddata.Q4W, 0, len(decoded.BackstopUserBalance.Q4W))
	for _, q := range decoded.BackstopUserBalance.Q4W {
		q4w = append(q4w, blenddata.Q4W{Amount: q.Amount, Expiration: int64(q.Exp)})
	}
	p.stagedBackstopPositions[key] = &stagedBackstopPosition{
		shares: decoded.BackstopUserBalance.Shares,
		q4w:    q4w,
		ledger: p.ledgerNumber,
	}
}

// stageBackstopPoolBalance merges (LWW) a backstop pool's balance half into
// its staged row, independently of any emission half already staged.
func (p *processor) stageBackstopPoolBalance(decoded DecodedEntry) {
	if decoded.BackstopPoolBalance == nil {
		return
	}
	sb, ok := p.stagedBackstopPools[decoded.Pool]
	if !ok {
		sb = &stagedBackstopPool{}
		p.stagedBackstopPools[decoded.Pool] = sb
	}
	sb.balance = decoded.BackstopPoolBalance
	sb.ledger = p.ledgerNumber
}

// stageBackstopBEmisData merges (LWW) a backstop pool's emission half into
// its staged row, independently of any balance half already staged. A Void
// (Option::None) payload is nil per DecodedEntry's contract and is treated
// as nothing-to-stage, same as a removal.
func (p *processor) stageBackstopBEmisData(decoded DecodedEntry) {
	if decoded.EmisData == nil {
		return
	}
	sb, ok := p.stagedBackstopPools[decoded.Pool]
	if !ok {
		sb = &stagedBackstopPool{}
		p.stagedBackstopPools[decoded.Pool] = sb
	}
	sb.emis = decoded.EmisData
	sb.ledger = p.ledgerNumber
}

// stageBackstopUEmis replaces (LWW) the staged user backstop-emission
// accrual, keyed with Source = the backstopped pool (from decoded.Pool) and
// TokenID = blenddata.BackstopEmissionTokenID. A Void payload is nil and
// treated as nothing-to-stage, same as stageBackstopBEmisData.
func (p *processor) stageBackstopUEmis(decoded DecodedEntry) {
	if decoded.UserEmis == nil {
		return
	}
	key := emisKey{Source: decoded.Pool, User: decoded.User, TokenID: blenddata.BackstopEmissionTokenID}
	p.stagedUserEmissions[key] = &stagedUserEmission{data: decoded.UserEmis, ledger: p.ledgerNumber}
}

// stageAuction replaces (LWW) or removes the staged auction for (pool,
// decoded.User, decoded.AuctionType). A later entry for the same key always
// wins: a created-then-filled auction within one window nets to removed, and a
// created-then-partially-filled one nets to the latest snapshot.
func (p *processor) stageAuction(pool string, decoded DecodedEntry) {
	key := auctionStageKey{Pool: pool, User: decoded.User, AuctionType: decoded.AuctionType}
	if decoded.Removed {
		p.stagedAuctions[key] = &stagedAuction{removed: true, ledger: p.ledgerNumber}
		return
	}
	if decoded.Auction == nil {
		return
	}
	p.stagedAuctions[key] = &stagedAuction{data: decoded.Auction, ledger: p.ledgerNumber}
}

// stageRewardZone overwrites (LWW) the staged reward-zone membership of
// backstop. A live entry stages its pool list; a removal stages an empty list.
// RZ deletion is a theoretical case — the entry going away means no reward
// zone, and absolute-empty (which clears that backstop's pools) is the safe
// fold. Entries arrive in tx-application order, so the later ledger's list wins.
func (p *processor) stageRewardZone(backstop string, decoded DecodedEntry) {
	pools := decoded.RewardZone
	if decoded.Removed {
		pools = nil
	}
	p.stagedRewardZones[backstop] = &stagedRewardZone{pools: pools, ledger: p.ledgerNumber}
}

// indexContracts rebuilds the per-ledger tracked-contract index (pools and
// backstops) plus each contract's wasm hash, from input.ProtocolContracts.
func (p *processor) indexContracts(contracts []data.ProtocolContracts) {
	p.blendContracts = make(map[string]struct{}, len(contracts))
	p.contractWasmHash = make(map[string]types.HashBytea, len(contracts))
	for _, c := range contracts {
		// ContractID is a hex-encoded string of the 32 raw bytes (types.HashBytea).
		raw, err := hex.DecodeString(string(c.ContractID))
		if err != nil {
			log.Warnf("blend: skipping contract with invalid hex ID %q: %v", c.ContractID, err)
			continue
		}
		addr, err := strkey.Encode(strkey.VersionByteContract, raw)
		if err != nil {
			log.Warnf("blend: skipping contract with invalid ID (%d bytes): %v", len(raw), err)
			continue
		}
		p.blendContracts[addr] = struct{}{}
		p.contractWasmHash[addr] = c.WasmHash
	}
}

// Reset clears the staged sets for the next window. ledgerNumber is
// intentionally left untouched — ProcessLedger sets it each ledger.
func (p *processor) Reset() {
	p.stagedStateChanges = nil
	p.stagedPools = map[string]*blenddata.Pool{}
	p.stagedPositions = map[blenddata.PoolUserKey]*stagedPositions{}
	p.stagedBasisOps = map[netKey][]basisOp{}
	p.stagedReserves = map[poolAssetKey]*stagedReserve{}
	p.stagedBackstopPositions = map[blenddata.PoolUserKey]*stagedBackstopPosition{}
	p.stagedBackstopPools = map[string]*stagedBackstopPool{}
	p.stagedReserveEmissions = map[poolTokenKey]*stagedResEmission{}
	p.stagedUserEmissions = map[emisKey]*stagedUserEmission{}
	p.stagedPoolClaims = map[blenddata.PoolUserKey]*stagedClaim{}
	p.stagedBackstopClaims = map[backstopClaimKey]*stagedClaim{}
	p.stagedAuctions = map[auctionStageKey]*stagedAuction{}
	p.stagedRewardZones = map[string]*stagedRewardZone{}
	p.loggedImpostorBackstops = map[string]struct{}{}
	p.needsReset = false
}

// PersistHistory writes staged state changes inside the CAS transaction.
func (p *processor) PersistHistory(ctx context.Context, dbTx pgx.Tx) error {
	p.needsReset = true
	if len(p.stagedStateChanges) == 0 {
		return nil
	}
	// Assign deterministic state_change_ids in emission order, namespaced under
	// the Blend base so they can never collide with the main indexer's or
	// SEP-41's IDs for the same operation (see types.AssignStateChangeOrdinals).
	types.AssignStateChangeOrdinals(p.stagedStateChanges, p.StateChangeOrdinalBase())
	if _, err := p.stateChanges.BatchCopy(ctx, dbTx, p.stagedStateChanges); err != nil {
		return fmt.Errorf("persisting %d blend state changes for ledger %d: %w", len(p.stagedStateChanges), p.ledgerNumber, err)
	}
	return nil
}

// WipeCurrentState deletes every Blend current-state row (pools, positions,
// reserves, backstop, emissions, claimed totals, oracle prices, auctions) in
// the caller's transaction. See ProtocolProcessor.
func (p *processor) WipeCurrentState(ctx context.Context, dbTx pgx.Tx) error {
	if err := blenddata.WipeCurrentState(ctx, dbTx); err != nil {
		return fmt.Errorf("wiping Blend current state: %w", err)
	}
	return nil
}

// PersistCurrentState writes every staged current-state set in the order
// required by cross-table dependencies:
//  1. pools, then reserves — the cost-basis SQL resolves an asset to a
//     reserve_index via blend_reserves, so reserves must exist before
//     positions are applied.
//  2. positions: delete removed groups, then zero/upsert/cost basis, so a
//     Positions entry removed and re-created within the same window nets to
//     the recreate rather than a delete-after-upsert race.
//  3. backstop positions, backstop pools, reserve emissions, user emissions,
//     lifetime claimed totals, and auctions. These groups are keyed by
//     account/pool only (no asset→reserve resolution), so their order among
//     themselves and relative to positions does not matter.
//  4. reward zone, dead last: SetRewardZone flips in_reward_zone on existing
//     blend_pools rows, so it must run after the pools upsert (step 1) to see a
//     pool created in the same window.
func (p *processor) PersistCurrentState(ctx context.Context, dbTx pgx.Tx) error {
	p.needsReset = true

	if err := p.persistPools(ctx, dbTx); err != nil {
		return err
	}
	if err := p.persistReserves(ctx, dbTx); err != nil {
		return err
	}
	if err := p.persistPositions(ctx, dbTx); err != nil {
		return err
	}
	if err := p.persistBackstopPositions(ctx, dbTx); err != nil {
		return err
	}
	if err := p.persistBackstopPools(ctx, dbTx); err != nil {
		return err
	}
	if err := p.persistReserveEmissions(ctx, dbTx); err != nil {
		return err
	}
	if err := p.persistUserEmissions(ctx, dbTx); err != nil {
		return err
	}
	if err := p.persistClaims(ctx, dbTx); err != nil {
		return err
	}
	if err := p.persistAuctions(ctx, dbTx); err != nil {
		return err
	}
	if err := p.persistRewardZone(ctx, dbTx); err != nil {
		return err
	}
	return nil
}

// persistPools upserts staged blend_pools rows and, for any pool whose
// instance entry carried a Name, enriches protocol_contracts.name so the
// pool's display name surfaces through the generic contract lookup too. A
// pool with an unknown wasm hash (not present in this ledger's
// ProtocolContracts) is skipped for the enrichment half only — blend_pools
// itself is unaffected.
func (p *processor) persistPools(ctx context.Context, dbTx pgx.Tx) error {
	if len(p.stagedPools) == 0 {
		return nil
	}

	rows := make([]blenddata.Pool, 0, len(p.stagedPools))
	var nameRows []data.ProtocolContracts
	for addr, sp := range p.stagedPools {
		rows = append(rows, *sp)
		if sp.Name == nil {
			continue
		}
		wasmHash, ok := p.contractWasmHash[addr]
		if !ok {
			continue
		}
		raw, err := strkey.Decode(strkey.VersionByteContract, addr)
		if err != nil {
			log.Debugf("blend: skipping protocol_contracts name enrichment for undecodable pool address %q: %v", addr, err)
			continue
		}
		nameRows = append(nameRows, data.ProtocolContracts{
			ContractID: types.HashBytea(hex.EncodeToString(raw)),
			WasmHash:   wasmHash,
			Name:       sp.Name,
		})
	}

	if err := p.pools.BatchUpsert(ctx, dbTx, rows); err != nil {
		return fmt.Errorf("upserting %d blend pools for ledger %d: %w", len(rows), p.ledgerNumber, err)
	}
	if len(nameRows) > 0 && p.protocolContracts != nil {
		if err := p.protocolContracts.BatchInsert(ctx, dbTx, nameRows); err != nil {
			return fmt.Errorf("enriching protocol_contracts names for ledger %d: %w", p.ledgerNumber, err)
		}
	}
	return nil
}

// persistReserves upserts full reserve rows for reserves whose config AND
// data halves were both staged this window, and partially updates just the
// staged half otherwise. See stagedReserve's godoc for why the halves are
// staged independently.
func (p *processor) persistReserves(ctx context.Context, dbTx pgx.Tx) error {
	if len(p.stagedReserves) == 0 {
		return nil
	}

	var fullRows []blenddata.Reserve
	var dataRows []blenddata.ReserveDataUpdate
	var configRows []blenddata.ReserveConfigUpdate
	for key, sr := range p.stagedReserves {
		if sr.config != nil && sr.data == nil {
			// ResData wasn't observed alongside this window's new/changed
			// ResConfig. In practice set_reserve always writes both entries
			// together, so this is defensive: a config-only partial update
			// leaves the live rate/supply columns untouched, degrading an
			// invariant violation to a stale data half (or, for a reserve
			// with no row yet, a skip until its ResData arrives) instead of
			// overwriting real rates with zeros.
			configRows = append(configRows, blenddata.ReserveConfigUpdate{
				Pool:         key.Pool,
				Asset:        key.Asset,
				Decimals:     int32(sr.config.Decimals),
				CFactor:      int32(sr.config.CFactor),
				LFactor:      int32(sr.config.LFactor),
				Util:         int32(sr.config.Util),
				MaxUtil:      int32(sr.config.MaxUtil),
				RBase:        int32(sr.config.RBase),
				ROne:         int32(sr.config.ROne),
				RTwo:         int32(sr.config.RTwo),
				RThree:       int32(sr.config.RThree),
				Reactivity:   int32(sr.config.Reactivity),
				SupplyCap:    sr.config.SupplyCap,
				Enabled:      sr.config.Enabled,
				LedgerNumber: sr.ledger,
			})
			continue
		}
		if sr.config != nil {
			row := blenddata.Reserve{
				PoolContractID:     types.AddressBytea(key.Pool),
				AssetContractID:    types.AddressBytea(key.Asset),
				ReserveIndex:       int32(sr.config.Index),
				Decimals:           int32(sr.config.Decimals),
				CFactor:            int32(sr.config.CFactor),
				LFactor:            int32(sr.config.LFactor),
				Util:               int32(sr.config.Util),
				MaxUtil:            int32(sr.config.MaxUtil),
				RBase:              int32(sr.config.RBase),
				ROne:               int32(sr.config.ROne),
				RTwo:               int32(sr.config.RTwo),
				RThree:             int32(sr.config.RThree),
				Reactivity:         int32(sr.config.Reactivity),
				SupplyCap:          sr.config.SupplyCap,
				Enabled:            sr.config.Enabled,
				LastModifiedLedger: sr.ledger,
				BRate:              sr.data.BRate,
				DRate:              sr.data.DRate,
				BSupply:            sr.data.BSupply,
				DSupply:            sr.data.DSupply,
				IRMod:              sr.data.IRMod,
				BackstopCredit:     sr.data.BackstopCredit,
				LastTime:           int64(sr.data.LastTime),
			}
			fullRows = append(fullRows, row)
			continue
		}
		if sr.data != nil {
			dataRows = append(dataRows, blenddata.ReserveDataUpdate{
				Pool:           key.Pool,
				Asset:          key.Asset,
				BRate:          sr.data.BRate,
				DRate:          sr.data.DRate,
				IRMod:          sr.data.IRMod,
				BSupply:        sr.data.BSupply,
				DSupply:        sr.data.DSupply,
				BackstopCredit: sr.data.BackstopCredit,
				LastTime:       int64(sr.data.LastTime),
				LedgerNumber:   sr.ledger,
			})
		}
	}

	if len(fullRows) > 0 {
		if err := p.reserves.BatchUpsert(ctx, dbTx, fullRows); err != nil {
			return fmt.Errorf("upserting %d blend reserves for ledger %d: %w", len(fullRows), p.ledgerNumber, err)
		}
	}
	if len(dataRows) > 0 {
		if err := p.reserves.BatchUpdateData(ctx, dbTx, dataRows); err != nil {
			return fmt.Errorf("updating %d blend reserve data rows for ledger %d: %w", len(dataRows), p.ledgerNumber, err)
		}
	}
	if len(configRows) > 0 {
		if err := p.reserves.BatchUpdateConfig(ctx, dbTx, configRows); err != nil {
			return fmt.Errorf("updating %d blend reserve config rows for ledger %d: %w", len(configRows), p.ledgerNumber, err)
		}
	}
	return nil
}

// persistPositions applies every staged position mutation in the order
// DeleteByPoolUser -> ZeroAbsentReserves -> BatchUpsertSnapshots ->
// BatchApplyCostBasis, the last with the rows costBasisRows folds. Each staged (pool, user)
// key is either a removal or a snapshot (never both), so delete and
// zero/upsert never target the same key within one window.
func (p *processor) persistPositions(ctx context.Context, dbTx pgx.Tx) error {
	var deleteKeys []blenddata.PoolUserKey
	var presences []blenddata.PositionPresence
	var snapshots []blenddata.PositionSnapshot
	for key, sp := range p.stagedPositions {
		if sp.removed {
			deleteKeys = append(deleteKeys, key)
			continue
		}
		indexes := make([]int32, 0, len(sp.present))
		for idx := range sp.present {
			indexes = append(indexes, int32(idx))
		}
		presences = append(presences, blenddata.PositionPresence{
			Pool: key.Pool, User: key.User, PresentIndexes: indexes, LedgerNumber: sp.ledger,
		})
		for idx, t := range sp.present {
			snapshots = append(snapshots, blenddata.PositionSnapshot{
				Pool: key.Pool, User: key.User, ReserveIndex: int32(idx),
				SupplyBTokens: t.supply, CollateralBTokens: t.collateral, LiabilityDTokens: t.liability,
				LedgerNumber: sp.ledger,
			})
		}
	}

	if len(deleteKeys) > 0 {
		if err := p.positions.DeleteByPoolUser(ctx, dbTx, deleteKeys); err != nil {
			return fmt.Errorf("deleting %d blend positions for ledger %d: %w", len(deleteKeys), p.ledgerNumber, err)
		}
	}
	if len(presences) > 0 {
		if err := p.positions.ZeroAbsentReserves(ctx, dbTx, presences); err != nil {
			return fmt.Errorf("zeroing absent blend reserves for ledger %d: %w", p.ledgerNumber, err)
		}
	}
	if len(snapshots) > 0 {
		if err := p.positions.BatchUpsertSnapshots(ctx, dbTx, snapshots); err != nil {
			return fmt.Errorf("upserting %d blend position snapshots for ledger %d: %w", len(snapshots), p.ledgerNumber, err)
		}
	}

	basisRows, err := p.costBasisRows(ctx, dbTx)
	if err != nil {
		return err
	}
	if len(basisRows) > 0 {
		if err := p.positions.BatchApplyCostBasis(ctx, dbTx, basisRows); err != nil {
			return fmt.Errorf("applying %d blend position cost-basis updates for ledger %d: %w", len(basisRows), p.ledgerNumber, err)
		}
	}
	return nil
}

// costBasisRows folds the staged basisOps into one cost-basis update per
// (pool, user, asset).
//
// The cost basis of a side is what the account put into the tokens it still
// holds there. Underlying that comes in is added. When tokens leave, the same
// share of the cost basis leaves with them: withdrawing 60 of a position worth
// 110 removes 60/110 of its cost basis. A full exit therefore leaves zero, and
// the next deposit starts a new cost basis. The supply side (supply +
// collateral bTokens, net_supplied) and the debt side (liability dTokens,
// net_borrowed) are folded independently.
//
// The share that stays is (tokens after) / (tokens before). Both come from the
// Positions entry: its balance at the end of a ledger, walked back through that
// ledger's ops. Balances are keyed by reserve index and ops by asset, so this
// reads the pools' (asset, index) pairs from blend_reserves. It must run after
// persistReserves in the same transaction to see reserves created in the
// window.
//
// Every op either scales the cost basis or adds to it, so any run of ops is
// one scale and one add. That keeps the result the same however the ledgers
// are grouped into windows, up to the rounding applied when a row is written.
func (p *processor) costBasisRows(ctx context.Context, dbTx pgx.Tx) ([]blenddata.PositionBasisUpdate, error) {
	if len(p.stagedBasisOps) == 0 {
		return nil, nil
	}

	poolSet := map[string]struct{}{}
	for key := range p.stagedBasisOps {
		poolSet[key.Pool] = struct{}{}
	}
	pools := make([]string, 0, len(poolSet))
	for pool := range poolSet {
		pools = append(pools, pool)
	}
	reserveIndexes, err := p.reserves.GetAssetIndexes(ctx, dbTx, pools)
	if err != nil {
		return nil, fmt.Errorf("reading blend reserve indexes for ledger %d: %w", p.ledgerNumber, err)
	}
	indexByAsset := make(map[poolAssetKey]uint32, len(reserveIndexes))
	for _, r := range reserveIndexes {
		indexByAsset[poolAssetKey{Pool: r.Pool, Asset: r.Asset}] = uint32(r.ReserveIndex)
	}

	rows := make([]blenddata.PositionBasisUpdate, 0, len(p.stagedBasisOps))
	for key, ops := range p.stagedBasisOps {
		sp := p.stagedPositions[blenddata.PoolUserKey{Pool: key.Pool, User: key.User}]
		idx, indexed := indexByAsset[poolAssetKey{Pool: key.Pool, Asset: key.Asset}]

		supplied, borrowed := newBasisFold(), newBasisFold()
		for start := 0; start < len(ops); {
			end := start
			for end < len(ops) && ops[end].ledger == ops[start].ledger {
				end++
			}
			var supplyEnd, debtEnd *big.Int
			if sp != nil && indexed {
				supplyEnd, debtEnd, _ = sp.balancesAt(ops[start].ledger, idx)
			}
			supplied.apply(ops[start:end], false, supplyEnd)
			borrowed.apply(ops[start:end], true, debtEnd)
			supplied.limitPrecision()
			borrowed.limitPrecision()
			start = end
		}
		rows = append(rows, blenddata.PositionBasisUpdate{
			Pool: key.Pool, User: key.User, Asset: key.Asset,
			Supplied: supplied.change(), Borrowed: borrowed.change(),
			LedgerNumber: ops[len(ops)-1].ledger,
		})
	}
	return rows, nil
}

// basisFold is the combined effect of a run of basisOps on one cost basis:
// new = old × factor + add + addTokens × rate.
type basisFold struct {
	factor, add, addTokens *big.Rat
}

func newBasisFold() *basisFold {
	return &basisFold{factor: big.NewRat(1, 1), add: new(big.Rat), addTokens: new(big.Rat)}
}

// scale keeps share of everything folded so far.
func (b *basisFold) scale(share *big.Rat) {
	b.factor.Mul(b.factor, share)
	b.add.Mul(b.add, share)
	b.addTokens.Mul(b.addTokens, share)
}

// apply folds one ledger's ops for one side, in chain order. end is that
// side's balance at the end of the ledger, or nil when it is not known (no
// Positions entry was staged for the ledger, or the asset has no reserve row).
// A removal whose balance is not known subtracts what left instead of scaling.
func (b *basisFold) apply(ops []basisOp, debt bool, end *big.Int) {
	// The balance right after each op, walking back from the end of the ledger.
	after := make([]*big.Int, len(ops))
	if end != nil {
		balance := new(big.Int).Set(end)
		for i := len(ops) - 1; i >= 0; i-- {
			if ops[i].debt != debt {
				continue
			}
			after[i] = new(big.Int).Set(balance)
			balance.Sub(balance, ops[i].tokens)
		}
	}

	for i, op := range ops {
		if op.debt != debt {
			continue
		}
		switch op.kind {
		case basisAdd:
			b.add.Add(b.add, new(big.Rat).SetInt(op.amount))
		case basisAddTokens:
			b.addTokens.Add(b.addTokens, new(big.Rat).SetInt(op.tokens))
		case basisClear:
			b.scale(new(big.Rat))
		case basisRemove:
			switch {
			case after[i] != nil:
				b.scale(keptShare(after[i], op.tokens))
			case op.amount != nil:
				b.add.Add(b.add, new(big.Rat).SetInt(op.amount))
			default:
				b.addTokens.Add(b.addTokens, new(big.Rat).SetInt(op.tokens))
			}
		}
	}
}

// keptShare returns the share of a position that stays when tokens (negative)
// leave it and after is what it holds afterwards: after / (after - tokens),
// kept within [0, 1].
func keptShare(after, tokens *big.Int) *big.Rat {
	if after.Sign() <= 0 {
		return new(big.Rat)
	}
	before := new(big.Int).Sub(after, tokens)
	if before.Cmp(after) <= 0 {
		return big.NewRat(1, 1)
	}
	return new(big.Rat).SetFrac(after, before)
}

// basisDigits is the number of decimal places a basisFold is kept and written
// with. A factor is at most 1, so for a cost basis of up to 30 digits the error
// in the product stays far below one unit.
const basisDigits = 40

// limitPrecision rounds the fold to basisDigits decimal places. The exact
// fractions grow with every removal, so a window with thousands of ops for one
// position would otherwise get slower with each one.
func (b *basisFold) limitPrecision() {
	for _, r := range []*big.Rat{b.factor, b.add, b.addTokens} {
		if r.IsInt() {
			continue
		}
		// FloatString yields a plain decimal, which SetString always parses.
		r.SetString(r.FloatString(basisDigits))
	}
}

func (b *basisFold) change() blenddata.BasisChange {
	return blenddata.BasisChange{
		Factor:    b.factor.FloatString(basisDigits),
		Add:       b.add.FloatString(basisDigits),
		AddTokens: b.addTokens.FloatString(basisDigits),
	}
}

// persistBackstopPositions deletes removed backstop positions and upserts
// the rest, mirroring persistPositions' delete-then-upsert split.
func (p *processor) persistBackstopPositions(ctx context.Context, dbTx pgx.Tx) error {
	if len(p.stagedBackstopPositions) == 0 {
		return nil
	}

	var deleteKeys []blenddata.PoolUserKey
	var rows []blenddata.BackstopPosition
	for key, sb := range p.stagedBackstopPositions {
		if sb.removed {
			deleteKeys = append(deleteKeys, key)
			continue
		}
		rows = append(rows, blenddata.BackstopPosition{
			PoolContractID:     types.AddressBytea(key.Pool),
			UserAccountID:      types.AddressBytea(key.User),
			Shares:             sb.shares,
			Q4W:                sb.q4w,
			LastModifiedLedger: sb.ledger,
		})
	}

	if len(deleteKeys) > 0 {
		if err := p.backstopPositions.DeleteByPoolUser(ctx, dbTx, deleteKeys); err != nil {
			return fmt.Errorf("deleting %d blend backstop positions for ledger %d: %w", len(deleteKeys), p.ledgerNumber, err)
		}
	}
	if len(rows) > 0 {
		if err := p.backstopPositions.BatchUpsert(ctx, dbTx, rows); err != nil {
			return fmt.Errorf("upserting %d blend backstop positions for ledger %d: %w", len(rows), p.ledgerNumber, err)
		}
	}
	return nil
}

// persistBackstopPools upserts the balance and emission halves of staged
// blend_backstop_pools rows independently, per stagedBackstopPool's LWW split.
func (p *processor) persistBackstopPools(ctx context.Context, dbTx pgx.Tx) error {
	if len(p.stagedBackstopPools) == 0 {
		return nil
	}

	var balRows []blenddata.BackstopPool
	var emisRows []blenddata.BackstopPoolEmission
	for addr, sb := range p.stagedBackstopPools {
		if sb.balance != nil {
			balRows = append(balRows, blenddata.BackstopPool{
				PoolContractID:     types.AddressBytea(addr),
				Shares:             sb.balance.Shares,
				Tokens:             sb.balance.Tokens,
				Q4W:                sb.balance.Q4W,
				LastModifiedLedger: sb.ledger,
			})
		}
		if sb.emis != nil {
			eps := int64(sb.emis.Eps)
			idx := sb.emis.Index
			exp := int64(sb.emis.Expiration)
			lastTime := int64(sb.emis.LastTime)
			emisRows = append(emisRows, blenddata.BackstopPoolEmission{
				Pool:           addr,
				EmisEps:        &eps,
				EmisIndex:      &idx,
				EmisExpiration: &exp,
				EmisLastTime:   &lastTime,
				LedgerNumber:   sb.ledger,
			})
		}
	}

	if len(balRows) > 0 {
		if err := p.backstopPools.BatchUpsertBalances(ctx, dbTx, balRows); err != nil {
			return fmt.Errorf("upserting %d blend backstop pool balances for ledger %d: %w", len(balRows), p.ledgerNumber, err)
		}
	}
	if len(emisRows) > 0 {
		if err := p.backstopPools.BatchUpsertEmissions(ctx, dbTx, emisRows); err != nil {
			return fmt.Errorf("upserting %d blend backstop pool emissions for ledger %d: %w", len(emisRows), p.ledgerNumber, err)
		}
	}
	return nil
}

// persistReserveEmissions upserts staged blend_reserve_emissions rows.
func (p *processor) persistReserveEmissions(ctx context.Context, dbTx pgx.Tx) error {
	if len(p.stagedReserveEmissions) == 0 {
		return nil
	}

	rows := make([]blenddata.ReserveEmission, 0, len(p.stagedReserveEmissions))
	for key, sr := range p.stagedReserveEmissions {
		rows = append(rows, blenddata.ReserveEmission{
			PoolContractID:     types.AddressBytea(key.Pool),
			ReserveTokenID:     int32(key.TokenID),
			Eps:                int64(sr.data.Eps),
			EmissionIndex:      sr.data.Index,
			Expiration:         int64(sr.data.Expiration),
			LastTime:           int64(sr.data.LastTime),
			LastModifiedLedger: sr.ledger,
		})
	}
	if err := p.reserveEmissions.BatchUpsert(ctx, dbTx, rows); err != nil {
		return fmt.Errorf("upserting %d blend reserve emissions for ledger %d: %w", len(rows), p.ledgerNumber, err)
	}
	return nil
}

// persistUserEmissions upserts staged blend_emissions rows (reserve-emission
// and backstop-emission accrual streams alike).
func (p *processor) persistUserEmissions(ctx context.Context, dbTx pgx.Tx) error {
	if len(p.stagedUserEmissions) == 0 {
		return nil
	}

	rows := make([]blenddata.Emission, 0, len(p.stagedUserEmissions))
	for key, su := range p.stagedUserEmissions {
		rows = append(rows, blenddata.Emission{
			SourceContractID:   types.AddressBytea(key.Source),
			UserAccountID:      types.AddressBytea(key.User),
			TokenID:            key.TokenID,
			EmissionIndex:      su.data.Index,
			Accrued:            su.data.Accrued,
			LastModifiedLedger: su.ledger,
		})
	}
	if err := p.emissions.BatchUpsert(ctx, dbTx, rows); err != nil {
		return fmt.Errorf("upserting %d blend user emissions for ledger %d: %w", len(rows), p.ledgerNumber, err)
	}
	return nil
}

// persistClaims applies the staged lifetime-claimed accumulators: pool-source
// BLND per (pool, user) and account-wide backstop-source Comet LP per user. The
// staged maps already pre-aggregate per key, satisfying the writers' one-key-
// per-batch contract.
func (p *processor) persistClaims(ctx context.Context, dbTx pgx.Tx) error {
	if len(p.stagedPoolClaims) > 0 {
		poolRows := make([]blenddata.PoolClaimedDelta, 0, len(p.stagedPoolClaims))
		for key, sc := range p.stagedPoolClaims {
			poolRows = append(poolRows, blenddata.PoolClaimedDelta{
				Pool: key.Pool, User: key.User, ClaimedBlnd: sc.amount.String(), LedgerNumber: sc.ledger,
			})
		}
		if err := p.poolClaimed.BatchApplyDeltas(ctx, dbTx, poolRows); err != nil {
			return fmt.Errorf("applying %d blend pool claimed deltas for ledger %d: %w", len(poolRows), p.ledgerNumber, err)
		}
	}

	if len(p.stagedBackstopClaims) > 0 {
		backstopRows := make([]blenddata.BackstopClaimedDelta, 0, len(p.stagedBackstopClaims))
		for key, sc := range p.stagedBackstopClaims {
			backstopRows = append(backstopRows, blenddata.BackstopClaimedDelta{
				User: key.user, Backstop: key.backstop, ClaimedLp: sc.amount.String(), LedgerNumber: sc.ledger,
			})
		}
		if err := p.backstopClaimed.BatchApplyDeltas(ctx, dbTx, backstopRows); err != nil {
			return fmt.Errorf("applying %d blend backstop claimed deltas for ledger %d: %w", len(backstopRows), p.ledgerNumber, err)
		}
	}
	return nil
}

// persistAuctions deletes staged removed auctions then upserts the live ones,
// mirroring persistPositions' delete-then-write split so an auction removed and
// re-created within one window converges on the recreate.
func (p *processor) persistAuctions(ctx context.Context, dbTx pgx.Tx) error {
	if len(p.stagedAuctions) == 0 {
		return nil
	}

	var deleteKeys []blenddata.AuctionKey
	var rows []blenddata.Auction
	for key, sa := range p.stagedAuctions {
		if sa.removed {
			deleteKeys = append(deleteKeys, blenddata.AuctionKey{
				Pool:        types.AddressBytea(key.Pool),
				User:        types.AddressBytea(key.User),
				AuctionType: key.AuctionType,
			})
			continue
		}
		rows = append(rows, blenddata.Auction{
			Pool:               types.AddressBytea(key.Pool),
			User:               types.AddressBytea(key.User),
			AuctionType:        key.AuctionType,
			Bid:                sa.data.Bid,
			Lot:                sa.data.Lot,
			StartBlock:         sa.data.Block,
			LastModifiedLedger: sa.ledger,
		})
	}

	if len(deleteKeys) > 0 {
		if err := p.auctions.DeleteByKey(ctx, dbTx, deleteKeys); err != nil {
			return fmt.Errorf("deleting %d blend auctions for ledger %d: %w", len(deleteKeys), p.ledgerNumber, err)
		}
	}
	if len(rows) > 0 {
		if err := p.auctions.BatchUpsert(ctx, dbTx, rows); err != nil {
			return fmt.Errorf("upserting %d blend auctions for ledger %d: %w", len(rows), p.ledgerNumber, err)
		}
	}
	return nil
}

// persistRewardZone sets each backstop's exact reward-zone membership from its
// staged list (a no-op for backstops with no RZ entry this window). Backstops
// are written in address order for determinism. It runs after persistPools so
// a pool created in the same window exists before its in_reward_zone flag is
// flipped.
func (p *processor) persistRewardZone(ctx context.Context, dbTx pgx.Tx) error {
	for _, backstop := range slices.Sorted(maps.Keys(p.stagedRewardZones)) {
		rz := p.stagedRewardZones[backstop]
		poolIDs := make([]types.AddressBytea, 0, len(rz.pools))
		for _, pool := range rz.pools {
			poolIDs = append(poolIDs, types.AddressBytea(pool))
		}
		if err := p.pools.SetRewardZone(ctx, dbTx, types.AddressBytea(backstop), poolIDs, int32(rz.ledger)); err != nil {
			return fmt.Errorf("setting blend reward zone of backstop %s for ledger %d: %w", backstop, p.ledgerNumber, err)
		}
	}
	return nil
}

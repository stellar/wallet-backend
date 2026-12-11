package blend

import (
	"context"
	"math/big"
	"testing"

	"github.com/stellar/go-stellar-sdk/ingest"
	"github.com/stellar/go-stellar-sdk/xdr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/stellar/wallet-backend/internal/data"
	blenddata "github.com/stellar/wallet-backend/internal/data/blend"
	"github.com/stellar/wallet-backend/internal/indexer"
	"github.com/stellar/wallet-backend/internal/services"
)

// holdings is a user's Positions entry at the end of a ledger, as bTokens and
// dTokens per reserve index.
type holdings struct {
	supply, collateral, liabilities map[uint32]int64
}

func (h holdings) scVal() xdr.ScVal {
	entries := func(m map[uint32]int64) []xdr.ScMapEntry {
		out := make([]xdr.ScMapEntry, 0, len(m))
		for idx, v := range m {
			out = append(out, u32Entry(idx, i128ScVal(v)))
		}
		return out
	}
	return mapValScVal(mapScVal(
		symEntry("collateral", mapValScVal(mapScVal(entries(h.collateral)...))),
		symEntry("liabilities", mapValScVal(mapScVal(entries(h.liabilities)...))),
		symEntry("supply", mapValScVal(mapScVal(entries(h.supply)...))),
	))
}

// basisLedger is one ledger of a cost-basis scenario: the pool events in chain
// order, then the user's Positions entry at the end of the ledger. A nil entry
// with removed unset means the entry did not change in this ledger.
type basisLedger struct {
	events  []xdr.ContractEvent
	entry   *holdings
	removed bool
}

// basis is a stored (net_supplied, net_borrowed) pair.
type basis struct {
	supplied, borrowed int64
}

// m is one million, to keep the scenario amounts readable: every amount is in
// millions of the asset's smallest unit.
const m = 1_000_000

// TestCostBasisFold covers how the cost basis of a position follows deposits,
// withdrawals, borrows, repayments and auction fills. Underlying that comes in
// is added; when tokens leave, the same share of the cost basis leaves.
//
// Every scenario runs with one write per ledger, with all ledgers in one write
// and, when it has more than two ledgers, with two ledgers per write. All must
// leave the same stored cost basis, up to one unit of rounding for each write
// after the first.
// The reserve's rates are 1 in the simulated SQL, so a protocol token received
// in a fill is worth one unit of underlying.
func TestCostBasisFold(t *testing.T) {
	ctx := context.Background()
	poolAddr := randomContractAddr(t)
	asset := randomContractAddr(t)
	otherAsset := randomContractAddr(t)
	user := randomAccountAddr(t)
	other := randomAccountAddr(t)
	poolPC := protocolContractFor(t, poolAddr, "aa")
	// asset is reserve 0, otherAsset reserve 1.
	reserveIndexes := []blenddata.ReserveAssetIndex{
		{Pool: poolAddr, Asset: asset, ReserveIndex: 0},
		{Pool: poolAddr, Asset: otherAsset, ReserveIndex: 1},
	}

	// pairEvent is a supply-like or borrow-like event by user: amount of
	// underlying moved and the protocol tokens minted or burnt with it.
	pairEvent := func(sym string, amount, tokens int64) xdr.ContractEvent {
		return contractEvent(t, poolAddr,
			[]xdr.ScVal{symScVal(sym), contractAddrScVal(t, asset), accountAddrScVal(t, user)},
			vecScVal(i128ScVal(amount), i128ScVal(tokens)),
		)
	}
	supply := func(amount, tokens int64) xdr.ContractEvent { return pairEvent("supply", amount, tokens) }
	withdraw := func(amount, tokens int64) xdr.ContractEvent { return pairEvent("withdraw", amount, tokens) }
	supplyCollateral := func(amount, tokens int64) xdr.ContractEvent {
		return pairEvent("supply_collateral", amount, tokens)
	}
	withdrawCollateral := func(amount, tokens int64) xdr.ContractEvent {
		return pairEvent("withdraw_collateral", amount, tokens)
	}
	borrow := func(amount, tokens int64) xdr.ContractEvent { return pairEvent("borrow", amount, tokens) }
	repay := func(amount, tokens int64) xdr.ContractEvent { return pairEvent("repay", amount, tokens) }
	badDebt := func(dTokens int64) xdr.ContractEvent {
		return contractEvent(t, poolAddr,
			[]xdr.ScVal{symScVal("bad_debt"), accountAddrScVal(t, user), contractAddrScVal(t, asset)},
			i128ScVal(dTokens),
		)
	}
	// fill is a fully filled user liquidation of asset: the filler takes lot
	// bTokens from the liquidated account and takes over bid dTokens.
	fill := func(liquidated, filler string, lot, bid int64) xdr.ContractEvent {
		return contractEvent(t, poolAddr,
			[]xdr.ScVal{symScVal("fill_auction"), u32ScVal(0), accountAddrScVal(t, liquidated)},
			vecScVal(accountAddrScVal(t, filler), i128ScVal(100), mapValScVal(mapScVal(
				symEntry("bid", mapValScVal(mapScVal(addrMapEntry(t, asset, i128ScVal(bid))))),
				symEntry("block", u32ScVal(1)),
				symEntry("lot", mapValScVal(mapScVal(addrMapEntry(t, asset, i128ScVal(lot))))),
			))),
		)
	}
	// badDebtAuctionFill is a partly filled bad-debt auction against user, which
	// plays the backstop: the filler takes over bid dTokens of asset.
	badDebtAuctionFill := func(bid int64) xdr.ContractEvent {
		return contractEvent(t, poolAddr,
			[]xdr.ScVal{symScVal("fill_auction"), u32ScVal(1), accountAddrScVal(t, user)},
			vecScVal(accountAddrScVal(t, other), i128ScVal(50), mapValScVal(mapScVal(
				symEntry("bid", mapValScVal(mapScVal(addrMapEntry(t, asset, i128ScVal(bid))))),
				symEntry("block", u32ScVal(1)),
				symEntry("lot", mapValScVal(mapScVal(addrMapEntry(t, otherAsset, i128ScVal(1))))),
			))),
		)
	}
	// defaultedDebt names no account: it writes off what the backstop still owes.
	defaultedDebt := func(dTokens int64) xdr.ContractEvent {
		return contractEvent(t, poolAddr,
			[]xdr.ScVal{symScVal("defaulted_debt"), contractAddrScVal(t, asset)},
			i128ScVal(dTokens),
		)
	}
	liquidated := func(lot, bid int64) xdr.ContractEvent { return fill(user, other, lot, bid) }
	liquidator := func(lot, bid int64) xdr.ContractEvent { return fill(other, user, lot, bid) }
	// held is the user's reserve-0 balance at the end of a ledger, in tokens.
	held := func(supply, collateral, liabilities int64) *holdings {
		h := &holdings{supply: map[uint32]int64{}, collateral: map[uint32]int64{}, liabilities: map[uint32]int64{}}
		if supply != 0 {
			h.supply[0] = supply
		}
		if collateral != 0 {
			h.collateral[0] = collateral
		}
		if liabilities != 0 {
			h.liabilities[0] = liabilities
		}
		return h
	}
	evs := func(e ...xdr.ContractEvent) []xdr.ContractEvent { return e }

	testCases := []struct {
		name    string
		stored  basis // cost basis in the table before the first ledger
		ledgers []basisLedger
		want    basis
	}{
		{
			// Deposit 100, it grows to 110, withdraw 60: 50/110 of the 100 stays.
			name: "partial withdrawal removes its share of the cost basis",
			ledgers: []basisLedger{
				{events: evs(supply(1100*m, 1100*m)), entry: held(1100*m, 0, 0)},
				{events: evs(withdraw(660*m, 600*m)), entry: held(500*m, 0, 0)},
			},
			want: basis{supplied: 500 * m},
		},
		{
			name:   "two partial withdrawals compound",
			stored: basis{supplied: 800 * m},
			ledgers: []basisLedger{
				{events: evs(withdraw(450*m, 400*m)), entry: held(400*m, 0, 0)},
				{events: evs(withdraw(120*m, 100*m)), entry: held(300*m, 0, 0)},
			},
			want: basis{supplied: 300 * m},
		},
		{
			name:   "a deposit after a partial withdrawal adds to what stayed",
			stored: basis{supplied: 800 * m},
			ledgers: []basisLedger{
				{events: evs(withdraw(450*m, 400*m)), entry: held(400*m, 0, 0)},
				{events: evs(supply(250*m, 200*m)), entry: held(600*m, 0, 0)},
				{events: evs(withdraw(260*m, 200*m)), entry: held(400*m, 0, 0)},
			},
			// (800/2 + 250) × 400/600
			want: basis{supplied: 433_333_333},
		},
		{
			// The supply example of issue 850: deposit 100, withdraw 105, deposit 50.
			name: "withdraw everything, then deposit in a later ledger",
			ledgers: []basisLedger{
				{events: evs(supply(100*m, 100*m)), entry: held(100*m, 0, 0)},
				{events: evs(withdraw(105*m, 100*m)), entry: held(0, 0, 0)},
				{events: evs(supply(50*m, 47*m)), entry: held(47*m, 0, 0)},
			},
			want: basis{supplied: 50 * m},
		},
		{
			name:   "withdraw everything and deposit again in the same ledger",
			stored: basis{supplied: 100 * m},
			ledgers: []basisLedger{
				{events: evs(withdraw(105*m, 100*m), supply(50*m, 47*m)), entry: held(47*m, 0, 0)},
			},
			want: basis{supplied: 50 * m},
		},
		{
			name:   "a withdrawal that leaves dust leaves the dust's share",
			stored: basis{supplied: 1000 * m},
			ledgers: []basisLedger{
				{events: evs(withdraw(1049*m, 1000*m-1000)), entry: held(1000, 0, 0)},
				{events: evs(supply(500*m, 470*m)), entry: held(470*m+1000, 0, 0)},
			},
			want: basis{supplied: 500*m + 1000},
		},
		{
			// Same events as the case above, in one ledger: the balance after
			// each one comes from walking back from the end of the ledger.
			name:   "a deposit between two withdrawals in one ledger",
			stored: basis{supplied: 800 * m},
			ledgers: []basisLedger{
				{events: evs(withdraw(450*m, 400*m), supply(250*m, 200*m), withdraw(260*m, 200*m)), entry: held(400*m, 0, 0)},
			},
			want: basis{supplied: 433_333_333},
		},
		{
			name:   "a withdrawal and a repayment in one ledger each use their own side's balance",
			stored: basis{supplied: 600 * m, borrowed: 300 * m},
			ledgers: []basisLedger{
				{events: evs(withdrawCollateral(220*m, 200*m), repay(105*m, 100*m)), entry: held(0, 400*m, 200*m)},
			},
			want: basis{supplied: 400 * m, borrowed: 200 * m},
		},
		{
			// A withdrawal can burn bTokens worth less than one unit of underlying.
			name:   "a withdrawal that pays out nothing still removes the tokens it burnt",
			stored: basis{supplied: 100 * m},
			ledgers: []basisLedger{
				{events: evs(withdraw(0, 100*m)), entry: held(0, 0, 0)},
			},
			want: basis{supplied: 0},
		},
		{
			name:   "supply and collateral are one side",
			stored: basis{supplied: 900 * m},
			ledgers: []basisLedger{
				{events: evs(withdraw(330*m, 300*m)), entry: held(0, 600*m, 0)},
				{events: evs(withdrawCollateral(220*m, 200*m)), entry: held(0, 400*m, 0)},
			},
			want: basis{supplied: 400 * m},
		},
		{
			// A move is a full withdrawal and a new deposit of its current value.
			name:   "moving supply to collateral restarts the cost basis at the current value",
			stored: basis{supplied: 100 * m},
			ledgers: []basisLedger{
				{events: evs(withdraw(104*m, 100*m), supplyCollateral(104*m, 100*m)), entry: held(0, 100*m, 0)},
			},
			want: basis{supplied: 104 * m},
		},
		{
			name: "partial repayment removes its share of the debt cost basis",
			ledgers: []basisLedger{
				{events: evs(supplyCollateral(5000*m, 5000*m), borrow(1000*m, 1000*m)), entry: held(0, 5000*m, 1000*m)},
				{events: evs(repay(630*m, 600*m)), entry: held(0, 5000*m, 400*m)},
			},
			want: basis{supplied: 5000 * m, borrowed: 400 * m},
		},
		{
			// The debt example of issue 850: borrow 100, repay 103, borrow 50.
			name: "repay everything, then borrow in a later ledger",
			ledgers: []basisLedger{
				{events: evs(supplyCollateral(500*m, 500*m), borrow(100*m, 100*m)), entry: held(0, 500*m, 100*m)},
				{events: evs(repay(103*m, 100*m)), entry: held(0, 500*m, 0)},
				{events: evs(borrow(50*m, 48*m)), entry: held(0, 500*m, 48*m)},
			},
			want: basis{supplied: 500 * m, borrowed: 50 * m},
		},
		{
			name:   "repaying everything leaves the supply side alone",
			stored: basis{supplied: 500 * m, borrowed: 100 * m},
			ledgers: []basisLedger{
				{events: evs(repay(103*m, 100*m)), entry: held(0, 500*m, 0)},
			},
			want: basis{supplied: 500 * m, borrowed: 0},
		},
		{
			name:   "a liquidation removes the share it took from both sides",
			stored: basis{supplied: 500 * m, borrowed: 300 * m},
			ledgers: []basisLedger{
				{events: evs(liquidated(200*m, 100*m)), entry: held(0, 300*m, 200*m)},
			},
			want: basis{supplied: 300 * m, borrowed: 200 * m},
		},
		{
			name:   "a full liquidation clears both sides, and a new deposit starts from zero",
			stored: basis{supplied: 500 * m, borrowed: 300 * m},
			ledgers: []basisLedger{
				{events: evs(liquidated(480*m, 290*m)), entry: held(0, 0, 0)},
				{events: evs(supplyCollateral(80*m, 75*m), borrow(10*m, 9*m)), entry: held(0, 75*m, 9*m)},
			},
			want: basis{supplied: 80 * m, borrowed: 10 * m},
		},
		{
			name:   "a liquidator's cost basis grows by what it received",
			stored: basis{supplied: 100 * m, borrowed: 40 * m},
			ledgers: []basisLedger{
				{events: evs(liquidator(200*m, 60*m)), entry: held(0, 300*m, 100*m)},
			},
			want: basis{supplied: 300 * m, borrowed: 100 * m},
		},
		{
			name:   "a liquidator that withdraws the collateral in the same ledger ends at zero",
			stored: basis{supplied: 0, borrowed: 0},
			ledgers: []basisLedger{
				{events: evs(liquidator(200*m, 60*m), withdrawCollateral(210*m, 200*m), repay(62*m, 60*m)), entry: held(0, 0, 0)},
			},
			want: basis{supplied: 0, borrowed: 0},
		},
		{
			name:   "bad_debt clears the debt side, and a borrow in the same ledger starts from zero",
			stored: basis{supplied: 0, borrowed: 400 * m},
			ledgers: []basisLedger{
				{events: evs(badDebt(390*m), supplyCollateral(90*m, 90*m), borrow(25*m, 24*m)), entry: held(0, 90*m, 24*m)},
			},
			want: basis{supplied: 90 * m, borrowed: 25 * m},
		},
		{
			// The backstop takes on bad debt with no event that names it, so its
			// cost basis is 0. A fill takes its share of that 0, and the default
			// then leaves a debt of 0 with a cost basis of 0.
			name: "backstop debt defaulted after a partial bad-debt auction fill",
			ledgers: []basisLedger{
				{events: evs(badDebtAuctionFill(40 * m)), entry: held(0, 0, 60*m)},
				{events: evs(defaultedDebt(60 * m)), entry: held(0, 0, 0)},
			},
			want: basis{},
		},
		{
			name:   "entry removed and created again clears both sides",
			stored: basis{supplied: 100 * m, borrowed: 40 * m},
			ledgers: []basisLedger{
				{events: evs(withdraw(105*m, 100*m), repay(41*m, 40*m)), removed: true},
				{events: evs(supply(60*m, 55*m)), entry: held(55*m, 0, 0)},
			},
			want: basis{supplied: 60 * m, borrowed: 0},
		},
		{
			// Without the balance the share that stays is not known, so the
			// amount that left is subtracted.
			name:   "a withdrawal in a ledger with no Positions entry subtracts its amount",
			stored: basis{supplied: 100 * m},
			ledgers: []basisLedger{
				{events: evs(withdraw(30*m, 28*m))},
			},
			want: basis{supplied: 70 * m},
		},
		{
			name: "a later ledger of the window with no Positions entry subtracts its amount",
			ledgers: []basisLedger{
				{events: evs(supply(100*m, 100*m)), entry: held(100*m, 0, 0)},
				{events: evs(withdraw(30*m, 28*m))},
			},
			want: basis{supplied: 70 * m},
		},
		{
			name:   "a ledger without events changes nothing",
			stored: basis{supplied: 100 * m, borrowed: 30 * m},
			ledgers: []basisLedger{
				{events: evs(supply(10*m, 9*m)), entry: held(109*m, 0, 30*m)},
				{},
				{events: evs(supply(5*m, 4*m)), entry: held(113*m, 0, 30*m)},
			},
			want: basis{supplied: 115 * m, borrowed: 30 * m},
		},
	}

	key := netKey{Pool: poolAddr, User: user, Asset: asset}
	userKey := blenddata.PoolUserKey{Pool: poolAddr, User: user}

	// run folds the scenario's ledgers in groups of groupSize ledgers per
	// write and returns the stored cost basis after the last write.
	run := func(t *testing.T, stored basis, ledgers []basisLedger, groupSize int) basis {
		t.Helper()
		p, mocks := newFullTestProcessor(t)
		var rows []blenddata.PositionBasisUpdate
		rowExists := true // the stored cost basis belongs to an existing row
		mocks.reserves.On("GetAssetIndexes", mock.Anything, mock.Anything, mock.Anything).Return(reserveIndexes, nil).Maybe()
		mocks.positions.On("DeleteByPoolUser", mock.Anything, mock.Anything, mock.Anything).Maybe().
			Run(func(args mock.Arguments) {
				for _, k := range args.Get(2).([]blenddata.PoolUserKey) {
					if k == userKey {
						rowExists = false
					}
				}
			}).Return(nil)
		mocks.positions.On("ZeroAbsentReserves", mock.Anything, mock.Anything, mock.Anything).Maybe().Return(nil)
		mocks.positions.On("BatchUpsertSnapshots", mock.Anything, mock.Anything, mock.Anything).Maybe().
			Run(func(args mock.Arguments) {
				for _, r := range args.Get(2).([]blenddata.PositionSnapshot) {
					if r.Pool == poolAddr && r.User == user && r.ReserveIndex == 0 && !rowExists {
						rowExists, stored = true, basis{}
					}
				}
			}).Return(nil)
		mocks.positions.On("BatchApplyCostBasis", mock.Anything, mock.Anything, mock.Anything).Maybe().
			Run(func(args mock.Arguments) { rows = args.Get(2).([]blenddata.PositionBasisUpdate) }).Return(nil)

		persist := func() {
			rows = nil
			require.NoError(t, p.PersistCurrentState(ctx, nil))
			seen := 0
			for _, r := range rows {
				if (netKey{Pool: r.Pool, User: r.User, Asset: r.Asset}) != key {
					continue
				}
				seen++
				if rowExists {
					stored.supplied = applyBasisChange(t, big.NewInt(stored.supplied), r.Supplied).Int64()
					stored.borrowed = applyBasisChange(t, big.NewInt(stored.borrowed), r.Borrowed).Int64()
				}
			}
			require.LessOrEqual(t, seen, 1, "at most one cost-basis update per key and write")
			p.Reset()
		}
		for i, l := range ledgers {
			input := services.ProtocolProcessorInput{
				LedgerSequence:    uint32(100 + i),
				ProtocolContracts: []data.ProtocolContracts{poolPC},
				StagingMode:       services.StagingModeCurrentState,
			}
			if len(l.events) > 0 {
				input.ContractEvents = map[indexer.ContractEventKey][]xdr.ContractEvent{{TxIdx: 0, OpIdx: 0}: l.events}
			}
			switch {
			case l.removed:
				input.ContractDataChanges = map[string][]ingest.Change{poolAddr: {removedChange(positionsKeyScVal(t, user), voidScVal())}}
			case l.entry != nil:
				input.ContractDataChanges = map[string][]ingest.Change{poolAddr: {createdChange(positionsKeyScVal(t, user), l.entry.scVal())}}
			}
			require.NoError(t, p.ProcessLedger(ctx, input))
			if (i+1)%groupSize == 0 {
				persist()
			}
		}
		if len(ledgers)%groupSize != 0 {
			persist()
		}
		return stored
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// A single write is exact; each further write can round by one unit.
			tolerance := float64(len(tc.ledgers) - 1)
			check := func(got basis, grouping string) {
				t.Helper()
				assert.InDelta(t, tc.want.supplied, got.supplied, tolerance, "net_supplied, %s", grouping)
				assert.InDelta(t, tc.want.borrowed, got.borrowed, tolerance, "net_borrowed, %s", grouping)
			}
			check(run(t, tc.stored, tc.ledgers, 1), "one write per ledger")
			check(run(t, tc.stored, tc.ledgers, len(tc.ledgers)), "all ledgers in one write")
			if len(tc.ledgers) > 2 {
				check(run(t, tc.stored, tc.ledgers, 2), "two ledgers per write")
			}
		})
	}
}

// TestCostBasisFold_FindsTheBalance covers how a removal finds the balance it
// is measured against: the reserve the op's asset maps to, at the end of the
// ledger, and the fallback when the asset has no reserve.
func TestCostBasisFold_FindsTheBalance(t *testing.T) {
	ctx := context.Background()
	poolAddr := randomContractAddr(t)
	asset := randomContractAddr(t)
	otherAsset := randomContractAddr(t)
	user := randomAccountAddr(t)
	poolPC := protocolContractFor(t, poolAddr, "aa")
	bothReserves := []blenddata.ReserveAssetIndex{
		{Pool: poolAddr, Asset: asset, ReserveIndex: 0},
		{Pool: poolAddr, Asset: otherAsset, ReserveIndex: 1},
	}

	withdrawOf := func(reserveAsset string, amount, tokens int64) xdr.ContractEvent {
		return contractEvent(t, poolAddr,
			[]xdr.ScVal{symScVal("withdraw"), contractAddrScVal(t, reserveAsset), accountAddrScVal(t, user)},
			vecScVal(i128ScVal(amount), i128ScVal(tokens)),
		)
	}
	// supplyOf is the user's Positions entry holding the given supply bTokens
	// per reserve index.
	supplyOf := func(byIndex map[uint32]int64) ingest.Change {
		return createdChange(positionsKeyScVal(t, user), holdings{supply: byIndex}.scVal())
	}

	testCases := []struct {
		name     string
		reserves []blenddata.ReserveAssetIndex
		asset    string // the asset whose cost basis is checked
		stored   int64
		event    xdr.ContractEvent
		entries  []ingest.Change // the Positions entry's changes in the ledger, in order
		want     int64
	}{
		{
			// Reserve 1 goes from 400 to 300 tokens. Reserve 0's 1000 is not its balance.
			name:     "uses the balance of the reserve the asset maps to",
			reserves: bothReserves,
			asset:    otherAsset,
			stored:   400 * m,
			event:    withdrawOf(otherAsset, 110*m, 100*m),
			entries:  []ingest.Change{supplyOf(map[uint32]int64{0: 1000 * m, 1: 300 * m})},
			want:     300 * m,
		},
		{
			// 500 of 1000 tokens are left at the end of the ledger.
			name:     "uses the last change of the entry in the ledger",
			reserves: bothReserves,
			asset:    asset,
			stored:   1000 * m,
			event:    withdrawOf(asset, 520*m, 500*m),
			entries: []ingest.Change{
				supplyOf(map[uint32]int64{0: 900 * m}),
				supplyOf(map[uint32]int64{0: 500 * m}),
			},
			want: 500 * m,
		},
		{
			name:    "an asset with no reserve row subtracts the amount that left",
			asset:   asset,
			stored:  100 * m,
			event:   withdrawOf(asset, 30*m, 28*m),
			entries: []ingest.Change{supplyOf(map[uint32]int64{0: 72 * m})},
			want:    70 * m,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			p, mocks := newFullTestProcessor(t)
			var rows []blenddata.PositionBasisUpdate
			mocks.reserves.On("GetAssetIndexes", mock.Anything, mock.Anything, mock.Anything).Return(tc.reserves, nil).Once()
			mocks.positions.On("ZeroAbsentReserves", mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
			mocks.positions.On("BatchUpsertSnapshots", mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
			mocks.positions.On("BatchApplyCostBasis", mock.Anything, mock.Anything, mock.Anything).
				Run(func(args mock.Arguments) { rows = args.Get(2).([]blenddata.PositionBasisUpdate) }).Return(nil).Once()

			require.NoError(t, p.ProcessLedger(ctx, services.ProtocolProcessorInput{
				LedgerSequence:      100,
				ProtocolContracts:   []data.ProtocolContracts{poolPC},
				StagingMode:         services.StagingModeCurrentState,
				ContractEvents:      map[indexer.ContractEventKey][]xdr.ContractEvent{{TxIdx: 0, OpIdx: 0}: {tc.event}},
				ContractDataChanges: map[string][]ingest.Change{poolAddr: tc.entries},
			}))
			require.NoError(t, p.PersistCurrentState(ctx, nil))

			require.Len(t, rows, 1)
			assert.Equal(t, netKey{Pool: poolAddr, User: user, Asset: tc.asset}, netKey{Pool: rows[0].Pool, User: rows[0].User, Asset: rows[0].Asset})
			assert.Equal(t, big.NewInt(tc.want), applyBasisChange(t, big.NewInt(tc.stored), rows[0].Supplied))
		})
	}
}

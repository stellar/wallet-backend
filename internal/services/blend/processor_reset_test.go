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

// resetLedger is one ledger of a reset scenario: the pool events in chain
// order, then the user's Positions entry at the end of the ledger. A nil
// entry with removed unset means the entry did not change in this ledger.
type resetLedger struct {
	events  []xdr.ContractEvent
	entry   *holdings
	removed bool
}

// basis is a stored (net_supplied, net_borrowed) pair.
type basis struct {
	supplied, borrowed int64
}

// applyCostBasisRows simulates BatchApplyNetDeltas followed by
// ApplyAuctionAdjustments for one (pool, user, asset) row, with the reserve's
// b_rate and d_rate at 1 so a lot/bid token delta equals its underlying amount.
func applyCostBasisRows(t *testing.T, stored basis, key netKey, netRows []blenddata.PositionNetDelta, auctionRows []blenddata.PositionAuctionAdjustment) basis {
	t.Helper()
	parse := func(v string) int64 {
		n, ok := new(big.Int).SetString(v, 10)
		require.True(t, ok, "unparseable amount %q", v)
		return n.Int64()
	}
	seen := 0
	for _, r := range netRows {
		if (netKey{Pool: r.Pool, User: r.User, Asset: r.Asset}) != key {
			continue
		}
		seen++
		if r.ZeroSupplied {
			stored.supplied = 0
		}
		if r.ZeroBorrowed {
			stored.borrowed = 0
		}
		stored.supplied += parse(r.NetSuppliedDelta)
		stored.borrowed += parse(r.NetBorrowedDelta)
	}
	require.LessOrEqual(t, seen, 1, "at most one net-delta row per key and write")
	for _, r := range auctionRows {
		if (netKey{Pool: r.Pool, User: r.User, Asset: r.Asset}) != key {
			continue
		}
		stored.supplied += parse(r.LotBTokensDelta)
		stored.borrowed += parse(r.BidDTokensDelta)
	}
	return stored
}

// TestCostBasisResetOnFullExit covers the full-exit reset of the cost basis:
// a side of a reserve that holds no tokens at the end of a ledger closes the
// position on that side, so its cost basis restarts from zero. Every scenario
// runs twice, with all ledgers folded into one write and with one write per
// ledger, and both must leave the same stored basis.
func TestCostBasisResetOnFullExit(t *testing.T) {
	ctx := context.Background()
	poolAddr := randomContractAddr(t)
	asset := randomContractAddr(t)
	otherAsset := randomContractAddr(t)
	user := randomAccountAddr(t)
	filler := randomAccountAddr(t)
	poolPC := protocolContractFor(t, poolAddr, "aa")
	// asset is reserve 0, otherAsset reserve 1.
	reserveIndexes := []blenddata.ReserveAssetIndex{
		{Pool: poolAddr, Asset: asset, ReserveIndex: 0},
		{Pool: poolAddr, Asset: otherAsset, ReserveIndex: 1},
	}

	pairEvent := func(sym, reserveAsset string, amount int64) xdr.ContractEvent {
		return contractEvent(t, poolAddr,
			[]xdr.ScVal{symScVal(sym), contractAddrScVal(t, reserveAsset), accountAddrScVal(t, user)},
			vecScVal(i128ScVal(amount), i128ScVal(amount)),
		)
	}
	supply := func(amount int64) xdr.ContractEvent { return pairEvent("supply", asset, amount) }
	withdraw := func(amount int64) xdr.ContractEvent { return pairEvent("withdraw", asset, amount) }
	supplyCollateral := func(amount int64) xdr.ContractEvent { return pairEvent("supply_collateral", asset, amount) }
	withdrawCollateral := func(amount int64) xdr.ContractEvent { return pairEvent("withdraw_collateral", asset, amount) }
	borrow := func(amount int64) xdr.ContractEvent { return pairEvent("borrow", asset, amount) }
	repay := func(amount int64) xdr.ContractEvent { return pairEvent("repay", asset, amount) }
	badDebt := func(dTokens int64) xdr.ContractEvent {
		return contractEvent(t, poolAddr,
			[]xdr.ScVal{symScVal("bad_debt"), accountAddrScVal(t, user), contractAddrScVal(t, asset)},
			i128ScVal(dTokens),
		)
	}
	// liquidation is a fully filled user liquidation: the filler takes lot
	// bTokens of asset from the user and takes over bid dTokens of asset.
	liquidation := func(lot, bid int64) xdr.ContractEvent {
		return contractEvent(t, poolAddr,
			[]xdr.ScVal{symScVal("fill_auction"), u32ScVal(0), accountAddrScVal(t, user)},
			vecScVal(accountAddrScVal(t, filler), i128ScVal(100), mapValScVal(mapScVal(
				symEntry("bid", mapValScVal(mapScVal(addrMapEntry(t, asset, i128ScVal(bid))))),
				symEntry("block", u32ScVal(1)),
				symEntry("lot", mapValScVal(mapScVal(addrMapEntry(t, asset, i128ScVal(lot))))),
			))),
		)
	}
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
		ledgers []resetLedger
		want    basis
	}{
		{
			// The issue's supply example: deposit 100, withdraw 105, deposit 50.
			name: "withdraw everything, then deposit in a later ledger",
			ledgers: []resetLedger{
				{events: evs(supply(100)), entry: held(100, 0, 0)},
				{events: evs(withdraw(105)), entry: held(0, 0, 0)},
				{events: evs(supply(50)), entry: held(50, 0, 0)},
			},
			want: basis{supplied: 50},
		},
		{
			// The issue's debt example: borrow 100, repay 103, borrow 50.
			name: "repay everything, then borrow in a later ledger",
			ledgers: []resetLedger{
				{events: evs(supplyCollateral(500), borrow(100)), entry: held(0, 500, 100)},
				{events: evs(repay(103)), entry: held(0, 500, 0)},
				{events: evs(borrow(50)), entry: held(0, 500, 50)},
			},
			want: basis{supplied: 500, borrowed: 50},
		},
		{
			name:   "withdraw everything resets a basis stored by an earlier write",
			stored: basis{supplied: 100, borrowed: 40},
			ledgers: []resetLedger{
				{events: evs(withdraw(105)), entry: held(0, 0, 40)},
			},
			want: basis{supplied: 0, borrowed: 40},
		},
		{
			name:   "repay everything resets only the debt side",
			stored: basis{supplied: 500, borrowed: 100},
			ledgers: []resetLedger{
				{events: evs(repay(103)), entry: held(0, 500, 0)},
			},
			want: basis{supplied: 500, borrowed: 0},
		},
		{
			name:   "partial withdrawal and repayment keep adding",
			stored: basis{supplied: 100, borrowed: 60},
			ledgers: []resetLedger{
				{events: evs(withdraw(30), repay(20)), entry: held(70, 0, 40)},
			},
			want: basis{supplied: 70, borrowed: 40},
		},
		{
			name:   "moving supply to collateral is not an exit",
			stored: basis{supplied: 100},
			ledgers: []resetLedger{
				{events: evs(withdraw(104), supplyCollateral(104)), entry: held(0, 104, 0)},
			},
			want: basis{supplied: 100},
		},
		{
			name:   "supply side exits only when supply and collateral are both empty",
			stored: basis{supplied: 300},
			ledgers: []resetLedger{
				{events: evs(withdraw(110)), entry: held(0, 200, 0)},
				{events: evs(withdrawCollateral(215)), entry: held(0, 0, 0)},
				{events: evs(supply(20)), entry: held(20, 0, 0)},
			},
			want: basis{supplied: 20},
		},
		{
			name:   "withdraw everything and deposit again in the same ledger keeps the basis",
			stored: basis{supplied: 100},
			ledgers: []resetLedger{
				{events: evs(withdraw(105), supply(50)), entry: held(50, 0, 0)},
			},
			want: basis{supplied: 45},
		},
		{
			name:   "two exits in a row leave only the deposits after the last one",
			stored: basis{supplied: 100},
			ledgers: []resetLedger{
				{events: evs(withdraw(105)), entry: held(0, 0, 0)},
				{events: evs(supply(50)), entry: held(50, 0, 0)},
				{events: evs(withdraw(51)), entry: held(0, 0, 0)},
				{events: evs(supply(7), supply(3)), entry: held(10, 0, 0)},
			},
			want: basis{supplied: 10},
		},
		{
			name:   "liquidation that seizes all collateral and clears the debt resets both sides",
			stored: basis{supplied: 500, borrowed: 300},
			ledgers: []resetLedger{
				{events: evs(liquidation(480, 310)), entry: held(0, 0, 0)},
			},
			want: basis{supplied: 0, borrowed: 0},
		},
		{
			name:   "partial liquidation adjusts the basis without a reset",
			stored: basis{supplied: 500, borrowed: 300},
			ledgers: []resetLedger{
				{events: evs(liquidation(200, 100)), entry: held(0, 300, 200)},
			},
			want: basis{supplied: 300, borrowed: 200},
		},
		{
			name:   "deposit after a full liquidation starts from zero",
			stored: basis{supplied: 500, borrowed: 300},
			ledgers: []resetLedger{
				{events: evs(liquidation(480, 310)), entry: held(0, 0, 0)},
				{events: evs(supplyCollateral(80), borrow(10)), entry: held(0, 80, 10)},
			},
			want: basis{supplied: 80, borrowed: 10},
		},
		{
			name:   "bad_debt resets the debt side, and a borrow in the same ledger starts from zero",
			stored: basis{supplied: 0, borrowed: 400},
			ledgers: []resetLedger{
				{events: evs(badDebt(390), supplyCollateral(90), borrow(25)), entry: held(0, 90, 25)},
			},
			want: basis{supplied: 90, borrowed: 25},
		},
		{
			name:   "bad_debt followed by a borrow in a later ledger",
			stored: basis{supplied: 0, borrowed: 400},
			ledgers: []resetLedger{
				{events: evs(badDebt(390)), entry: held(0, 0, 0)},
				{events: evs(supplyCollateral(90), borrow(25)), entry: held(0, 90, 25)},
			},
			want: basis{supplied: 90, borrowed: 25},
		},
		{
			name:   "entry removed and created again closes both sides",
			stored: basis{supplied: 100, borrowed: 40},
			ledgers: []resetLedger{
				{events: evs(withdraw(105), repay(41)), removed: true},
				{events: evs(supply(60)), entry: held(60, 0, 0)},
			},
			want: basis{supplied: 60, borrowed: 0},
		},
		{
			name:   "a ledger without a Positions change does not reset",
			stored: basis{supplied: 100},
			ledgers: []resetLedger{
				{events: evs(supply(10)), entry: held(110, 0, 0)},
				{},
				{events: evs(supply(5)), entry: held(115, 0, 0)},
			},
			want: basis{supplied: 115},
		},
	}

	key := netKey{Pool: poolAddr, User: user, Asset: asset}
	userKey := blenddata.PoolUserKey{Pool: poolAddr, User: user}

	// run folds the scenario's ledgers in groups of groupSize ledgers per
	// write and returns the stored basis after the last write.
	run := func(t *testing.T, stored basis, ledgers []resetLedger, groupSize int) basis {
		t.Helper()
		p, m := newFullTestProcessor(t)
		var netRows []blenddata.PositionNetDelta
		var auctionRows []blenddata.PositionAuctionAdjustment
		rowExists := true // the stored basis belongs to an existing row
		m.reserves.On("GetAssetIndexes", mock.Anything, mock.Anything, mock.Anything).Return(reserveIndexes, nil).Maybe()
		m.positions.On("DeleteByPoolUser", mock.Anything, mock.Anything, mock.Anything).Maybe().
			Run(func(args mock.Arguments) {
				for _, k := range args.Get(2).([]blenddata.PoolUserKey) {
					if k == userKey {
						rowExists = false
					}
				}
			}).Return(nil)
		m.positions.On("ZeroAbsentReserves", mock.Anything, mock.Anything, mock.Anything).Maybe().Return(nil)
		m.positions.On("BatchUpsertSnapshots", mock.Anything, mock.Anything, mock.Anything).Maybe().
			Run(func(args mock.Arguments) {
				for _, r := range args.Get(2).([]blenddata.PositionSnapshot) {
					if r.Pool == poolAddr && r.User == user && r.ReserveIndex == 0 && !rowExists {
						rowExists, stored = true, basis{}
					}
				}
			}).Return(nil)
		m.positions.On("BatchApplyNetDeltas", mock.Anything, mock.Anything, mock.Anything).Maybe().
			Run(func(args mock.Arguments) { netRows = args.Get(2).([]blenddata.PositionNetDelta) }).Return(nil)
		m.positions.On("ApplyAuctionAdjustments", mock.Anything, mock.Anything, mock.Anything).Maybe().
			Run(func(args mock.Arguments) { auctionRows = args.Get(2).([]blenddata.PositionAuctionAdjustment) }).Return(nil)

		persist := func() {
			netRows, auctionRows = nil, nil
			require.NoError(t, p.PersistCurrentState(ctx, nil))
			if rowExists {
				stored = applyCostBasisRows(t, stored, key, netRows, auctionRows)
			}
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
			perLedger := run(t, tc.stored, tc.ledgers, 1)
			oneWrite := run(t, tc.stored, tc.ledgers, len(tc.ledgers))
			assert.Equal(t, tc.want, perLedger, "one write per ledger")
			assert.Equal(t, tc.want, oneWrite, "all ledgers in one write")
			if len(tc.ledgers) > 2 {
				assert.Equal(t, tc.want, run(t, tc.stored, tc.ledgers, 2), "two ledgers per write")
			}
		})
	}
}

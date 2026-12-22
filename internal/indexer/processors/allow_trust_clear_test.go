package processors

import (
	"context"
	"testing"

	"github.com/stellar/go-stellar-sdk/xdr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stellar/wallet-backend/internal/indexer/types"
)

// stellar-core's AllowTrust replaces the trustline's authorization bits
// (AllowTrustOpFrame clears TRUSTLINE_AUTH_FLAGS before setting the new level),
// so moving a trustline between AUTHORIZED and AUTHORIZED_TO_MAINTAIN_LIABILITIES
// turns the previous flag off. SET and CLEAR are derived from the trustline's
// state before and after the operation, so a request that changes nothing, or
// meta without the trustline, records no flags.
func TestAllowTrustRecordsAuthFlagChanges(t *testing.T) {
	issuer := xdr.MustAddress("GDRW375MAYR46ODGF2WGANQC2RRZL7O246DYHHCGWTV2RE7IHE2QUQLD")
	src := issuer.ToMuxedAccount()
	code := xdr.AssetCode4{'U', 'S', 'D', 0}
	asset := xdr.Asset{
		Type:      xdr.AssetTypeAssetTypeCreditAlphanum4,
		AlphaNum4: &xdr.AlphaNum4{AssetCode: code, Issuer: issuer},
	}

	const (
		auth     = uint32(xdr.TrustLineFlagsAuthorizedFlag)
		maintain = uint32(xdr.TrustLineFlagsAuthorizedToMaintainLiabilitiesFlag)
		clawback = uint32(xdr.TrustLineFlagsTrustlineClawbackEnabledFlag)
	)

	// trustlineChangesFor builds the State/Updated pair stellar-core emits for
	// account's trustline to trustlineAsset when its flags go from `before` to `after`.
	trustlineChangesFor := func(account xdr.AccountId, trustlineAsset xdr.Asset, before, after uint32) xdr.LedgerEntryChanges {
		pre := trustlineLedgerEntry(account, trustlineAsset, 0)
		pre.Data.TrustLine.Flags = xdr.Uint32(before)
		post := trustlineLedgerEntry(account, trustlineAsset, 0)
		post.Data.TrustLine.Flags = xdr.Uint32(after)
		return xdr.LedgerEntryChanges{
			{Type: xdr.LedgerEntryChangeTypeLedgerEntryState, State: pre},
			{Type: xdr.LedgerEntryChangeTypeLedgerEntryUpdated, Updated: post},
		}
	}
	trustlineChanges := func(trustlineAsset xdr.Asset, before, after uint32) xdr.LedgerEntryChanges {
		return trustlineChangesFor(trustor, trustlineAsset, before, after)
	}

	type authRow struct {
		reason types.StateChangeReason
		flags  int16
	}

	// authRows returns every BALANCE_AUTHORIZATION row the operation produces,
	// so duplicate or extra rows fail the comparison.
	authRows := func(t *testing.T, level uint32, ledgerChanges xdr.LedgerEntryChanges) []authRow {
		t.Helper()
		op := xdr.Operation{SourceAccount: &src, Body: xdr.OperationBody{
			Type: xdr.OperationTypeAllowTrust,
			AllowTrustOp: &xdr.AllowTrustOp{
				Trustor:   trustor,
				Asset:     xdr.AssetCode{Type: xdr.AssetTypeAssetTypeCreditAlphanum4, AssetCode4: &code},
				Authorize: xdr.Uint32(level),
			},
		}}
		tx := createTx(op, ledgerChanges, nil, false)
		o, ok := tx.GetOperation(0)
		require.True(t, ok)
		changes, err := NewEffectsProcessor(networkPassphrase, nil).ProcessOperation(context.Background(),
			&TransactionOperationWrapper{Index: 0, Operation: o, Transaction: &tx, LedgerSequence: 12345})
		require.NoError(t, err)
		var rows []authRow
		for _, c := range changes {
			if c.StateChangeCategory != types.StateChangeCategoryBalanceAuthorization {
				continue
			}
			t.Logf("authorize=%d: %s %v", level, c.StateChangeReason, types.DecodeTrustlineFlags(c.Flags.Int16))
			rows = append(rows, authRow{reason: c.StateChangeReason, flags: c.Flags.Int16})
		}
		return rows
	}

	otherAsset := xdr.MustNewCreditAsset("EUR", issuer.Address())
	otherTrustor := xdr.MustAddress("GCQZP3IU7XU6EJ63JZXKCQOYT2RNXN3HB5CNHENNUEUHSMA4VUJJJSEN")
	// noChanges must be non-nil: createTx shares someTx's meta between calls and
	// only overwrites it when changes is non-nil, so nil would reuse the
	// previous case's ledger changes.
	noChanges := xdr.LedgerEntryChanges{}

	testCases := []struct {
		name      string
		level     uint32
		changes   xdr.LedgerEntryChanges
		wantSet   int16
		wantClear int16
	}{
		{
			name:      "authorized to maintain liabilities records set and clear",
			level:     maintain,
			changes:   trustlineChanges(asset, auth, maintain),
			wantSet:   types.FlagBitAuthorizedToMaintainLiabilities,
			wantClear: types.FlagBitAuthorized,
		},
		{
			name:      "maintain liabilities to authorized records set and clear",
			level:     auth,
			changes:   trustlineChanges(asset, maintain, auth),
			wantSet:   types.FlagBitAuthorized,
			wantClear: types.FlagBitAuthorizedToMaintainLiabilities,
		},
		{
			name:      "authorized to maintain liabilities keeps clawback flag",
			level:     maintain,
			changes:   trustlineChanges(asset, auth|clawback, maintain|clawback),
			wantSet:   types.FlagBitAuthorizedToMaintainLiabilities,
			wantClear: types.FlagBitAuthorized,
		},
		{
			name:    "unauthorized to authorized records set only",
			level:   auth,
			changes: trustlineChanges(asset, 0, auth),
			wantSet: types.FlagBitAuthorized,
		},
		{
			name:    "unauthorized to maintain liabilities records set only",
			level:   maintain,
			changes: trustlineChanges(asset, 0, maintain),
			wantSet: types.FlagBitAuthorizedToMaintainLiabilities,
		},
		{
			// Whether or not stellar-core writes the unchanged trustline to the
			// meta, nothing changed, so no flags are recorded.
			name:    "authorized to authorized records nothing",
			level:   auth,
			changes: trustlineChanges(asset, auth, auth),
		},
		{
			name:    "maintain liabilities to maintain liabilities records nothing",
			level:   maintain,
			changes: trustlineChanges(asset, maintain, maintain),
		},
		{
			// Meta without the trustline: on protocol <= 2, AllowTrust on the
			// source account itself succeeds and returns before loading anything,
			// so nothing changed.
			name:    "no trustline change records nothing",
			level:   auth,
			changes: noChanges,
		},
		{
			// Only a different trustline changed, so nothing is recorded. Picking
			// it up would record SET and CLEAR.
			name:    "same trustor other asset records nothing",
			level:   maintain,
			changes: trustlineChanges(otherAsset, auth, maintain),
		},
		{
			name:    "same asset other trustor records nothing",
			level:   maintain,
			changes: trustlineChangesFor(otherTrustor, asset, auth, maintain),
		},
		{
			name:      "authorized to unauthorized records clear only",
			level:     0,
			changes:   trustlineChanges(asset, auth, 0),
			wantClear: types.FlagBitAuthorized,
		},
		{
			name:      "maintain liabilities to unauthorized records clear only",
			level:     0,
			changes:   trustlineChanges(asset, maintain, 0),
			wantClear: types.FlagBitAuthorizedToMaintainLiabilities,
		},
		{
			name:      "authorized to unauthorized keeps clawback flag",
			level:     0,
			changes:   trustlineChanges(asset, auth|clawback, clawback),
			wantClear: types.FlagBitAuthorized,
		},
		{
			name:    "unauthorized to unauthorized records nothing",
			level:   0,
			changes: trustlineChanges(asset, 0, 0),
		},
		{
			name:    "no trustline change on deauthorize records nothing",
			level:   0,
			changes: noChanges,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Expect at most one SET row and one CLEAR row, each only when it has flags.
			var want []authRow
			if tc.wantSet != 0 {
				want = append(want, authRow{reason: types.StateChangeReasonSet, flags: tc.wantSet})
			}
			if tc.wantClear != 0 {
				want = append(want, authRow{reason: types.StateChangeReasonClear, flags: tc.wantClear})
			}
			assert.ElementsMatch(t, want, authRows(t, tc.level, tc.changes))
		})
	}
}

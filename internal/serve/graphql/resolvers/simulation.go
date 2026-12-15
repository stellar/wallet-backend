package resolvers

import (
	"context"
	"fmt"
	"math"

	"github.com/stellar/go-stellar-sdk/toid"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/stellar/wallet-backend/internal/data"

	"github.com/stellar/wallet-backend/internal/indexer/types"
	graphql1 "github.com/stellar/wallet-backend/internal/serve/graphql/generated"
	"github.com/stellar/wallet-backend/internal/utils"
)

// convertToSimulatedStateChanges resolves the concrete simulated GraphQL type for
// each state change produced by the simulation pipeline. Unlike the history types
// (convertStateChangeTypes), simulated types are plain structs built eagerly: the
// data never touches the DB, so there are no lazy column-backed resolvers.
func (r *Resolver) convertToSimulatedStateChanges(stateChanges []types.StateChange) ([]graphql1.BaseSimulatedStateChange, error) {
	converted := make([]graphql1.BaseSimulatedStateChange, len(stateChanges))
	for i, stateChange := range stateChanges {
		c, err := r.convertToSimulatedStateChange(stateChange)
		if err != nil {
			return nil, err
		}
		converted[i] = c
	}
	return converted, nil
}

// convertToSimulatedStateChange dispatches on (category, reason), mirroring
// convertStateChangeTypes. A change matching no arm means the simulation pipeline
// emitted a variant the simulated schema does not expose yet, and surfaces as an
// error rather than a silently dropped row.
func (r *Resolver) convertToSimulatedStateChange(sc types.StateChange) (graphql1.BaseSimulatedStateChange, error) {
	accountAddress := string(sc.AccountID)
	operationIndex := simulatedOperationIndex(sc.OperationID)

	switch sc.StateChangeCategory {
	case types.StateChangeCategoryBalance:
		switch sc.StateChangeReason {
		case types.StateChangeReasonDebit, types.StateChangeReasonCredit, types.StateChangeReasonMint, types.StateChangeReasonBurn:
			tokenID, err := r.resolveRequiredAddress(sc.TokenID, "tokenId")
			if err != nil {
				return nil, err
			}
			amount, err := r.resolveRequiredString(sc.Amount, "amount")
			if err != nil {
				return nil, err
			}
			return graphql1.SimulatedBalanceChange{
				Category:       sc.StateChangeCategory,
				Reason:         sc.StateChangeReason,
				AccountAddress: accountAddress,
				OperationIndex: operationIndex,
				TokenID:        tokenID,
				Amount:         amount,
				ToMuxedID:      r.resolveNullableString(sc.ToMuxedID),
			}, nil
		default: // invalid reason for BALANCE; falls through to the error below
		}
	case types.StateChangeCategoryAccount:
		switch sc.StateChangeReason {
		case types.StateChangeReasonCreate:
			creatorAddress, err := r.resolveRequiredAddress(sc.CreatorAccountID, "creatorAddress")
			if err != nil {
				return nil, err
			}
			return graphql1.SimulatedAccountCreatedChange{
				Category:       sc.StateChangeCategory,
				Reason:         sc.StateChangeReason,
				AccountAddress: accountAddress,
				OperationIndex: operationIndex,
				CreatorAddress: creatorAddress,
			}, nil
		case types.StateChangeReasonMerge:
			destinationAddress, err := r.resolveRequiredAddress(sc.DestinationAccountID, "destinationAddress")
			if err != nil {
				return nil, err
			}
			return graphql1.SimulatedAccountMergedChange{
				Category:           sc.StateChangeCategory,
				Reason:             sc.StateChangeReason,
				AccountAddress:     accountAddress,
				OperationIndex:     operationIndex,
				DestinationAddress: destinationAddress,
			}, nil
		default: // invalid reason for ACCOUNT; falls through to the error below
		}
	case types.StateChangeCategoryAllowance:
		switch sc.StateChangeReason {
		case types.StateChangeReasonUpdate:
			tokenID, err := r.resolveRequiredAddress(sc.TokenID, "tokenId")
			if err != nil {
				return nil, err
			}
			spender, err := r.resolveRequiredAddress(sc.SpenderAccountID, "spender")
			if err != nil {
				return nil, err
			}
			amount, err := r.resolveRequiredString(sc.Amount, "amount")
			if err != nil {
				return nil, err
			}
			expirationLedger, err := keyValueUint32(sc.KeyValue, "live_until_ledger")
			if err != nil {
				return nil, fmt.Errorf("resolving expirationLedger: %w", err)
			}
			return graphql1.SimulatedAllowanceChange{
				Category:         sc.StateChangeCategory,
				Reason:           sc.StateChangeReason,
				AccountAddress:   accountAddress,
				OperationIndex:   operationIndex,
				TokenID:          tokenID,
				Spender:          spender,
				Amount:           amount,
				ExpirationLedger: expirationLedger,
			}, nil
		default: // invalid reason for ALLOWANCE; falls through to the error below
		}
	case types.StateChangeCategoryBalanceAuthorization:
		switch sc.StateChangeReason {
		case types.StateChangeReasonSet, types.StateChangeReasonClear:
			var flags []types.TrustlineFlag
			if sc.Flags.Valid {
				flags = types.DecodeTrustlineFlags(sc.Flags.Int16)
			}
			return graphql1.SimulatedBalanceAuthorizationChange{
				Category:        sc.StateChangeCategory,
				Reason:          sc.StateChangeReason,
				AccountAddress:  accountAddress,
				OperationIndex:  operationIndex,
				TokenID:         r.resolveNullableAddress(sc.TokenID),
				LiquidityPoolID: r.resolveNullableString(sc.LiquidityPoolID),
				Flags:           flags,
			}, nil
		default: // invalid reason for BALANCE_AUTHORIZATION; falls through to the error below
		}
	case types.StateChangeCategorySigner:
		signerAddress, err := r.resolveRequiredSignerKey(sc.SignerAccountID, "signerAddress")
		if err != nil {
			return nil, err
		}
		switch sc.StateChangeReason {
		case types.StateChangeReasonAdd:
			newWeight, err := r.resolveRequiredInt16(sc.SignerWeightNew, "newWeight")
			if err != nil {
				return nil, err
			}
			return graphql1.SimulatedSignerAddedChange{
				Category:       sc.StateChangeCategory,
				Reason:         sc.StateChangeReason,
				AccountAddress: accountAddress,
				OperationIndex: operationIndex,
				SignerAddress:  signerAddress,
				NewWeight:      newWeight,
			}, nil
		case types.StateChangeReasonUpdate:
			oldWeight, err := r.resolveRequiredInt16(sc.SignerWeightOld, "oldWeight")
			if err != nil {
				return nil, err
			}
			newWeight, err := r.resolveRequiredInt16(sc.SignerWeightNew, "newWeight")
			if err != nil {
				return nil, err
			}
			return graphql1.SimulatedSignerUpdatedChange{
				Category:       sc.StateChangeCategory,
				Reason:         sc.StateChangeReason,
				AccountAddress: accountAddress,
				OperationIndex: operationIndex,
				SignerAddress:  signerAddress,
				OldWeight:      oldWeight,
				NewWeight:      newWeight,
			}, nil
		case types.StateChangeReasonRemove:
			oldWeight, err := r.resolveRequiredInt16(sc.SignerWeightOld, "oldWeight")
			if err != nil {
				return nil, err
			}
			return graphql1.SimulatedSignerRemovedChange{
				Category:       sc.StateChangeCategory,
				Reason:         sc.StateChangeReason,
				AccountAddress: accountAddress,
				OperationIndex: operationIndex,
				SignerAddress:  signerAddress,
				OldWeight:      oldWeight,
			}, nil
		default: // invalid reason for SIGNER; falls through to the error below
		}
	case types.StateChangeCategorySignatureThreshold:
		switch sc.StateChangeReason {
		case types.StateChangeReasonUpdate:
			level, err := r.resolveRequiredString(sc.Threshold, "threshold")
			if err != nil {
				return nil, err
			}
			oldThreshold, err := r.resolveRequiredInt16(sc.ThresholdOld, "oldThreshold")
			if err != nil {
				return nil, err
			}
			newThreshold, err := r.resolveRequiredInt16(sc.ThresholdNew, "newThreshold")
			if err != nil {
				return nil, err
			}
			return graphql1.SimulatedThresholdChange{
				Category:       sc.StateChangeCategory,
				Reason:         sc.StateChangeReason,
				AccountAddress: accountAddress,
				OperationIndex: operationIndex,
				Threshold:      types.ThresholdLevel(level),
				OldThreshold:   oldThreshold,
				NewThreshold:   newThreshold,
			}, nil
		default: // invalid reason for SIGNATURE_THRESHOLD; falls through to the error below
		}
	case types.StateChangeCategoryFlags:
		switch sc.StateChangeReason {
		case types.StateChangeReasonSet, types.StateChangeReasonClear:
			// A FLAGS row is only emitted when at least one flag changed, so a
			// missing flags value is a data error, not an empty list.
			if !sc.Flags.Valid {
				return nil, fmt.Errorf("state change is missing required flags")
			}
			return graphql1.SimulatedAccountFlagsChange{
				Category:       sc.StateChangeCategory,
				Reason:         sc.StateChangeReason,
				AccountAddress: accountAddress,
				OperationIndex: operationIndex,
				Flags:          types.DecodeAccountFlags(sc.Flags.Int16),
			}, nil
		default: // invalid reason for FLAGS; falls through to the error below
		}
	case types.StateChangeCategoryHomeDomain:
		oldDomain := flatKeyValueString(sc.KeyValue, "old")
		newDomain := flatKeyValueString(sc.KeyValue, "new")
		switch sc.StateChangeReason {
		case types.StateChangeReasonSet:
			if newDomain == nil {
				return nil, fmt.Errorf("state change is missing required homeDomain")
			}
			return graphql1.SimulatedHomeDomainSetChange{
				Category:       sc.StateChangeCategory,
				Reason:         sc.StateChangeReason,
				AccountAddress: accountAddress,
				OperationIndex: operationIndex,
				HomeDomain:     *newDomain,
			}, nil
		case types.StateChangeReasonUpdate:
			if oldDomain == nil || newDomain == nil {
				return nil, fmt.Errorf("state change is missing required oldHomeDomain/newHomeDomain")
			}
			return graphql1.SimulatedHomeDomainUpdatedChange{
				Category:       sc.StateChangeCategory,
				Reason:         sc.StateChangeReason,
				AccountAddress: accountAddress,
				OperationIndex: operationIndex,
				OldHomeDomain:  *oldDomain,
				NewHomeDomain:  *newDomain,
			}, nil
		case types.StateChangeReasonClear:
			if oldDomain == nil {
				return nil, fmt.Errorf("state change is missing required oldHomeDomain")
			}
			return graphql1.SimulatedHomeDomainClearedChange{
				Category:       sc.StateChangeCategory,
				Reason:         sc.StateChangeReason,
				AccountAddress: accountAddress,
				OperationIndex: operationIndex,
				OldHomeDomain:  *oldDomain,
			}, nil
		default: // invalid reason for HOME_DOMAIN; falls through to the error below
		}
	case types.StateChangeCategoryDataEntry:
		name, err := r.resolveRequiredString(sc.DataEntryName, "name")
		if err != nil {
			return nil, err
		}
		oldValue := flatKeyValueString(sc.KeyValue, "old")
		newValue := flatKeyValueString(sc.KeyValue, "new")
		switch sc.StateChangeReason {
		case types.StateChangeReasonAdd:
			if newValue == nil {
				return nil, fmt.Errorf("state change is missing required value")
			}
			return graphql1.SimulatedDataEntryAddedChange{
				Category:       sc.StateChangeCategory,
				Reason:         sc.StateChangeReason,
				AccountAddress: accountAddress,
				OperationIndex: operationIndex,
				Name:           name,
				Value:          *newValue,
			}, nil
		case types.StateChangeReasonUpdate:
			if oldValue == nil || newValue == nil {
				return nil, fmt.Errorf("state change is missing required oldValue/newValue")
			}
			return graphql1.SimulatedDataEntryUpdatedChange{
				Category:       sc.StateChangeCategory,
				Reason:         sc.StateChangeReason,
				AccountAddress: accountAddress,
				OperationIndex: operationIndex,
				Name:           name,
				OldValue:       *oldValue,
				NewValue:       *newValue,
			}, nil
		case types.StateChangeReasonRemove:
			if oldValue == nil {
				return nil, fmt.Errorf("state change is missing required oldValue")
			}
			return graphql1.SimulatedDataEntryRemovedChange{
				Category:       sc.StateChangeCategory,
				Reason:         sc.StateChangeReason,
				AccountAddress: accountAddress,
				OperationIndex: operationIndex,
				Name:           name,
				OldValue:       *oldValue,
			}, nil
		default: // invalid reason for DATA_ENTRY; falls through to the error below
		}
	case types.StateChangeCategoryTrustline:
		tokenID := r.resolveNullableAddress(sc.TokenID)
		liquidityPoolID := r.resolveNullableString(sc.LiquidityPoolID)
		switch sc.StateChangeReason {
		case types.StateChangeReasonAdd:
			limit, err := r.resolveRequiredString(sc.TrustlineLimitNew, "limit")
			if err != nil {
				return nil, err
			}
			return graphql1.SimulatedTrustlineAddedChange{
				Category:        sc.StateChangeCategory,
				Reason:          sc.StateChangeReason,
				AccountAddress:  accountAddress,
				OperationIndex:  operationIndex,
				TokenID:         tokenID,
				LiquidityPoolID: liquidityPoolID,
				Limit:           limit,
			}, nil
		case types.StateChangeReasonUpdate:
			oldLimit, err := r.resolveRequiredString(sc.TrustlineLimitOld, "oldLimit")
			if err != nil {
				return nil, err
			}
			newLimit, err := r.resolveRequiredString(sc.TrustlineLimitNew, "newLimit")
			if err != nil {
				return nil, err
			}
			return graphql1.SimulatedTrustlineUpdatedChange{
				Category:        sc.StateChangeCategory,
				Reason:          sc.StateChangeReason,
				AccountAddress:  accountAddress,
				OperationIndex:  operationIndex,
				TokenID:         tokenID,
				LiquidityPoolID: liquidityPoolID,
				OldLimit:        oldLimit,
				NewLimit:        newLimit,
			}, nil
		case types.StateChangeReasonRemove:
			return graphql1.SimulatedTrustlineRemovedChange{
				Category:        sc.StateChangeCategory,
				Reason:          sc.StateChangeReason,
				AccountAddress:  accountAddress,
				OperationIndex:  operationIndex,
				TokenID:         tokenID,
				LiquidityPoolID: liquidityPoolID,
			}, nil
		default: // invalid reason for TRUSTLINE; falls through to the error below
		}
	case types.StateChangeCategoryBlendSupply, types.StateChangeCategoryBlendCollateral,
		types.StateChangeCategoryBlendDebt, types.StateChangeCategoryBlendAuction,
		types.StateChangeCategoryBlendEmissions, types.StateChangeCategoryBlendBackstopEmissions,
		types.StateChangeCategoryBlendBackstop, types.StateChangeCategoryBlendBackstopQueue:
		// No simulated Blend types yet; simulation does not run the Blend
		// processor, so these falling through to the error is a pipeline bug.
	}
	return nil, fmt.Errorf("state change has no simulated GraphQL type for (category=%s, reason=%s)",
		sc.StateChangeCategory, sc.StateChangeReason)
}

// maxSimulatedTokenIDs caps the token IDs a caller can ask metadata for.
const maxSimulatedTokenIDs = 100

// validateSimulatedTokenIDs rejects a tokenIds argument that is too long or
// holds a value that is not a contract ID.
func validateSimulatedTokenIDs(tokenIDs []string) error {
	if len(tokenIDs) > maxSimulatedTokenIDs {
		return badUserInputError(fmt.Sprintf("tokenIds must have at most %d items", maxSimulatedTokenIDs))
	}
	for _, id := range tokenIDs {
		if !utils.IsContractAddress(id) {
			return badUserInputError("tokenIds must be contract IDs")
		}
	}
	return nil
}

// resolveSimulatedTokens looks up registry metadata for every token the
// simulated state changes reference, followed by extraTokenIDs, in one batched
// contract_tokens query. Tokens that have never been indexed are simply absent
// from the result, so the client renders their display data as unavailable.
func (r *Resolver) resolveSimulatedTokens(ctx context.Context, stateChanges []types.StateChange, extraTokenIDs []string) ([]*graphql1.SimulatedTokenMetadata, error) {
	seen := map[string]struct{}{}
	ids := make([]string, 0, len(stateChanges)+len(extraTokenIDs))
	add := func(id string) {
		if _, ok := seen[id]; ok {
			return
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	for _, sc := range stateChanges {
		if sc.TokenID.Valid {
			add(string(sc.TokenID.AddressBytea))
		}
	}
	for _, id := range extraTokenIDs {
		add(id)
	}

	tokens := make([]*graphql1.SimulatedTokenMetadata, 0, len(ids))
	if len(ids) == 0 {
		return tokens, nil
	}
	contracts, err := r.models.Contract.GetTokenMetadataByContractIDs(ctx, ids)
	if err != nil {
		return nil, fmt.Errorf("looking up token metadata: %w", err)
	}
	byID := make(map[string]data.Contract, len(contracts))
	for _, c := range contracts {
		byID[c.ContractID] = c
	}
	for _, id := range ids {
		c, ok := byID[id]
		if !ok {
			continue
		}
		tokens = append(tokens, &graphql1.SimulatedTokenMetadata{
			TokenID:  c.ContractID,
			Code:     c.Code,
			Issuer:   c.Issuer,
			Name:     c.Name,
			Symbol:   c.Symbol,
			Decimals: c.Decimals,
		})
	}
	return tokens, nil
}

// simulatedOperationIndex turns a state change's TOID-shaped OperationID into
// the zero-based index of the operation inside the simulated transaction. The
// transaction-fee row carries no operation (OperationID 0) and maps to nil,
// which is how clients tell the fee row apart from operation debits.
func simulatedOperationIndex(operationID int64) *int32 {
	if operationID == 0 {
		return nil
	}
	index := toid.Parse(operationID).OperationOrder - 1
	return &index
}

// keyValueUint32 reads a uint32 from a KeyValue payload. The value can arrive in
// two representations: a real uint32 when the state change is built in memory
// (the simulation path, e.g. sep41.Processor writes live_until_ledger directly),
// or a float64 when it has been round-tripped through JSONB from the database.
// Absent, wrong-typed, and out-of-range values each get their own error so a
// present-but-malformed value is not misreported as missing.
func keyValueUint32(kv types.NullableJSONB, key string) (uint32, error) {
	raw, ok := kv[key]
	if !ok {
		return 0, fmt.Errorf("state change is missing required %s", key)
	}
	switch v := raw.(type) {
	case uint32:
		return v, nil
	case float64:
		if v != math.Trunc(v) {
			return 0, fmt.Errorf("state change %s %v is not an integer", key, v)
		}
		if v < 0 || v > math.MaxUint32 {
			return 0, fmt.Errorf("state change %s %v is out of uint32 range", key, v)
		}
		return uint32(v), nil
	default:
		return 0, fmt.Errorf("state change %s has unexpected type %T", key, raw)
	}
}

// encodeSimulatedAuthEntries returns each authorization entry as base64 XDR.
// The result is never nil.
func encodeSimulatedAuthEntries(authEntries []xdr.SorobanAuthorizationEntry) ([]string, error) {
	encoded := make([]string, len(authEntries))
	for i, authEntry := range authEntries {
		var err error
		encoded[i], err = xdr.MarshalBase64(authEntry)
		if err != nil {
			return nil, fmt.Errorf("encoding auth entry %d: %w", i, err)
		}
	}
	return encoded, nil
}

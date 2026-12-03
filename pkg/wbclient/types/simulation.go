package types

import (
	"encoding/json"
	"fmt"
)

// SimulatedStateChanges is the result of simulating an unsubmitted transaction.
type SimulatedStateChanges struct {
	// LatestLedger is the ledger the simulation was evaluated against.
	LatestLedger uint32 `json:"latestLedger"`
	// StateChanges are the changes the transaction would produce.
	StateChanges []SimulatedStateChangeNode `json:"stateChanges"`
	// Tokens is display metadata for the tokens the state changes reference.
	// A token the server has never indexed has no entry.
	Tokens []SimulatedTokenMetadata `json:"tokens"`
	// AuthEntries are the authorization entries RPC simulation reported for a
	// contract call, each as base64 SorobanAuthorizationEntry XDR. Empty for
	// classic transactions.
	AuthEntries []string `json:"authEntries"`
}

// UnmarshalJSON decodes each state change into its concrete type. The GraphQL
// schema declares stateChanges, tokens and authEntries as non-null lists of
// non-null elements, so a missing or null list, or a null element, is a malformed
// server response and is rejected.
func (s *SimulatedStateChanges) UnmarshalJSON(data []byte) error {
	var raw struct {
		LatestLedger uint32                    `json:"latestLedger"`
		StateChanges []json.RawMessage         `json:"stateChanges"`
		Tokens       []*SimulatedTokenMetadata `json:"tokens"`
		AuthEntries  []*string                 `json:"authEntries"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return fmt.Errorf("unmarshaling simulated state changes: %w", err)
	}

	if raw.StateChanges == nil {
		return fmt.Errorf("simulated state changes missing required stateChanges field: the GraphQL schema declares stateChanges as non-null")
	}
	stateChanges := make([]SimulatedStateChangeNode, 0, len(raw.StateChanges))
	for i, rawNode := range raw.StateChanges {
		if string(rawNode) == "null" {
			return fmt.Errorf("simulated state change at index %d is null: the GraphQL schema declares BaseSimulatedStateChange as non-null", i)
		}
		node, err := UnmarshalSimulatedStateChangeNode(rawNode)
		if err != nil {
			return err
		}
		stateChanges = append(stateChanges, node)
	}

	if raw.Tokens == nil {
		return fmt.Errorf("simulated state changes missing required tokens field: the GraphQL schema declares tokens as non-null")
	}
	tokens := make([]SimulatedTokenMetadata, 0, len(raw.Tokens))
	for i, token := range raw.Tokens {
		if token == nil {
			return fmt.Errorf("simulated token at index %d is null: the GraphQL schema declares SimulatedTokenMetadata as non-null", i)
		}
		tokens = append(tokens, *token)
	}

	if raw.AuthEntries == nil {
		return fmt.Errorf("simulated state changes missing required authEntries field: the GraphQL schema declares authEntries as non-null")
	}
	authEntries := make([]string, 0, len(raw.AuthEntries))
	for i, authEntry := range raw.AuthEntries {
		if authEntry == nil {
			return fmt.Errorf("simulated auth entry at index %d is null: the GraphQL schema declares authEntries elements as non-null", i)
		}
		authEntries = append(authEntries, *authEntry)
	}

	s.LatestLedger = raw.LatestLedger
	s.StateChanges = stateChanges
	s.Tokens = tokens
	s.AuthEntries = authEntries
	return nil
}

// SimulatedTokenMetadata is display metadata for one token. Code and Issuer
// are set for Stellar-asset-contract tokens; Name and Symbol are whatever the
// contract reports.
type SimulatedTokenMetadata struct {
	TokenID  string  `json:"tokenId"`
	Code     *string `json:"code,omitempty"`
	Issuer   *string `json:"issuer,omitempty"`
	Name     *string `json:"name,omitempty"`
	Symbol   *string `json:"symbol,omitempty"`
	Decimals uint32  `json:"decimals"`
}

// SimulatedStateChangeNode is the interface every simulated state change type
// implements. It corresponds to BaseSimulatedStateChange in the GraphQL schema.
type SimulatedStateChangeNode interface {
	GetCategory() StateChangeCategory
	GetReason() StateChangeReason
	GetAccountAddress() string
	GetOperationIndex() *int32
}

// BaseSimulatedStateChangeFields holds the fields every simulated state change
// shares. OperationIndex is the zero-based index of the operation that would
// produce the change; it is nil only for the transaction-fee row.
type BaseSimulatedStateChangeFields struct {
	Category       StateChangeCategory `json:"category"`
	Reason         StateChangeReason   `json:"reason"`
	AccountAddress string              `json:"accountAddress"`
	OperationIndex *int32              `json:"operationIndex,omitempty"`
}

// GetCategory returns the state change category.
func (b BaseSimulatedStateChangeFields) GetCategory() StateChangeCategory {
	return b.Category
}

// GetReason returns the state change reason.
func (b BaseSimulatedStateChangeFields) GetReason() StateChangeReason {
	return b.Reason
}

// GetAccountAddress returns the address of the account whose state would change.
func (b BaseSimulatedStateChangeFields) GetAccountAddress() string {
	return b.AccountAddress
}

// GetOperationIndex returns the index of the operation that would produce the
// change, or nil for the transaction-fee row.
func (b BaseSimulatedStateChangeFields) GetOperationIndex() *int32 {
	return b.OperationIndex
}

// The concrete types below mirror the history state change types field for
// field, with the same JSON keys (including the aliased ones), so a caller can
// map both with the same code.

// SimulatedBalanceChange is a movement of value on the account's token balance.
type SimulatedBalanceChange struct {
	BaseSimulatedStateChangeFields
	TokenID   string  `json:"balanceTokenId"`
	Amount    string  `json:"amount"`
	ToMuxedID *string `json:"toMuxedId,omitempty"`
}

// SimulatedAccountCreatedChange is a classic account creation or a contract deployment.
type SimulatedAccountCreatedChange struct {
	BaseSimulatedStateChangeFields
	CreatorAddress string `json:"creatorAddress"`
}

// SimulatedAccountMergedChange is an account merge.
type SimulatedAccountMergedChange struct {
	BaseSimulatedStateChangeFields
	DestinationAddress string `json:"destinationAddress"`
}

// SimulatedSignerAddedChange is a signer added to the account.
type SimulatedSignerAddedChange struct {
	BaseSimulatedStateChangeFields
	SignerAddress string `json:"signerAddress"`
	NewWeight     int32  `json:"newWeight"`
}

// SimulatedSignerUpdatedChange is an existing signer's weight change.
type SimulatedSignerUpdatedChange struct {
	BaseSimulatedStateChangeFields
	SignerAddress string `json:"signerAddress"`
	OldWeight     int32  `json:"oldWeight"`
	NewWeight     int32  `json:"newWeight"`
}

// SimulatedSignerRemovedChange is a signer removed from the account.
type SimulatedSignerRemovedChange struct {
	BaseSimulatedStateChangeFields
	SignerAddress string `json:"signerAddress"`
	OldWeight     int32  `json:"oldWeight"`
}

// SimulatedThresholdChange is a signature-threshold change.
type SimulatedThresholdChange struct {
	BaseSimulatedStateChangeFields
	Threshold    ThresholdLevel `json:"threshold"`
	OldThreshold int32          `json:"oldThreshold"`
	NewThreshold int32          `json:"newThreshold"`
}

// SimulatedAccountFlagsChange lists account flags set or cleared in one operation.
type SimulatedAccountFlagsChange struct {
	BaseSimulatedStateChangeFields
	Flags []AccountFlag `json:"accountFlags"`
}

// SimulatedHomeDomainSetChange is a home domain set on an account that had none.
type SimulatedHomeDomainSetChange struct {
	BaseSimulatedStateChangeFields
	HomeDomain string `json:"homeDomain"`
}

// SimulatedHomeDomainUpdatedChange is a home domain replaced by a different one.
type SimulatedHomeDomainUpdatedChange struct {
	BaseSimulatedStateChangeFields
	OldHomeDomain string `json:"oldHomeDomain"`
	NewHomeDomain string `json:"newHomeDomain"`
}

// SimulatedHomeDomainClearedChange is a home domain removed from the account.
type SimulatedHomeDomainClearedChange struct {
	BaseSimulatedStateChangeFields
	OldHomeDomain string `json:"oldHomeDomain"`
}

// SimulatedDataEntryAddedChange is a data entry created on the account.
type SimulatedDataEntryAddedChange struct {
	BaseSimulatedStateChangeFields
	Name  string `json:"name"`
	Value string `json:"value"`
}

// SimulatedDataEntryUpdatedChange is a data entry whose value changed.
type SimulatedDataEntryUpdatedChange struct {
	BaseSimulatedStateChangeFields
	Name     string `json:"name"`
	OldValue string `json:"oldValue"`
	NewValue string `json:"newValue"`
}

// SimulatedDataEntryRemovedChange is a data entry removed from the account.
type SimulatedDataEntryRemovedChange struct {
	BaseSimulatedStateChangeFields
	Name     string `json:"name"`
	OldValue string `json:"oldValue"`
}

// SimulatedAllowanceChange is a SEP-41 allowance approval.
type SimulatedAllowanceChange struct {
	BaseSimulatedStateChangeFields
	TokenID          string `json:"allowanceTokenId"`
	Spender          string `json:"spender"`
	Amount           string `json:"amount"`
	ExpirationLedger uint32 `json:"expirationLedger"`
}

// SimulatedTrustlineAddedChange is a trustline created. Exactly one of TokenID / LiquidityPoolID is set.
type SimulatedTrustlineAddedChange struct {
	BaseSimulatedStateChangeFields
	TokenID         *string `json:"trustlineAddedTokenId,omitempty"`
	LiquidityPoolID *string `json:"liquidityPoolId,omitempty"`
	Limit           string  `json:"limit"`
}

// SimulatedTrustlineUpdatedChange is a trustline limit update. Exactly one of TokenID / LiquidityPoolID is set.
type SimulatedTrustlineUpdatedChange struct {
	BaseSimulatedStateChangeFields
	TokenID         *string `json:"trustlineUpdatedTokenId,omitempty"`
	LiquidityPoolID *string `json:"liquidityPoolId,omitempty"`
	OldLimit        string  `json:"oldLimit"`
	NewLimit        string  `json:"newLimit"`
}

// SimulatedTrustlineRemovedChange is a trustline removed. Exactly one of TokenID / LiquidityPoolID is set.
type SimulatedTrustlineRemovedChange struct {
	BaseSimulatedStateChangeFields
	TokenID         *string `json:"trustlineRemovedTokenId,omitempty"`
	LiquidityPoolID *string `json:"liquidityPoolId,omitempty"`
}

// SimulatedBalanceAuthorizationChange is authorization to hold or transact an
// asset granted or revoked. Exactly one of TokenID / LiquidityPoolID is set.
// Flags is nil for SAC contract-holder authorization.
type SimulatedBalanceAuthorizationChange struct {
	BaseSimulatedStateChangeFields
	TokenID         *string         `json:"balanceAuthTokenId,omitempty"`
	LiquidityPoolID *string         `json:"liquidityPoolId,omitempty"`
	Flags           []TrustlineFlag `json:"balanceAuthFlags,omitempty"`
}

// SimulatedUnknownChange is a state change of a type this client version does
// not know. It holds the base fields and the server's type name.
type SimulatedUnknownChange struct {
	BaseSimulatedStateChangeFields
	TypeName string `json:"__typename"`
}

// UnmarshalSimulatedStateChangeNode unmarshals a JSON simulated state change
// into its concrete type, chosen by the __typename field. A type this client
// does not know decodes as a SimulatedUnknownChange.
func UnmarshalSimulatedStateChangeNode(data []byte) (SimulatedStateChangeNode, error) {
	var wrapper stateChangeNodeWrapper
	if err := json.Unmarshal(data, &wrapper); err != nil {
		return nil, fmt.Errorf("unmarshaling simulated state change wrapper: %w", err)
	}

	switch wrapper.TypeName {
	case "SimulatedBalanceChange":
		return unmarshalSimulatedStateChange[SimulatedBalanceChange](data)
	case "SimulatedAccountCreatedChange":
		return unmarshalSimulatedStateChange[SimulatedAccountCreatedChange](data)
	case "SimulatedAccountMergedChange":
		return unmarshalSimulatedStateChange[SimulatedAccountMergedChange](data)
	case "SimulatedSignerAddedChange":
		return unmarshalSimulatedStateChange[SimulatedSignerAddedChange](data)
	case "SimulatedSignerUpdatedChange":
		return unmarshalSimulatedStateChange[SimulatedSignerUpdatedChange](data)
	case "SimulatedSignerRemovedChange":
		return unmarshalSimulatedStateChange[SimulatedSignerRemovedChange](data)
	case "SimulatedThresholdChange":
		return unmarshalSimulatedStateChange[SimulatedThresholdChange](data)
	case "SimulatedAccountFlagsChange":
		return unmarshalSimulatedStateChange[SimulatedAccountFlagsChange](data)
	case "SimulatedHomeDomainSetChange":
		return unmarshalSimulatedStateChange[SimulatedHomeDomainSetChange](data)
	case "SimulatedHomeDomainUpdatedChange":
		return unmarshalSimulatedStateChange[SimulatedHomeDomainUpdatedChange](data)
	case "SimulatedHomeDomainClearedChange":
		return unmarshalSimulatedStateChange[SimulatedHomeDomainClearedChange](data)
	case "SimulatedDataEntryAddedChange":
		return unmarshalSimulatedStateChange[SimulatedDataEntryAddedChange](data)
	case "SimulatedDataEntryUpdatedChange":
		return unmarshalSimulatedStateChange[SimulatedDataEntryUpdatedChange](data)
	case "SimulatedDataEntryRemovedChange":
		return unmarshalSimulatedStateChange[SimulatedDataEntryRemovedChange](data)
	case "SimulatedAllowanceChange":
		return unmarshalSimulatedStateChange[SimulatedAllowanceChange](data)
	case "SimulatedTrustlineAddedChange":
		return unmarshalSimulatedStateChange[SimulatedTrustlineAddedChange](data)
	case "SimulatedTrustlineUpdatedChange":
		return unmarshalSimulatedStateChange[SimulatedTrustlineUpdatedChange](data)
	case "SimulatedTrustlineRemovedChange":
		return unmarshalSimulatedStateChange[SimulatedTrustlineRemovedChange](data)
	case "SimulatedBalanceAuthorizationChange":
		return unmarshalSimulatedStateChange[SimulatedBalanceAuthorizationChange](data)
	case "":
		return nil, fmt.Errorf("simulated state change has no __typename")
	default:
		return unmarshalSimulatedStateChange[SimulatedUnknownChange](data)
	}
}

func unmarshalSimulatedStateChange[SC any](data []byte) (SimulatedStateChangeNode, error) {
	var sc SC
	if err := json.Unmarshal(data, &sc); err != nil {
		return nil, fmt.Errorf("unmarshaling %T: %w", sc, err)
	}
	node, ok := any(&sc).(SimulatedStateChangeNode)
	if !ok {
		return nil, fmt.Errorf("%T does not implement SimulatedStateChangeNode", sc)
	}
	return node, nil
}

// The MarshalJSON methods below write __typename, so a marshaled state change
// decodes back into its concrete type.

// marshalWithTypeName marshals v, a JSON object, with a leading __typename.
func marshalWithTypeName(typeName string, v any) ([]byte, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("marshaling %s: %w", typeName, err)
	}
	prefix := fmt.Sprintf(`{"__typename":%q`, typeName)
	if len(data) <= 2 {
		return []byte(prefix + "}"), nil
	}
	return append([]byte(prefix+","), data[1:]...), nil
}

func (c SimulatedBalanceChange) MarshalJSON() ([]byte, error) {
	type plain SimulatedBalanceChange
	return marshalWithTypeName("SimulatedBalanceChange", plain(c))
}

func (c SimulatedAccountCreatedChange) MarshalJSON() ([]byte, error) {
	type plain SimulatedAccountCreatedChange
	return marshalWithTypeName("SimulatedAccountCreatedChange", plain(c))
}

func (c SimulatedAccountMergedChange) MarshalJSON() ([]byte, error) {
	type plain SimulatedAccountMergedChange
	return marshalWithTypeName("SimulatedAccountMergedChange", plain(c))
}

func (c SimulatedSignerAddedChange) MarshalJSON() ([]byte, error) {
	type plain SimulatedSignerAddedChange
	return marshalWithTypeName("SimulatedSignerAddedChange", plain(c))
}

func (c SimulatedSignerUpdatedChange) MarshalJSON() ([]byte, error) {
	type plain SimulatedSignerUpdatedChange
	return marshalWithTypeName("SimulatedSignerUpdatedChange", plain(c))
}

func (c SimulatedSignerRemovedChange) MarshalJSON() ([]byte, error) {
	type plain SimulatedSignerRemovedChange
	return marshalWithTypeName("SimulatedSignerRemovedChange", plain(c))
}

func (c SimulatedThresholdChange) MarshalJSON() ([]byte, error) {
	type plain SimulatedThresholdChange
	return marshalWithTypeName("SimulatedThresholdChange", plain(c))
}

func (c SimulatedAccountFlagsChange) MarshalJSON() ([]byte, error) {
	type plain SimulatedAccountFlagsChange
	return marshalWithTypeName("SimulatedAccountFlagsChange", plain(c))
}

func (c SimulatedHomeDomainSetChange) MarshalJSON() ([]byte, error) {
	type plain SimulatedHomeDomainSetChange
	return marshalWithTypeName("SimulatedHomeDomainSetChange", plain(c))
}

func (c SimulatedHomeDomainUpdatedChange) MarshalJSON() ([]byte, error) {
	type plain SimulatedHomeDomainUpdatedChange
	return marshalWithTypeName("SimulatedHomeDomainUpdatedChange", plain(c))
}

func (c SimulatedHomeDomainClearedChange) MarshalJSON() ([]byte, error) {
	type plain SimulatedHomeDomainClearedChange
	return marshalWithTypeName("SimulatedHomeDomainClearedChange", plain(c))
}

func (c SimulatedDataEntryAddedChange) MarshalJSON() ([]byte, error) {
	type plain SimulatedDataEntryAddedChange
	return marshalWithTypeName("SimulatedDataEntryAddedChange", plain(c))
}

func (c SimulatedDataEntryUpdatedChange) MarshalJSON() ([]byte, error) {
	type plain SimulatedDataEntryUpdatedChange
	return marshalWithTypeName("SimulatedDataEntryUpdatedChange", plain(c))
}

func (c SimulatedDataEntryRemovedChange) MarshalJSON() ([]byte, error) {
	type plain SimulatedDataEntryRemovedChange
	return marshalWithTypeName("SimulatedDataEntryRemovedChange", plain(c))
}

func (c SimulatedAllowanceChange) MarshalJSON() ([]byte, error) {
	type plain SimulatedAllowanceChange
	return marshalWithTypeName("SimulatedAllowanceChange", plain(c))
}

func (c SimulatedTrustlineAddedChange) MarshalJSON() ([]byte, error) {
	type plain SimulatedTrustlineAddedChange
	return marshalWithTypeName("SimulatedTrustlineAddedChange", plain(c))
}

func (c SimulatedTrustlineUpdatedChange) MarshalJSON() ([]byte, error) {
	type plain SimulatedTrustlineUpdatedChange
	return marshalWithTypeName("SimulatedTrustlineUpdatedChange", plain(c))
}

func (c SimulatedTrustlineRemovedChange) MarshalJSON() ([]byte, error) {
	type plain SimulatedTrustlineRemovedChange
	return marshalWithTypeName("SimulatedTrustlineRemovedChange", plain(c))
}

func (c SimulatedBalanceAuthorizationChange) MarshalJSON() ([]byte, error) {
	type plain SimulatedBalanceAuthorizationChange
	return marshalWithTypeName("SimulatedBalanceAuthorizationChange", plain(c))
}

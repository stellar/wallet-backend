// Utility functions for token transfer processing
// Contains pure functions that don't depend on processor state and can be reused
package processors

import (
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/pkg/errors"
	"github.com/stellar/go-stellar-sdk/ingest"
	"github.com/stellar/go-stellar-sdk/strkey"
	"github.com/stellar/go-stellar-sdk/toid"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/stellar/wallet-backend/internal/indexer/types"
	"github.com/stellar/wallet-backend/internal/utils"
)

// PoolIDToString converts a pool ID to its string representation
func PoolIDToString(id xdr.PoolId) string {
	return xdr.Hash(id).HexString()
}

// AddLiquidityPoolAssetDetails adds liquidity pool asset details to the result map
func AddLiquidityPoolAssetDetails(result map[string]interface{}, lpp xdr.LiquidityPoolParameters) error {
	result["asset_type"] = "liquidity_pool_shares"
	if lpp.Type != xdr.LiquidityPoolTypeLiquidityPoolConstantProduct {
		return fmt.Errorf("unknown liquidity pool type %d", lpp.Type)
	}
	cp := lpp.ConstantProduct
	poolID, err := xdr.NewPoolId(cp.AssetA, cp.AssetB, cp.Fee)
	if err != nil {
		return fmt.Errorf("creating pool ID: %w", err)
	}
	result["liquidity_pool_id"] = PoolIDToString(poolID)
	return nil
}

// AddAssetDetails adds asset details to the result map with an optional prefix
func AddAssetDetails(result map[string]interface{}, a xdr.Asset, prefix string) error {
	var (
		assetType string
		code      string
		issuer    string
	)
	err := a.Extract(&assetType, &code, &issuer)
	if err != nil {
		err = errors.Wrap(err, "xdr.Asset.Extract error")
		return err
	}
	result[prefix+"asset_type"] = assetType

	if a.Type == xdr.AssetTypeAssetTypeNative {
		return nil
	}

	result[prefix+"asset_code"] = code
	result[prefix+"asset_issuer"] = issuer
	return nil
}

// assetContractIDMemoMaxEntries bounds an assetContractIDMemo at roughly 15 MiB
// (about 300 bytes per entry, measured). On overflow the memo clears and the
// assets still in use re-warm on their next lookup.
const assetContractIDMemoMaxEntries = 50_000

// assetContractIDMemo caches asset→contract-ID derivations (a SHA-256 over the
// asset's contract-ID preimage plus a strkey encode) per processor. Entries never
// invalidate because the processor's network passphrase is fixed at construction.
// sync.Map because the indexer pool workers share one processor instance. Keys are
// "<type>\x00<code>\x00<issuer>", the complete identity of an asset; neither a
// trimmed alphanumeric code nor a base32 issuer can contain NUL, so no two assets
// share a key, and both accessors normalize to the same three components. Callers
// pass only assets backed by ledger state or by an event the SDK verified against
// its SAC, never an asset read from an unverified contract event. The zero value
// is ready to use.
type assetContractIDMemo struct {
	m       sync.Map // "<type>\x00<code>\x00<issuer>" → strkey-encoded contract ID
	entries atomic.Int64
}

// fromDetails returns the contract ID of the asset described by the extracted
// asset detail strings.
func (memo *assetContractIDMemo) fromDetails(networkPassphrase string, assetType, assetCode, assetIssuer string) (string, error) {
	key := assetType + "\x00" + assetCode + "\x00" + assetIssuer
	if id, ok := memo.m.Load(key); ok {
		return id.(string), nil
	}
	id, err := getContractIDFromAssetDetails(networkPassphrase, assetType, assetCode, assetIssuer)
	if err != nil {
		return "", err
	}
	if _, loaded := memo.m.LoadOrStore(key, id); !loaded && memo.entries.Add(1) > assetContractIDMemoMaxEntries {
		memo.m.Clear()
		memo.entries.Store(0)
	}
	return id, nil
}

// fromCreditAsset returns the contract ID of an issued asset held as its code
// and issuer, the shape token transfer events carry. The code length fixes the
// asset type, the same way xdr.MustNewCreditAsset derives it from the code.
func (memo *assetContractIDMemo) fromCreditAsset(networkPassphrase string, assetCode, assetIssuer string) (string, error) {
	assetType := "credit_alphanum4"
	if len(assetCode) > 4 {
		assetType = "credit_alphanum12"
	}
	return memo.fromDetails(networkPassphrase, assetType, assetCode, assetIssuer)
}

// operationXDRBuffers recycles XDR encoding buffers across ConvertOperation
// calls, which run on every indexer pool worker concurrently.
var operationXDRBuffers = sync.Pool{New: func() any { return xdr.NewEncodingBuffer() }}

func getContractIDFromAssetDetails(networkPassphrase string, assetType, assetCode, assetIssuer string) (string, error) {
	var asset xdr.Asset

	switch assetType {
	case "native":
		asset = xdr.Asset{
			Type: xdr.AssetTypeAssetTypeNative,
		}
	case "credit_alphanum4", "credit_alphanum12":
		asset = xdr.MustNewCreditAsset(assetCode, assetIssuer)
	default:
		return "", fmt.Errorf("invalid asset type: %s", assetType)
	}

	contractID, err := asset.ContractID(networkPassphrase)
	if err != nil {
		return "", fmt.Errorf("getting asset contract ID: %w", err)
	}

	return strkey.MustEncode(strkey.VersionByteContract, contractID[:]), nil
}

// Every strkey version byte is a multiple of 8, so its top five bits — which
// are exactly what the first base32 character encodes — determine it. A strkey
// that does not start with these characters cannot decode to the corresponding
// version byte, which lets the checks below skip a base32 decode and a CRC
// validation for the account and contract addresses that make up nearly every
// transfer endpoint.
const (
	liquidityPoolStrkeyPrefix    = 'L' // strkey.VersionByteLiquidityPool
	claimableBalanceStrkeyPrefix = 'B' // strkey.VersionByteClaimableBalance
)

// isLiquidityPool checks if the given account ID is a liquidity pool
func isLiquidityPool(accountID string) bool {
	if len(accountID) == 0 || accountID[0] != liquidityPoolStrkeyPrefix {
		return false
	}
	// Try to decode the account ID as a strkey
	versionByte, _, err := strkey.DecodeAny(accountID)
	if err != nil {
		return false
	}
	// Check if it's a liquidity pool strkey
	return versionByte == strkey.VersionByteLiquidityPool
}

// isClaimableBalance checks if the given ID is a claimable balance
func isClaimableBalance(id string) bool {
	if len(id) == 0 || id[0] != claimableBalanceStrkeyPrefix {
		return false
	}
	versionByte, _, err := strkey.DecodeAny(id)
	if err != nil {
		return false
	}
	return versionByte == strkey.VersionByteClaimableBalance
}

// operationSourceAccount returns the source account for an operation,
// falling back to the transaction source account if the operation doesn't have one
func operationSourceAccount(tx ingest.LedgerTransaction, op xdr.Operation) string {
	acc := op.SourceAccount
	if acc != nil {
		return acc.ToAccountId().Address()
	}
	res := tx.Envelope.SourceAccount()
	return res.ToAccountId().Address()
}

// convertToInt32 safely converts values to int32
func convertToInt32(value any) (int32, error) {
	if value == nil {
		return 0, nil
	}

	switch v := value.(type) {
	case int:
		return int32(v), nil
	case int32:
		return v, nil
	case int64:
		return int32(v), nil
	default:
		return 0, fmt.Errorf("unexpected weight type: %T", value)
	}
}

// safeStringFromDetails safely extracts a string value from effect details
func safeStringFromDetails(details map[string]any, key string) (string, error) {
	if value, ok := details[key].(string); ok {
		return value, nil
	}
	return "", fmt.Errorf("invalid %s value", key)
}

func ConvertTransaction(transaction *ingest.LedgerTransaction) (*types.Transaction, error) {
	feeCharged, _ := transaction.FeeCharged()

	innerTxHash, ok := transaction.InnerTransactionHash()
	if !ok {
		innerTxHash = transaction.Hash.HexString()
	}

	ledgerSequence := transaction.Ledger.LedgerSequence()
	transactionID := toid.New(int32(ledgerSequence), int32(transaction.Index), 0).ToInt64()
	memoType, memo := utils.EncodeMemo(transaction.Envelope.Memo())

	return &types.Transaction{
		ToID:                 transactionID,
		Hash:                 types.HashBytea(transaction.Hash.HexString()),
		LedgerCreatedAt:      transaction.Ledger.ClosedAt(),
		FeeCharged:           feeCharged,
		ResultCode:           transaction.ResultCode(),
		LedgerNumber:         ledgerSequence,
		IsFeeBump:            transaction.Envelope.IsFeeBump(),
		MemoType:             &memoType,
		Memo:                 memo,
		InnerTransactionHash: innerTxHash,
	}, nil
}

func ConvertOperation(
	transaction *ingest.LedgerTransaction,
	op *xdr.Operation,
	opID int64,
	opIndex uint32,
	opResults []xdr.OperationResult,
) (*types.Operation, error) {
	// A pooled encoder reuses its scratch across calls and pool workers;
	// MarshalBinary returns the owned, exact-size copy the row retains.
	buf := operationXDRBuffers.Get().(*xdr.EncodingBuffer)
	xdrBytes, err := buf.MarshalBinary(op)
	operationXDRBuffers.Put(buf)
	if err != nil {
		return nil, fmt.Errorf("marshalling operation %d: %w", opID, err)
	}

	// Extract result code and success status
	var resultCode string
	var successful bool
	if int(opIndex) < len(opResults) {
		resultCode, successful, err = forOperationResult(opResults[opIndex])
		if err != nil {
			return nil, fmt.Errorf("getting result code for operation %d: %w", opID, err)
		}
	} else {
		// If no results available (shouldn't happen in normal circumstances), mark as failed
		resultCode = "op_unknown"
		successful = false
	}

	return &types.Operation{
		ID:            opID,
		OperationType: types.OperationTypeFromXDR(op.Body.Type),
		OperationXDR:  types.XDRBytea(xdrBytes),
		ResultCode:    resultCode,
		// A failed transaction is rolled back whole, and core still reports op_success
		// for its operations that did not fail themselves.
		Successful:      successful && transaction.Result.Successful(),
		LedgerCreatedAt: transaction.Ledger.ClosedAt(),
		LedgerNumber:    transaction.Ledger.LedgerSequence(),
	}, nil
}

// deployerAddressString converts a create-contract preimage's deployer address to its strkey
// form, reporting ok=false when it is a kind types.AddressBytea cannot store. Muxed deployers
// reduce to their base address, mirroring the classic path's MuxedAccount.ToAccountId(), so
// one holder cannot produce duplicate rows that violate the operations_accounts primary key.
func deployerAddressString(addr xdr.ScAddress) (string, bool, error) {
	return types.StorableAddressString(addr) //nolint:wrapcheck // thin delegate; the callee wraps its errors
}

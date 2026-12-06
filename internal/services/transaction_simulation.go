package services

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strconv"
	"unicode/utf8"

	"github.com/alitto/pond/v2"
	"github.com/stellar/go-stellar-sdk/ingest"
	"github.com/stellar/go-stellar-sdk/toid"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/stellar/wallet-backend/internal/data"
	"github.com/stellar/wallet-backend/internal/entities"
	"github.com/stellar/wallet-backend/internal/indexer"
	"github.com/stellar/wallet-backend/internal/indexer/processors"
	"github.com/stellar/wallet-backend/internal/indexer/processors/contracts"
	"github.com/stellar/wallet-backend/internal/indexer/types"
)

// baseFeeStroops is the network base fee per operation (100 stroops): the
// per-operation charge outside surge pricing.
const baseFeeStroops = 100

// maxSimulationErrorLen caps how much of RPC's simulation error text is passed
// on to the caller, in bytes.
const maxSimulationErrorLen = 1024

// Sentinel errors the GraphQL resolver maps onto extensions.code values.
var (
	// ErrInvalidTransactionXDR means the transaction envelope failed to decode.
	ErrInvalidTransactionXDR = errors.New("invalid transaction XDR")
	// ErrUnsupportedTransaction means the transaction (or one of its operations)
	// is not supported by the implemented simulation sources.
	ErrUnsupportedTransaction = errors.New("unsupported transaction")
	// ErrSimulationFailed means the simulation ran and found that the network
	// would reject the transaction, for example a contract call that traps or a
	// payment that exceeds the balance.
	ErrSimulationFailed = errors.New("simulation failed")
)

// simulatedProtocolIDs lists the protocol processors simulation runs: only
// those whose state changes have simulated GraphQL types. A protocol outside
// the list still previews its token movements through the SAC processors.
var simulatedProtocolIDs = []string{"SEP41"}

// SimulatedStateChanges is what a simulation returns: the state changes the
// indexer would produce if this transaction were actually submitted, evaluated
// against the ledger in LatestLedger.
type SimulatedStateChanges struct {
	LatestLedger uint32
	StateChanges []types.StateChange
	// AuthEntries are the authorization entries RPC simulation reported for a
	// contract call. Nil for classic transactions.
	AuthEntries []xdr.SorobanAuthorizationEntry
}

// TransactionSimulationService previews the state changes an unsubmitted
// transaction would produce. It rebuilds the transaction's ledger-entry changes
// (Soroban transactions via RPC simulateTransaction) and runs them through the
// very same processors that build the history API's state changes, all in
// memory, with nothing written to the database. The point is for a preview to
// look exactly like history.
type TransactionSimulationService interface {
	SimulateStateChanges(ctx context.Context, transactionXDR string) (*SimulatedStateChanges, error)
}

type transactionSimulationService struct {
	rpcService        RPCService
	ledgerIndexer     *indexer.Indexer
	models            *data.Models
	networkPassphrase string
	// hiddenTokens holds, per protocol ID, the token contracts whose rows that
	// protocol's processor produces are left out, as history leaves them out.
	hiddenTokens map[string]map[string]struct{}
}

var _ TransactionSimulationService = (*transactionSimulationService)(nil)

// NewTransactionSimulationService builds the simulation service. models is used
// only for the read-only protocol_contracts lookup that routes contract events
// to the registered protocol processors (SEP-41); a nil models skips protocol
// processing, so previews then cover native/SAC tokens only. hiddenTokens is
// the sets of hidden token contracts (C-addresses) keyed by protocol ID; nil
// hides nothing.
func NewTransactionSimulationService(rpcService RPCService, models *data.Models, networkPassphrase string, hiddenTokens map[string]map[string]struct{}) (*transactionSimulationService, error) {
	if rpcService == nil {
		return nil, errors.New("rpcService cannot be nil")
	}
	// The indexer runs with nil ingestion metrics and without contract-data
	// collection: simulation is a read-only preview, not ingestion, so it must
	// not feed the ingestion dashboards, and it persists nothing for the
	// contract-data buffer to serve.
	ledgerIndexer, err := indexer.NewIndexer(networkPassphrase, pond.NewPool(runtime.NumCPU()), nil, false)
	if err != nil {
		return nil, fmt.Errorf("creating indexer: %w", err)
	}
	return &transactionSimulationService{
		rpcService:        rpcService,
		ledgerIndexer:     ledgerIndexer,
		models:            models,
		networkPassphrase: networkPassphrase,
		hiddenTokens:      hiddenTokens,
	}, nil
}

func (s *transactionSimulationService) SimulateStateChanges(ctx context.Context, transactionXDR string) (*SimulatedStateChanges, error) {
	var envelope xdr.TransactionEnvelope
	if err := xdr.SafeUnmarshalBase64(transactionXDR, &envelope); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidTransactionXDR, err)
	}
	if len(envelope.Operations()) == 0 {
		return nil, fmt.Errorf("%w: transaction has no operations", ErrInvalidTransactionXDR)
	}

	// Soroban transactions get ledger-entry changes from RPC simulation; classic
	// transactions derive them from the operation and the fetched before-entries.
	// Both paths then share the synthesis and processing below.
	var (
		tx           ingest.LedgerTransaction
		latestLedger uint32
		authEntries  []xdr.SorobanAuthorizationEntry
		err          error
	)
	if isSorobanTransaction(envelope) {
		tx, latestLedger, authEntries, err = s.ledgerTransactionFromContract(transactionXDR, envelope)
	} else {
		tx, latestLedger, err = s.ledgerTransactionFromClassic(envelope)
	}
	if err != nil {
		return nil, err
	}

	stateChanges, err := s.stateChangesForTransaction(ctx, tx)
	if err != nil {
		return nil, err
	}
	return &SimulatedStateChanges{
		LatestLedger: latestLedger,
		StateChanges: stateChanges,
		AuthEntries:  authEntries,
	}, nil
}

// ledgerTransactionFromContract builds the simulated ledger transaction for a
// Soroban transaction. It asks RPC to simulate the transaction and turns that
// result into the ledger-entry changes and events the processors expect. It
// also returns the authorization entries the simulation reported.
func (s *transactionSimulationService) ledgerTransactionFromContract(transactionXDR string, envelope xdr.TransactionEnvelope) (ingest.LedgerTransaction, uint32, []xdr.SorobanAuthorizationEntry, error) {
	result, err := s.rpcService.SimulateTransaction(transactionXDR, entities.RPCResourceConfig{}, simulationAuthMode(envelope))
	if err != nil {
		if errors.Is(err, ErrRPCResponseTooLarge) {
			return ingest.LedgerTransaction{}, 0, nil, fmt.Errorf("%w: the simulation result is too large to preview", ErrUnsupportedTransaction)
		}
		return ingest.LedgerTransaction{}, 0, nil, fmt.Errorf("simulating transaction via RPC: %w", err)
	}
	if result.Error != "" {
		return ingest.LedgerTransaction{}, 0, nil, fmt.Errorf("%w: %s", ErrSimulationFailed, truncateText(result.Error, maxSimulationErrorLen))
	}
	// A non-empty RestorePreamble means the transaction reads archived entries and
	// would fail unless they are restored first. The recorded results/changes are
	// not what the network would produce for the transaction as submitted, so we
	// treat this as a simulation failure rather than returning a misleading preview.
	if result.RestorePreamble.TransactionData.Resources.Footprint.ReadOnly != nil ||
		result.RestorePreamble.TransactionData.Resources.Footprint.ReadWrite != nil {
		return ingest.LedgerTransaction{}, 0, nil, fmt.Errorf("%w: transaction requires restoring archived entries before it can succeed", ErrSimulationFailed)
	}

	// RPC records the auth entries an unsigned InvokeHostFunction would need to
	// execute. The indexer reads operation auth to detect nested contract
	// deployments and to collect participants, so we copy the recorded auth onto
	// the operation before synthesizing. Without it, those changes are missed.
	injectSimulatedAuth(&envelope, result)

	tx, err := buildSimulatedLedgerTransaction(envelope, result)
	if err != nil {
		return ingest.LedgerTransaction{}, 0, nil, fmt.Errorf("synthesizing ledger transaction: %w", err)
	}
	var authEntries []xdr.SorobanAuthorizationEntry
	if len(result.Results) > 0 {
		authEntries = result.Results[0].Auth
	}
	return tx, uint32(result.LatestLedger), authEntries, nil
}

// simulationAuthMode returns the auth mode to simulate a Soroban transaction
// in. A contract call with no auth is simulated so that RPC also records auth
// that a nested call is the first to require. Anything else is left to RPC.
func simulationAuthMode(envelope xdr.TransactionEnvelope) entities.RPCAuthMode {
	body := envelope.Operations()[0].Body
	if body.Type == xdr.OperationTypeInvokeHostFunction && body.InvokeHostFunctionOp != nil && len(body.InvokeHostFunctionOp.Auth) == 0 {
		return entities.RPCAuthModeRecordAllowNonRoot
	}
	return entities.RPCAuthModeDefault
}

// injectSimulatedAuth copies the auth entries RPC recorded for the (unsigned)
// invocation onto the InvokeHostFunction operation, so the synthesized
// transaction carries the same auth a real submission would. Soroban
// transactions have a single operation, so at most one result applies.
func injectSimulatedAuth(envelope *xdr.TransactionEnvelope, result entities.RPCSimulateTransactionResult) {
	if len(result.Results) == 0 {
		return
	}
	var ops []xdr.Operation
	switch envelope.Type {
	case xdr.EnvelopeTypeEnvelopeTypeTx:
		if envelope.V1 != nil {
			ops = envelope.V1.Tx.Operations
		}
	case xdr.EnvelopeTypeEnvelopeTypeTxFeeBump:
		if envelope.FeeBump != nil && envelope.FeeBump.Tx.InnerTx.V1 != nil {
			ops = envelope.FeeBump.Tx.InnerTx.V1.Tx.Operations
		}
	default:
		return
	}
	for i := range ops {
		if ops[i].Body.Type == xdr.OperationTypeInvokeHostFunction && ops[i].Body.InvokeHostFunctionOp != nil {
			ops[i].Body.InvokeHostFunctionOp.Auth = result.Results[0].Auth
		}
	}
}

// buildSimulatedLedgerTransaction turns an RPC simulateTransaction result into a
// LedgerTransaction that looks just like one from a real ledger, so the existing
// processors can read it without knowing it came from a simulation. It puts the
// simulation's before/after ledger entries where the processors look for
// per-operation changes, pulls the contract events out of the diagnostic events
// for the token-transfer processor, and marks the transaction as successful at
// the ledger the simulation ran against. Nothing is executed or written.
func buildSimulatedLedgerTransaction(envelope xdr.TransactionEnvelope, result entities.RPCSimulateTransactionResult) (ingest.LedgerTransaction, error) {
	changes, err := ledgerEntryChangesFromSimulation(result.StateChanges)
	if err != nil {
		return ingest.LedgerTransaction{}, fmt.Errorf("building ledger entry changes: %w", err)
	}
	events, err := contractEventsFromSimulation(result.Events)
	if err != nil {
		return ingest.LedgerTransaction{}, fmt.Errorf("extracting contract events: %w", err)
	}
	opResults, err := successOperationResults(envelope)
	if err != nil {
		return ingest.LedgerTransaction{}, err
	}

	// The fee row should reflect what the network would actually charge, not the
	// envelope's maximum fee bid: outside surge pricing, Core charges the base
	// fee per operation, and the bid only caps that. Echoing the bid would
	// overstate the fee whenever a wallet bids headroom. Add the freshly
	// simulated resource fee on top; the post-execution refund of its refundable
	// portion is not knowable here, so the row shows the pre-refund charge. A
	// missing or malformed minResourceFee is a synthesis error rather than a
	// silent zero-fee preview.
	minResourceFee, err := strconv.ParseInt(result.MinResourceFee, 10, 64)
	if err != nil {
		return ingest.LedgerTransaction{}, fmt.Errorf("parsing minResourceFee %q: %w", result.MinResourceFee, err)
	}
	feeCharged := int64(len(envelope.Operations()))*baseFeeStroops + minResourceFee
	if envelope.Type == xdr.EnvelopeTypeEnvelopeTypeTxFeeBump {
		// Core charges a fee-bump as one extra operation.
		feeCharged += baseFeeStroops
	}

	opMetas := []xdr.OperationMetaV2{{Changes: changes, Events: events}}
	return newSimulatedLedgerTransaction(envelope, uint32(result.LatestLedger), feeCharged, opMetas, opResults), nil
}

// newSimulatedLedgerTransaction assembles the LedgerTransaction shape shared by
// the Soroban and classic sources: a successful transaction at the given ledger
// carrying one meta slot per operation (entry changes and, for Soroban,
// contract events) in TransactionMetaV4, which protocol 23+ networks emit and
// processors branch on via UnsafeMeta.V.
func newSimulatedLedgerTransaction(envelope xdr.TransactionEnvelope, ledgerSeq uint32, feeCharged int64, opMetas []xdr.OperationMetaV2, opResults *[]xdr.OperationResult) ingest.LedgerTransaction {
	return ingest.LedgerTransaction{
		Index:    1,
		Envelope: envelope,
		Ledger: xdr.LedgerCloseMeta{
			V: 0,
			V0: &xdr.LedgerCloseMetaV0{
				LedgerHeader: xdr.LedgerHeaderHistoryEntry{
					Header: xdr.LedgerHeader{LedgerSeq: xdr.Uint32(ledgerSeq)},
				},
			},
		},
		Result: simulatedTransactionResult(envelope, feeCharged, opResults),
		UnsafeMeta: xdr.TransactionMeta{
			V: 4,
			V4: &xdr.TransactionMetaV4{
				Operations: opMetas,
			},
		},
	}
}

// simulatedTransactionResult builds the successful transaction result in the
// shape real ingestion records for this envelope type: a plain result, or for
// fee-bump envelopes the wrapper result nesting the inner transaction's result
// (which is where readers like xdr.TransactionResult.OperationResults look).
// The inner transaction hash is left zero; no processor reads it.
func simulatedTransactionResult(envelope xdr.TransactionEnvelope, feeCharged int64, opResults *[]xdr.OperationResult) xdr.TransactionResultPair {
	if envelope.Type == xdr.EnvelopeTypeEnvelopeTypeTxFeeBump {
		return xdr.TransactionResultPair{
			Result: xdr.TransactionResult{
				FeeCharged: xdr.Int64(feeCharged),
				Result: xdr.TransactionResultResult{
					Code: xdr.TransactionResultCodeTxFeeBumpInnerSuccess,
					InnerResultPair: &xdr.InnerTransactionResultPair{
						Result: xdr.InnerTransactionResult{
							Result: xdr.InnerTransactionResultResult{
								Code:    xdr.TransactionResultCodeTxSuccess,
								Results: opResults,
							},
						},
					},
				},
			},
		}
	}
	return xdr.TransactionResultPair{
		Result: xdr.TransactionResult{
			FeeCharged: xdr.Int64(feeCharged),
			Result: xdr.TransactionResultResult{
				Code:    xdr.TransactionResultCodeTxSuccess,
				Results: opResults,
			},
		},
	}
}

// envelopeFeeBid returns the fee the envelope actually bids: the wrapper's fee
// for a fee-bump (the inner transaction's fee is not charged when the bump
// applies), the transaction's own fee otherwise.
func envelopeFeeBid(envelope xdr.TransactionEnvelope) int64 {
	if envelope.Type == xdr.EnvelopeTypeEnvelopeTypeTxFeeBump {
		return envelope.FeeBumpFee()
	}
	return int64(envelope.Fee())
}

// ledgerEntryChangesFromSimulation turns the simulation's before/after entries
// into the xdr.LedgerEntryChanges the processors expect: the same
// State/Created/Updated/Removed shape GetOperationChanges hands back as {Pre,
// Post} pairs. Which one it is comes from which side is present. Before only
// means the entry was removed, after only means it was created, both means it
// was updated.
func ledgerEntryChangesFromSimulation(stateChanges []entities.RPCSimulateStateChange) (xdr.LedgerEntryChanges, error) {
	changes := make(xdr.LedgerEntryChanges, 0, len(stateChanges))
	for _, sc := range stateChanges {
		before, err := decodeLedgerEntry(sc.Before)
		if err != nil {
			return nil, fmt.Errorf("decoding before entry: %w", err)
		}
		after, err := decodeLedgerEntry(sc.After)
		if err != nil {
			return nil, fmt.Errorf("decoding after entry: %w", err)
		}

		switch {
		case before == nil && after != nil:
			changes = append(changes, xdr.LedgerEntryChange{
				Type:    xdr.LedgerEntryChangeTypeLedgerEntryCreated,
				Created: after,
			})
		case before != nil && after != nil:
			changes = append(changes,
				xdr.LedgerEntryChange{Type: xdr.LedgerEntryChangeTypeLedgerEntryState, State: before},
				xdr.LedgerEntryChange{Type: xdr.LedgerEntryChangeTypeLedgerEntryUpdated, Updated: after},
			)
		case before != nil && after == nil:
			var key xdr.LedgerKey
			if err := xdr.SafeUnmarshalBase64(sc.Key, &key); err != nil {
				return nil, fmt.Errorf("decoding removed entry key: %w", err)
			}
			changes = append(changes,
				xdr.LedgerEntryChange{Type: xdr.LedgerEntryChangeTypeLedgerEntryState, State: before},
				xdr.LedgerEntryChange{Type: xdr.LedgerEntryChangeTypeLedgerEntryRemoved, Removed: &key},
			)
		}
	}
	return changes, nil
}

func decodeLedgerEntry(encoded *string) (*xdr.LedgerEntry, error) {
	if encoded == nil {
		return nil, nil
	}
	var entry xdr.LedgerEntry
	if err := xdr.SafeUnmarshalBase64(*encoded, &entry); err != nil {
		return nil, fmt.Errorf("decoding ledger entry: %w", err)
	}
	return &entry, nil
}

// contractEventsFromSimulation pulls the contract events out of the simulation's
// diagnostic events. In real ingestion the token-transfer processor only sees
// the contract's own emitted events (SorobanMeta.Events), so we keep only the
// events that would land there and drop the rest:
//   - diagnostic-type bookkeeping events (fn_call, logs, …), which never reach
//     that processor; and
//   - events from a failed nested call the outer invocation caught
//     (InSuccessfulContractCall=false), which are absent from committed
//     SorobanMeta.Events.
//
// Including either would produce state changes history never shows.
func contractEventsFromSimulation(encoded []string) ([]xdr.ContractEvent, error) {
	events := make([]xdr.ContractEvent, 0, len(encoded))
	for _, e := range encoded {
		var diagnostic xdr.DiagnosticEvent
		if err := xdr.SafeUnmarshalBase64(e, &diagnostic); err != nil {
			return nil, fmt.Errorf("decoding diagnostic event: %w", err)
		}
		if !diagnostic.InSuccessfulContractCall || diagnostic.Event.Type == xdr.ContractEventTypeDiagnostic {
			continue
		}
		events = append(events, diagnostic.Event)
	}
	return events, nil
}

// successOperationResults builds one "succeeded" OperationResult per operation,
// matching each operation's type. The processors look results up by position, so
// the slice has to be there and each entry's type has to line up with the
// matching operation in the envelope. Only the Soroban path uses this; the
// classic driver builds its results with classicOperationResult, because some
// classic results carry state-dependent payloads.
func successOperationResults(envelope xdr.TransactionEnvelope) (*[]xdr.OperationResult, error) {
	ops := envelope.Operations()
	results := make([]xdr.OperationResult, 0, len(ops))
	for _, op := range ops {
		tr := xdr.OperationResultTr{Type: op.Body.Type}
		switch op.Body.Type {
		case xdr.OperationTypeInvokeHostFunction:
			tr.InvokeHostFunctionResult = &xdr.InvokeHostFunctionResult{
				Code:    xdr.InvokeHostFunctionResultCodeInvokeHostFunctionSuccess,
				Success: &xdr.Hash{},
			}
		case xdr.OperationTypeExtendFootprintTtl:
			tr.ExtendFootprintTtlResult = &xdr.ExtendFootprintTtlResult{
				Code: xdr.ExtendFootprintTtlResultCodeExtendFootprintTtlSuccess,
			}
		case xdr.OperationTypeRestoreFootprint:
			tr.RestoreFootprintResult = &xdr.RestoreFootprintResult{
				Code: xdr.RestoreFootprintResultCodeRestoreFootprintSuccess,
			}
		default:
			return nil, fmt.Errorf("%w: operation type %s", ErrUnsupportedTransaction, op.Body.Type)
		}
		results = append(results, xdr.OperationResult{Code: xdr.OperationResultCodeOpInner, Tr: &tr})
	}
	return &results, nil
}

// isSorobanTransaction reports whether the envelope carries a Soroban operation
// (InvokeHostFunction, ExtendFootprintTtl, or RestoreFootprint). A Soroban
// transaction has exactly one operation, so inspecting the first is enough.
func isSorobanTransaction(envelope xdr.TransactionEnvelope) bool {
	switch envelope.Operations()[0].Body.Type {
	case xdr.OperationTypeInvokeHostFunction, xdr.OperationTypeExtendFootprintTtl, xdr.OperationTypeRestoreFootprint:
		return true
	default:
		return false
	}
}

// stateChangesForTransaction runs a synthesized ledger transaction through the
// ingestion pipeline into an in-memory buffer. It uses the same processors real
// ingestion uses, with no persistence, and returns the resulting state changes:
// the core Indexer's (native/SAC tokens, contract deploys, classic effects)
// plus the registered protocol processors' (SEP-41 custom tokens).
func (s *transactionSimulationService) stateChangesForTransaction(ctx context.Context, tx ingest.LedgerTransaction) ([]types.StateChange, error) {
	buffer := indexer.NewIndexerBuffer()
	if _, err := s.ledgerIndexer.ProcessLedgerTransactions(ctx, []ingest.LedgerTransaction{tx}, buffer); err != nil {
		return nil, fmt.Errorf("processing transaction through indexer: %w", err)
	}

	protocolChanges, err := s.protocolStateChanges(ctx, tx, buffer.GetContractEvents(), buffer.GetProtocolContracts())
	if err != nil {
		return nil, err
	}
	stateChanges := append(buffer.GetStateChanges(), s.sacAllowanceStateChanges(tx, buffer.GetContractEvents())...)
	return append(stateChanges, protocolChanges...), nil
}

// sacAllowanceStateChanges builds the allowance rows for approve calls on
// Stellar Asset Contracts, which neither the indexer nor the SEP-41 processor
// produces.
func (s *transactionSimulationService) sacAllowanceStateChanges(tx ingest.LedgerTransaction, contractEvents map[indexer.ContractEventKey][]xdr.ContractEvent) []types.StateChange {
	ledgerSeq := tx.Ledger.LedgerSequence()
	var stateChanges []types.StateChange
	for key, events := range contractEvents {
		txID := toid.New(int32(ledgerSeq), int32(key.TxIdx), 0).ToInt64()
		opID := toid.New(int32(ledgerSeq), int32(key.TxIdx), int32(key.OpIdx+1)).ToInt64()
		builder := processors.NewStateChangeBuilder(ledgerSeq, tx.Ledger.LedgerCloseTime(), txID).WithOperationID(opID)
		stateChanges = append(stateChanges, contracts.SACApproveStateChanges(s.networkPassphrase, events, builder)...)
	}
	return stateChanges
}

// protocolStateChanges runs the registered protocol processors (currently
// SEP-41) over the contract events the pipeline collected, mirroring what live
// ingestion does after the indexer pass, so custom-token previews match
// history. It classifies the emitting contracts with one read-only
// protocol_contracts lookup, overlays the contract-to-wasm bindings the
// simulated transaction itself changed (bufferedContracts, mirroring
// getEffectiveProtocolContracts in live ingestion), and never persists: state
// changes are read from the processors' staged sets instead of a
// PersistHistory call.
//
// Known limitation: classification comes only from committed protocol_wasms
// rows; simulation runs no validators. A wasm WB has never classified is
// silently skipped, the same ingestion-lag caveat as SAC metadata enrichment.
func (s *transactionSimulationService) protocolStateChanges(ctx context.Context, tx ingest.LedgerTransaction, contractEvents map[indexer.ContractEventKey][]xdr.ContractEvent, bufferedContracts map[string]data.ProtocolContracts) ([]types.StateChange, error) {
	if s.models == nil || len(contractEvents) == 0 {
		return nil, nil
	}
	eventContractIDs := distinctEventContractIDs(contractEvents)
	if len(eventContractIDs) == 0 {
		return nil, nil
	}
	committedByProtocol, err := s.models.ProtocolContracts.BatchGetByContractIDs(ctx, s.models.DB, eventContractIDs)
	if err != nil {
		return nil, fmt.Errorf("resolving protocol contracts: %w", err)
	}

	// A binding changed by the simulated transaction itself must shadow the
	// committed row: a contract upgraded away from a protocol emits no rows, and
	// a contract bound to an already-classified wasm emits rows even without a
	// committed protocol_contracts entry. Classification for the buffered wasm
	// hashes comes from committed protocol_wasms.
	var classification map[types.HashBytea]string
	if len(bufferedContracts) > 0 {
		classification, err = s.models.ProtocolWasms.GetClassifiedByHashes(ctx, s.models.DB, distinctWasmHashes(bufferedContracts))
		if err != nil {
			return nil, fmt.Errorf("classifying simulated wasm bindings: %w", err)
		}
	}
	if len(committedByProtocol) == 0 && len(classification) == 0 {
		return nil, nil
	}

	// Fresh processor instances per request: protocol processors fold state
	// across ProcessLedger calls by design, so an instance must never be shared
	// between simulations.
	protocolProcessors, err := BuildProcessors(ProtocolDeps{
		NetworkPassphrase: s.networkPassphrase,
		Models:            s.models,
		RPCService:        s.rpcService,
	}, simulatedProtocolIDs)
	if err != nil {
		return nil, fmt.Errorf("building protocol processors: %w", err)
	}

	var stateChanges []types.StateChange
	for _, protocolProcessor := range protocolProcessors {
		contracts := getEffectiveProtocolContracts(protocolProcessor.ProtocolID(), committedByProtocol[protocolProcessor.ProtocolID()], bufferedContracts, classification)
		if len(contracts) == 0 {
			continue
		}
		input := ProtocolProcessorInput{
			LedgerSequence:    tx.Ledger.LedgerSequence(),
			LedgerCloseTime:   tx.Ledger.LedgerCloseTime(),
			ContractEvents:    contractEvents,
			ProtocolContracts: contracts,
			// History rows only: a preview must never stage balance or
			// allowance current-state updates.
			StagingMode: StagingModeHistory,
		}
		// The lifecycle contract makes the caller reset before folding
		// (ProtocolProcessor.Reset); fresh construction is not a documented
		// reset guarantee for arbitrary registered factories.
		protocolProcessor.Reset()
		if err := protocolProcessor.ProcessLedger(ctx, input); err != nil {
			return nil, fmt.Errorf("running %s protocol processor: %w", protocolProcessor.ProtocolID(), err)
		}
		hiddenTokens := s.hiddenTokens[protocolProcessor.ProtocolID()]
		for _, sc := range protocolProcessor.StagedStateChanges() {
			if _, hidden := hiddenTokens[string(sc.TokenID.AddressBytea)]; sc.TokenID.Valid && hidden {
				continue
			}
			stateChanges = append(stateChanges, sc)
		}
	}
	return stateChanges, nil
}

// distinctWasmHashes returns the deduplicated wasm hashes of the given
// contract bindings.
func distinctWasmHashes(contracts map[string]data.ProtocolContracts) []types.HashBytea {
	seen := make(map[types.HashBytea]struct{}, len(contracts))
	hashes := make([]types.HashBytea, 0, len(contracts))
	for _, contract := range contracts {
		if _, ok := seen[contract.WasmHash]; ok {
			continue
		}
		seen[contract.WasmHash] = struct{}{}
		hashes = append(hashes, contract.WasmHash)
	}
	return hashes
}

// truncationMarker ends a text that truncateText cut short.
const truncationMarker = "... (truncated)"

// truncateText returns s if it fits in maxLen bytes. Otherwise it returns a
// prefix of s, cut on a UTF-8 boundary, followed by truncationMarker, with the
// whole result at most maxLen bytes. A maxLen too small to hold the marker
// gets the prefix alone.
func truncateText(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	marker := truncationMarker
	if maxLen < len(marker) {
		marker = ""
	}
	cut := max(maxLen-len(marker), 0)
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + marker
}

package services

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/stellar/wallet-backend/internal/data"
	"github.com/stellar/wallet-backend/internal/datamigrations"
	"github.com/stellar/wallet-backend/internal/indexer"
)

// ProtocolHistoryMigrationName is the data migration that writes a protocol's history
// rows, for example sep41-history.
func ProtocolHistoryMigrationName(protocolID string) string {
	return strings.ToLower(protocolID) + "-history"
}

// ProtocolCurrentStateMigrationName is the name `data-migrate run` builds a protocol's
// current state under, for example sep41-current-state.
func ProtocolCurrentStateMigrationName(protocolID string) string {
	return strings.ToLower(protocolID) + "-current-state"
}

// protocolHistory is the data migration that writes one protocol's state_changes rows
// for the ledgers below its boundary. Live ingestion writes them from the boundary on.
//
// A ledger's rows come from that ledger's contract events and the protocol's contracts
// alone, so each ledger is written on its own. A written ledger is replaced, not added
// to: Apply deletes the protocol's rows for the ledgers it was given and inserts the
// extracted ones, which makes a second run of the same ledgers leave the same rows.
type protocolHistory struct {
	protocolID string
	factory    func(ProtocolDeps) ProtocolProcessor

	// contracts is the protocol's membership as it is when the process first reads it.
	// Every ledger of the run is read against it. A failed read is not kept, so the
	// retry of the slice reads again.
	contractsMu     sync.Mutex
	contractsLoaded bool
	contracts       []data.ProtocolContracts
}

// protocolContracts returns the protocol's membership, reading it on the first call that
// succeeds.
func (m *protocolHistory) protocolContracts(ctx context.Context, deps datamigrations.Deps) ([]data.ProtocolContracts, error) {
	m.contractsMu.Lock()
	defer m.contractsMu.Unlock()
	if !m.contractsLoaded {
		contracts, err := deps.Models.ProtocolContracts.GetByProtocolID(ctx, deps.Models.DB, m.protocolID)
		if err != nil {
			return nil, fmt.Errorf("loading the contracts of protocol %s: %w", m.protocolID, err)
		}
		m.contracts, m.contractsLoaded = contracts, true
	}
	return m.contracts, nil
}

// protocolHistoryLedger is what Extract returns for one ledger. processor holds the
// ledger's staged rows, or is nil for a ledger without contract events.
type protocolHistoryLedger struct {
	sequence  uint32
	closedAt  time.Time
	processor ProtocolProcessor
}

// enabledProtocolHistories returns the history data migrations of the given protocols
// whose history is turned on: the ones with a boundary ledger.
func enabledProtocolHistories(ctx context.Context, models *data.Models, protocolIDs []string) ([]datamigrations.Migration, error) {
	var enabled []datamigrations.Migration
	for _, protocolID := range protocolIDs {
		name := ProtocolHistoryMigrationName(protocolID)
		row, err := models.DataMigrations.Get(ctx, name)
		if err != nil {
			return nil, fmt.Errorf("reading data migration %s: %w", name, err)
		}
		if row == nil || row.BoundaryLedger == 0 {
			continue
		}
		migration, ok := datamigrations.Find(name)
		if !ok {
			return nil, fmt.Errorf("data migration %s is recorded but not registered", name)
		}
		enabled = append(enabled, migration)
	}
	return enabled, nil
}

func (m *protocolHistory) Name() string { return ProtocolHistoryMigrationName(m.protocolID) }

func (m *protocolHistory) Tables() []string { return []string{"state_changes"} }

// Prepare refuses to start before the protocol's contracts are classified: history
// written against an incomplete membership has no rows for the missing contracts.
func (m *protocolHistory) Prepare(ctx context.Context, deps datamigrations.Deps) error {
	protocols, err := deps.Models.Protocols.GetByIDs(ctx, []string{m.protocolID})
	if err != nil {
		return fmt.Errorf("reading protocol %s: %w", m.protocolID, err)
	}
	if len(protocols) == 0 {
		return fmt.Errorf("protocol %s is not registered: run the schema migrations first", m.protocolID)
	}
	if protocols[0].ClassificationStatus != data.StatusSuccess {
		return fmt.Errorf("the contracts of protocol %s are not classified (status %s): run this migration with --rpc-url set so its contracts can be classified", m.protocolID, protocols[0].ClassificationStatus)
	}
	return nil
}

func (m *protocolHistory) Extract(ctx context.Context, deps datamigrations.Deps, ledger xdr.LedgerCloseMeta) ([]any, error) {
	seq := ledger.LedgerSequence()
	row := protocolHistoryLedger{sequence: seq, closedAt: ledger.ClosedAt()}

	events, err := indexer.ExtractContractEventsForLedger(ledger)
	if err != nil {
		return nil, fmt.Errorf("extracting contract events of ledger %d: %w", seq, err)
	}
	if len(events) == 0 {
		return []any{row}, nil
	}

	contracts, err := m.protocolContracts(ctx, deps)
	if err != nil {
		return nil, err
	}

	// A processor holds staged rows and is not safe to share, so each ledger gets its own.
	row.processor = m.factory(ProtocolDeps{NetworkPassphrase: deps.NetworkPassphrase, Models: deps.Models})
	err = row.processor.ProcessLedger(ctx, ProtocolProcessorInput{
		LedgerSequence:    seq,
		LedgerCloseTime:   ledger.LedgerCloseTime(),
		ContractEvents:    events,
		ProtocolContracts: contracts,
		StagingMode:       StagingModeHistory,
	})
	if err != nil {
		return nil, fmt.Errorf("processing ledger %d for protocol %s: %w", seq, m.protocolID, err)
	}
	return []any{row}, nil
}

func (m *protocolHistory) Apply(ctx context.Context, deps datamigrations.Deps, dbTx pgx.Tx, rows []any) error {
	ledgers := make([]protocolHistoryLedger, len(rows))
	for i, r := range rows {
		ledgers[i] = r.(protocolHistoryLedger) //nolint:errcheck // Extract returns only this type
	}
	// Extract returns one row for every ledger, so the rows name the whole range to replace.
	replace := data.ReplaceableRange{
		FromLedger: ledgers[0].sequence, ToLedger: ledgers[0].sequence,
		FromClosedAt: ledgers[0].closedAt, ToClosedAt: ledgers[0].closedAt,
	}
	var base int64
	for _, l := range ledgers {
		if l.sequence < replace.FromLedger {
			replace.FromLedger, replace.FromClosedAt = l.sequence, l.closedAt
		}
		if l.sequence > replace.ToLedger {
			replace.ToLedger, replace.ToClosedAt = l.sequence, l.closedAt
		}
		if l.processor != nil {
			base = l.processor.StateChangeOrdinalBase()
		}
	}
	if base == 0 {
		base = m.factory(ProtocolDeps{NetworkPassphrase: deps.NetworkPassphrase, Models: deps.Models}).StateChangeOrdinalBase()
	}

	if _, err := deps.Models.StateChanges.DeleteProtocolRows(ctx, dbTx, base, replace); err != nil {
		return fmt.Errorf("deleting the history rows of protocol %s: %w", m.protocolID, err)
	}
	for _, l := range ledgers {
		if l.processor == nil {
			continue
		}
		if err := l.processor.PersistHistory(ctx, dbTx); err != nil {
			return fmt.Errorf("writing the history rows of protocol %s for ledger %d: %w", m.protocolID, l.sequence, err)
		}
	}
	return nil
}

package datamigrations

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/stellar/go-stellar-sdk/toid"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/stellar/wallet-backend/internal/data"
	"github.com/stellar/wallet-backend/internal/indexer"
)

// operationsSuccessful sets operations.successful to false on every operation of a failed
// transaction. Core leaves op_success on an operation of a failed transaction that did not
// fail itself, but rolls back its effects with the rest of the transaction.
type operationsSuccessful struct{}

func (operationsSuccessful) Name() string { return "2026-12-01-operations-successful" }

func (operationsSuccessful) Tables() []string { return []string{"operations"} }

func (operationsSuccessful) Extract(ctx context.Context, deps Deps, ledger xdr.LedgerCloseMeta) ([]any, error) {
	seq := ledger.LedgerSequence()
	txs, err := indexer.GetLedgerTransactions(ctx, deps.NetworkPassphrase, ledger, deps.Pool)
	if err != nil {
		return nil, fmt.Errorf("reading ledger %d transactions: %w", seq, err)
	}
	closedAt := ledger.ClosedAt()
	var rows []any
	for _, tx := range txs {
		if tx.Result.Successful() {
			continue
		}
		// A fee-bump envelope's operations are those of its inner transaction.
		for opIndex := range tx.Envelope.Operations() {
			rows = append(rows, data.OperationRef{
				ID:              toid.New(int32(seq), int32(tx.Index), int32(opIndex+1)).ToInt64(),
				LedgerCreatedAt: closedAt,
			})
		}
	}
	return rows, nil
}

func (operationsSuccessful) Apply(ctx context.Context, deps Deps, dbTx pgx.Tx, rows []any) error {
	refs := make([]data.OperationRef, len(rows))
	for i, r := range rows {
		refs[i] = r.(data.OperationRef) //nolint:errcheck // Extract returns only this type
	}
	if err := deps.Models.Operations.BatchMarkUnsuccessful(ctx, dbTx, refs); err != nil {
		return fmt.Errorf("marking operations unsuccessful: %w", err)
	}
	return nil
}

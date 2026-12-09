// Package data provides data access layer for SAC balance operations.
// This file handles PostgreSQL storage of SAC (Stellar Asset Contract) balances for contract addresses.
package data

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/stellar/wallet-backend/internal/db"
	"github.com/stellar/wallet-backend/internal/indexer/types"
	"github.com/stellar/wallet-backend/internal/metrics"
	"github.com/stellar/wallet-backend/internal/utils"
)

// SACBalance contains SAC (Stellar Asset Contract) balance data for contract addresses.
// Only contract addresses (C...) have SAC balances stored here; G-addresses use trustlines.
// Includes contract metadata from JOIN with contract_tokens table for API responses.
type SACBalance struct {
	AccountID         types.AddressBytea `db:"account_id"`  // Contract address (C...) of the holder
	ContractID        uuid.UUID          `db:"contract_id"` // Deterministic UUID for the SAC contract
	Balance           string             `db:"balance"`     // Balance as string (handles i128 values)
	IsAuthorized      bool               `db:"is_authorized"`
	IsClawbackEnabled bool               `db:"is_clawback_enabled"`
	LedgerNumber      uint32             `db:"last_modified_ledger"`
	// Contract metadata from JOIN with contract_tokens
	TokenID  string `db:"token_id"` // SAC contract address (C...) used as token identifier in API; aliased from ct.contract_id
	Code     string `db:"code"`     // Asset code (e.g., "USDC")
	Issuer   string `db:"issuer"`   // Asset issuer G-address
	Decimals uint32 `db:"decimals"` // Token decimals
}

// SACBalanceModelInterface defines the interface for SAC balance operations.
type SACBalanceModelInterface interface {
	// GetByAccount returns SAC balances for a contract holder ordered by
	// contract_id. Pass nil limit/cursor to fetch all rows, or provide them for
	// keyset pagination so GraphQL can page with stable cursors.
	GetByAccount(ctx context.Context, accountAddress string, limit *int32, cursor *uuid.UUID, sortOrder SortOrder) ([]SACBalance, error)

	// Write operations (for live ingestion)
	BatchUpsert(ctx context.Context, dbTx pgx.Tx, upserts []SACBalance, deletes []SACBalance) error

	// Batch operations (for initial population)
	BatchCopy(ctx context.Context, dbTx pgx.Tx, balances []SACBalance) error
}

// SACBalanceModel implements SACBalanceModelInterface.
type SACBalanceModel struct {
	DB      *pgxpool.Pool
	Metrics *metrics.DBMetrics
}

var _ SACBalanceModelInterface = (*SACBalanceModel)(nil)

// GetByAccount retrieves SAC balances for a contract holder ordered by
// contract_id, JOINed with contract_tokens for code/issuer/decimals. Pass nil
// limit/cursor to fetch all rows; provide them for keyset pagination (the
// cursor is the last seen contract UUID from the previous page).
func (m *SACBalanceModel) GetByAccount(ctx context.Context, accountAddress string, limit *int32, cursor *uuid.UUID, sortOrder SortOrder) ([]SACBalance, error) {
	if accountAddress == "" {
		return nil, fmt.Errorf("empty account address")
	}

	query := `
		SELECT asb.account_id, asb.contract_id, asb.balance::text, asb.is_authorized,
		       asb.is_clawback_enabled, asb.last_modified_ledger,
		       ct.contract_id AS token_id, ct.code, ct.issuer, ct.decimals
		FROM sac_balances asb
		INNER JOIN contract_tokens ct ON ct.id = asb.contract_id
		WHERE asb.account_id = $1`
	args := []interface{}{types.AddressBytea(accountAddress)}
	argIndex := 2

	if cursor != nil {
		// Cursor comparisons implement keyset pagination over the primary key.
		op := ">"
		if sortOrder == DESC {
			op = "<"
		}
		query += fmt.Sprintf(" AND asb.contract_id %s $%d", op, argIndex)
		args = append(args, *cursor)
		argIndex++
	}

	if sortOrder == DESC {
		query += " ORDER BY asb.contract_id DESC"
	} else {
		query += " ORDER BY asb.contract_id ASC"
	}

	if limit != nil {
		query += fmt.Sprintf(" LIMIT $%d", argIndex)
		args = append(args, *limit)
	}

	start := time.Now()
	balances, err := db.QueryMany[SACBalance](ctx, db.QuerierFrom(ctx, m.DB), query, args...)
	duration := time.Since(start).Seconds()
	m.Metrics.QueryDuration.WithLabelValues("GetByAccount", "sac_balances").Observe(duration)
	m.Metrics.QueriesTotal.WithLabelValues("GetByAccount", "sac_balances").Inc()
	if err != nil {
		m.Metrics.QueryErrors.WithLabelValues("GetByAccount", "sac_balances", utils.GetDBErrorType(err)).Inc()
		return nil, fmt.Errorf("querying paginated SAC balances for %s: %w", accountAddress, err)
	}
	return balances, nil
}

// BatchUpsert performs upserts and deletes for SAC balances using UNNEST for efficiency.
// For upserts (ADD/UPDATE): inserts or updates balance with authorization flags. The
// insert arm joins contract_tokens on type='SAC', so a balance is written only when its
// contract is confirmed as a SAC via its instance entry; balance-shaped entries from
// arbitrary contracts are silently dropped. This also keeps every sac_balances row
// backed by a contract_tokens parent, so the deferred fk_contract_token holds at COMMIT.
// For deletes (REMOVE): removes the balance row.
func (m *SACBalanceModel) BatchUpsert(ctx context.Context, dbTx pgx.Tx, upserts []SACBalance, deletes []SACBalance) error {
	if len(upserts) == 0 && len(deletes) == 0 {
		return nil
	}

	start := time.Now()

	if len(upserts) > 0 {
		type upsertRow struct {
			accountID []byte
			bal       SACBalance
		}
		rows := make([]upsertRow, len(upserts))
		for i, bal := range upserts {
			raw, err := bal.AccountID.Value()
			if err != nil {
				return fmt.Errorf("converting account address to bytes for upsert: %w", err)
			}
			rawBytes, ok := raw.([]byte)
			if !ok {
				return fmt.Errorf("converting account address to bytes for upsert: expected []byte, got %T", raw)
			}
			rows[i] = upsertRow{accountID: rawBytes, bal: bal}
		}
		// Upserts arrive in Go map-iteration order; sorting by the PK columns
		// descends the btree and touches heap pages in key order instead of
		// scattering thousands of random probes across the relation.
		slices.SortFunc(rows, func(a, b upsertRow) int {
			if c := bytes.Compare(a.accountID, b.accountID); c != 0 {
				return c
			}
			return bytes.Compare(a.bal.ContractID[:], b.bal.ContractID[:])
		})

		accountIDs := make([][]byte, len(rows))
		contractIDs := make([]uuid.UUID, len(rows))
		balances := make([]string, len(rows))
		isAuthorized := make([]bool, len(rows))
		isClawbackEnabled := make([]bool, len(rows))
		ledgerNumbers := make([]int32, len(rows))
		for i, row := range rows {
			accountIDs[i] = row.accountID
			contractIDs[i] = row.bal.ContractID
			balances[i] = row.bal.Balance
			isAuthorized[i] = row.bal.IsAuthorized
			isClawbackEnabled[i] = row.bal.IsClawbackEnabled
			ledgerNumbers[i] = int32(row.bal.LedgerNumber)
		}

		// The WHERE clause compares only the tracked values, so the update fires
		// only when one of them differs and last_modified_ledger records the last
		// ledger that changed one. Re-observing a balance with identical values writes
		// no new tuple version, no dead tuple and no index
		// churn; PostgreSQL still locks the row.
		const upsertQuery = `
			INSERT INTO sac_balances (
				account_id, contract_id, balance, is_authorized, is_clawback_enabled, last_modified_ledger
			)
			SELECT u.account_id, u.contract_id, u.balance::numeric, u.is_authorized, u.is_clawback_enabled, u.last_modified_ledger
			FROM UNNEST($1::bytea[], $2::uuid[], $3::text[], $4::boolean[], $5::boolean[], $6::int[])
				AS u(account_id, contract_id, balance, is_authorized, is_clawback_enabled, last_modified_ledger)
			JOIN contract_tokens ct ON ct.id = u.contract_id AND ct.type = $7
			ON CONFLICT (account_id, contract_id) DO UPDATE SET
				balance = EXCLUDED.balance,
				is_authorized = EXCLUDED.is_authorized,
				is_clawback_enabled = EXCLUDED.is_clawback_enabled,
				last_modified_ledger = EXCLUDED.last_modified_ledger
			WHERE (sac_balances.balance, sac_balances.is_authorized, sac_balances.is_clawback_enabled)
			      IS DISTINCT FROM
			      (EXCLUDED.balance, EXCLUDED.is_authorized, EXCLUDED.is_clawback_enabled)`

		if _, err := dbTx.Exec(ctx, upsertQuery, accountIDs, contractIDs, balances, isAuthorized, isClawbackEnabled, ledgerNumbers, string(types.ContractTypeSAC)); err != nil {
			m.Metrics.QueryDuration.WithLabelValues("BatchUpsert", "sac_balances").Observe(time.Since(start).Seconds())
			m.Metrics.QueriesTotal.WithLabelValues("BatchUpsert", "sac_balances").Inc()
			m.Metrics.QueryErrors.WithLabelValues("BatchUpsert", "sac_balances", utils.GetDBErrorType(err)).Inc()
			return fmt.Errorf("upserting SAC balances: %w", err)
		}
	}

	if len(deletes) > 0 {
		deleteAccountIDs := make([][]byte, len(deletes))
		deleteContractIDs := make([]uuid.UUID, len(deletes))

		for i, bal := range deletes {
			raw, err := bal.AccountID.Value()
			if err != nil {
				return fmt.Errorf("converting account address to bytes for delete: %w", err)
			}
			rawBytes, ok := raw.([]byte)
			if !ok {
				return fmt.Errorf("converting account address to bytes for delete: expected []byte, got %T", raw)
			}
			deleteAccountIDs[i] = rawBytes
			deleteContractIDs[i] = bal.ContractID
		}

		const deleteQuery = `
			DELETE FROM sac_balances
			WHERE (account_id, contract_id) IN (
				SELECT * FROM UNNEST($1::bytea[], $2::uuid[])
			)`

		if _, err := dbTx.Exec(ctx, deleteQuery, deleteAccountIDs, deleteContractIDs); err != nil {
			m.Metrics.QueryDuration.WithLabelValues("BatchUpsert", "sac_balances").Observe(time.Since(start).Seconds())
			m.Metrics.QueriesTotal.WithLabelValues("BatchUpsert", "sac_balances").Inc()
			m.Metrics.QueryErrors.WithLabelValues("BatchUpsert", "sac_balances", utils.GetDBErrorType(err)).Inc()
			return fmt.Errorf("deleting SAC balances: %w", err)
		}
	}

	m.Metrics.QueryDuration.WithLabelValues("BatchUpsert", "sac_balances").Observe(time.Since(start).Seconds())
	m.Metrics.QueriesTotal.WithLabelValues("BatchUpsert", "sac_balances").Inc()
	return nil
}

// BatchCopy performs bulk insert using COPY protocol for speed during checkpoint population.
func (m *SACBalanceModel) BatchCopy(ctx context.Context, dbTx pgx.Tx, balances []SACBalance) error {
	if len(balances) == 0 {
		return nil
	}

	start := time.Now()

	copyCount, err := dbTx.CopyFrom(
		ctx,
		pgx.Identifier{"sac_balances"},
		[]string{
			"account_id",
			"contract_id",
			"balance",
			"is_authorized",
			"is_clawback_enabled",
			"last_modified_ledger",
		},
		pgx.CopyFromSlice(len(balances), func(i int) ([]any, error) {
			bal := balances[i]
			accountIDBytes, err := bal.AccountID.Value()
			if err != nil {
				return nil, fmt.Errorf("converting account address to bytes: %w", err)
			}
			// CopyFrom uses the binary protocol, which requires a pgtype value for
			// NUMERIC rather than a bare string. Scan also validates the balance is
			// well-formed decimal text, catching malformed decoder output at the
			// write boundary instead of storing it silently.
			var balanceNumeric pgtype.Numeric
			if err := balanceNumeric.Scan(bal.Balance); err != nil {
				return nil, fmt.Errorf("parsing SAC balance %q for account %s: %w", bal.Balance, bal.AccountID, err)
			}
			return []any{
				accountIDBytes,
				bal.ContractID,
				balanceNumeric,
				bal.IsAuthorized,
				bal.IsClawbackEnabled,
				bal.LedgerNumber,
			}, nil
		}),
	)
	if err != nil {
		m.Metrics.QueryDuration.WithLabelValues("BatchCopy", "sac_balances").Observe(time.Since(start).Seconds())
		m.Metrics.QueriesTotal.WithLabelValues("BatchCopy", "sac_balances").Inc()
		m.Metrics.QueryErrors.WithLabelValues("BatchCopy", "sac_balances", utils.GetDBErrorType(err)).Inc()
		return fmt.Errorf("batch inserting SAC balances via COPY: %w", err)
	}

	if int(copyCount) != len(balances) {
		m.Metrics.QueryDuration.WithLabelValues("BatchCopy", "sac_balances").Observe(time.Since(start).Seconds())
		m.Metrics.QueriesTotal.WithLabelValues("BatchCopy", "sac_balances").Inc()
		m.Metrics.QueryErrors.WithLabelValues("BatchCopy", "sac_balances", "row_count_mismatch").Inc()
		return fmt.Errorf("expected %d rows copied, got %d", len(balances), copyCount)
	}

	m.Metrics.QueryDuration.WithLabelValues("BatchCopy", "sac_balances").Observe(time.Since(start).Seconds())
	m.Metrics.QueriesTotal.WithLabelValues("BatchCopy", "sac_balances").Inc()
	return nil
}

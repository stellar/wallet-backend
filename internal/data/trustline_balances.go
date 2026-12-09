// Package data provides data access layer for trustline balance operations.
// This file handles PostgreSQL storage of account trustline balances.
package data

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/stellar/wallet-backend/internal/db"
	"github.com/stellar/wallet-backend/internal/indexer/types"
	"github.com/stellar/wallet-backend/internal/metrics"
	"github.com/stellar/wallet-backend/internal/utils"
)

// TrustlineBalance contains all fields for a trustline including asset metadata from JOIN.
type TrustlineBalance struct {
	AccountID          types.AddressBytea `db:"account_id"`
	AssetID            uuid.UUID          `db:"asset_id"`
	Code               string             `db:"code"`   // Asset code from trustline_assets table
	Issuer             string             `db:"issuer"` // Asset issuer from trustline_assets table
	Balance            int64              `db:"balance"`
	Limit              int64              `db:"trust_limit"`
	BuyingLiabilities  int64              `db:"buying_liabilities"`
	SellingLiabilities int64              `db:"selling_liabilities"`
	Flags              uint32             `db:"flags"`
	LedgerNumber       uint32             `db:"last_modified_ledger"`
}

// TrustlineBalanceModelInterface defines the interface for trustline balance operations.
type TrustlineBalanceModelInterface interface {
	// GetByAccount returns trustlines for an account ordered by asset_id. Pass nil
	// limit/cursor to fetch all rows, or provide them for keyset pagination so the
	// GraphQL balances connection can page without scanning the full account set.
	GetByAccount(ctx context.Context, accountAddress string, limit *int32, cursor *uuid.UUID, sortOrder SortOrder) ([]TrustlineBalance, error)

	// Write operations (for live ingestion)
	BatchUpsert(ctx context.Context, dbTx pgx.Tx, upserts []TrustlineBalance, deletes []TrustlineBalance) error

	// Batch operations (for initial population)
	BatchCopy(ctx context.Context, dbTx pgx.Tx, balances []TrustlineBalance) error
}

// TrustlineBalanceModel implements TrustlineBalanceModelInterface.
type TrustlineBalanceModel struct {
	DB      *pgxpool.Pool
	Metrics *metrics.DBMetrics
}

var _ TrustlineBalanceModelInterface = (*TrustlineBalanceModel)(nil)

// GetByAccount retrieves trustline balances for an account ordered by asset_id.
// Pass nil limit/cursor to fetch all rows; provide them for keyset pagination
// (the cursor is the last seen asset UUID from the previous page).
func (m *TrustlineBalanceModel) GetByAccount(ctx context.Context, accountAddress string, limit *int32, cursor *uuid.UUID, sortOrder SortOrder) ([]TrustlineBalance, error) {
	if accountAddress == "" {
		return nil, fmt.Errorf("empty account address")
	}

	query := `
		SELECT atb.account_id, atb.asset_id, ta.code, ta.issuer,
		       atb.balance, atb.trust_limit, atb.buying_liabilities,
		       atb.selling_liabilities, atb.flags, atb.last_modified_ledger
		FROM trustline_balances atb
		INNER JOIN trustline_assets ta ON ta.id = atb.asset_id
		WHERE atb.account_id = $1`
	args := []interface{}{types.AddressBytea(accountAddress)}
	argIndex := 2

	if cursor != nil {
		// Cursor comparisons mirror keyset pagination semantics:
		// - ASC pages fetch rows greater than the previous row
		// - DESC pages fetch rows less than the previous row
		op := ">"
		if sortOrder == DESC {
			op = "<"
		}
		query += fmt.Sprintf(" AND atb.asset_id %s $%d", op, argIndex)
		args = append(args, *cursor)
		argIndex++
	}

	if sortOrder == DESC {
		query += " ORDER BY atb.asset_id DESC"
	} else {
		query += " ORDER BY atb.asset_id ASC"
	}

	if limit != nil {
		query += fmt.Sprintf(" LIMIT $%d", argIndex)
		args = append(args, *limit)
	}

	start := time.Now()
	balances, err := db.QueryMany[TrustlineBalance](ctx, db.QuerierFrom(ctx, m.DB), query, args...)
	duration := time.Since(start).Seconds()
	m.Metrics.QueryDuration.WithLabelValues("GetByAccount", "trustline_balances").Observe(duration)
	m.Metrics.QueriesTotal.WithLabelValues("GetByAccount", "trustline_balances").Inc()
	if err != nil {
		m.Metrics.QueryErrors.WithLabelValues("GetByAccount", "trustline_balances", utils.GetDBErrorType(err)).Inc()
		return nil, fmt.Errorf("querying paginated trustline balances for %s: %w", accountAddress, err)
	}
	return balances, nil
}

// BatchUpsert performs upserts and deletes using UNNEST for efficiency.
// For upserts (ADD/UPDATE): inserts or updates all trustline fields.
// For deletes (REMOVE): removes the trustline row.
func (m *TrustlineBalanceModel) BatchUpsert(ctx context.Context, dbTx pgx.Tx, upserts []TrustlineBalance, deletes []TrustlineBalance) error {
	if len(upserts) == 0 && len(deletes) == 0 {
		return nil
	}

	start := time.Now()

	if len(upserts) > 0 {
		type upsertRow struct {
			accountID []byte
			tl        TrustlineBalance
		}
		rows := make([]upsertRow, len(upserts))
		for i, tl := range upserts {
			raw, err := tl.AccountID.Value()
			if err != nil {
				return fmt.Errorf("converting account address to bytes for upsert: %w", err)
			}
			rawBytes, ok := raw.([]byte)
			if !ok {
				return fmt.Errorf("converting account address to bytes for upsert: expected []byte, got %T", raw)
			}
			rows[i] = upsertRow{accountID: rawBytes, tl: tl}
		}
		// Upserts arrive in Go map-iteration order; sorting by the PK's
		// leading columns descends the btree and touches heap pages in key
		// order instead of scattering thousands of random probes across the
		// relation.
		slices.SortFunc(rows, func(a, b upsertRow) int {
			if c := bytes.Compare(a.accountID, b.accountID); c != 0 {
				return c
			}
			return bytes.Compare(a.tl.AssetID[:], b.tl.AssetID[:])
		})

		accountIDs := make([][]byte, len(rows))
		assetIDs := make([]uuid.UUID, len(rows))
		balances := make([]int64, len(rows))
		limits := make([]int64, len(rows))
		buyingLiabilities := make([]int64, len(rows))
		sellingLiabilities := make([]int64, len(rows))
		flags := make([]int32, len(rows))
		ledgerNumbers := make([]int64, len(rows))
		for i, row := range rows {
			accountIDs[i] = row.accountID
			assetIDs[i] = row.tl.AssetID
			balances[i] = row.tl.Balance
			limits[i] = row.tl.Limit
			buyingLiabilities[i] = row.tl.BuyingLiabilities
			sellingLiabilities[i] = row.tl.SellingLiabilities
			flags[i] = int32(row.tl.Flags)
			ledgerNumbers[i] = int64(row.tl.LedgerNumber)
		}

		// The WHERE clause compares only the tracked values, so the update fires
		// only when one of them differs and last_modified_ledger records the last
		// ledger that changed one. Re-observing a trustline with identical values
		// writes no new tuple version, no dead tuple and no index
		// churn; PostgreSQL still locks the row.
		const upsertQuery = `
			INSERT INTO trustline_balances (
				account_id, asset_id, balance, trust_limit,
				buying_liabilities, selling_liabilities, flags, last_modified_ledger
			)
			SELECT * FROM UNNEST($1::bytea[], $2::uuid[], $3::bigint[], $4::bigint[], $5::bigint[], $6::bigint[], $7::int[], $8::bigint[])
			ON CONFLICT (account_id, asset_id) DO UPDATE SET
				balance = EXCLUDED.balance,
				trust_limit = EXCLUDED.trust_limit,
				buying_liabilities = EXCLUDED.buying_liabilities,
				selling_liabilities = EXCLUDED.selling_liabilities,
				flags = EXCLUDED.flags,
				last_modified_ledger = EXCLUDED.last_modified_ledger
			WHERE (trustline_balances.balance, trustline_balances.trust_limit, trustline_balances.buying_liabilities,
			       trustline_balances.selling_liabilities, trustline_balances.flags)
			      IS DISTINCT FROM
			      (EXCLUDED.balance, EXCLUDED.trust_limit, EXCLUDED.buying_liabilities,
			       EXCLUDED.selling_liabilities, EXCLUDED.flags)`

		if _, err := dbTx.Exec(ctx, upsertQuery, accountIDs, assetIDs, balances, limits, buyingLiabilities, sellingLiabilities, flags, ledgerNumbers); err != nil {
			m.Metrics.QueryDuration.WithLabelValues("BatchUpsert", "trustline_balances").Observe(time.Since(start).Seconds())
			m.Metrics.QueriesTotal.WithLabelValues("BatchUpsert", "trustline_balances").Inc()
			m.Metrics.QueryErrors.WithLabelValues("BatchUpsert", "trustline_balances", utils.GetDBErrorType(err)).Inc()
			return fmt.Errorf("upserting trustline balances: %w", err)
		}
	}

	if len(deletes) > 0 {
		deleteAccountIDs := make([][]byte, len(deletes))
		deleteAssetIDs := make([]uuid.UUID, len(deletes))

		for i, tl := range deletes {
			raw, err := tl.AccountID.Value()
			if err != nil {
				return fmt.Errorf("converting account address to bytes for delete: %w", err)
			}
			rawBytes, ok := raw.([]byte)
			if !ok {
				return fmt.Errorf("converting account address to bytes for delete: expected []byte, got %T", raw)
			}
			deleteAccountIDs[i] = rawBytes
			deleteAssetIDs[i] = tl.AssetID
		}

		const deleteQuery = `
			DELETE FROM trustline_balances
			WHERE (account_id, asset_id) IN (
				SELECT * FROM UNNEST($1::bytea[], $2::uuid[])
			)`

		if _, err := dbTx.Exec(ctx, deleteQuery, deleteAccountIDs, deleteAssetIDs); err != nil {
			m.Metrics.QueryDuration.WithLabelValues("BatchUpsert", "trustline_balances").Observe(time.Since(start).Seconds())
			m.Metrics.QueriesTotal.WithLabelValues("BatchUpsert", "trustline_balances").Inc()
			m.Metrics.QueryErrors.WithLabelValues("BatchUpsert", "trustline_balances", utils.GetDBErrorType(err)).Inc()
			return fmt.Errorf("deleting trustline balances: %w", err)
		}
	}

	m.Metrics.QueryDuration.WithLabelValues("BatchUpsert", "trustline_balances").Observe(time.Since(start).Seconds())
	m.Metrics.QueriesTotal.WithLabelValues("BatchUpsert", "trustline_balances").Inc()
	return nil
}

// BatchCopy performs bulk insert using COPY protocol for speed.
func (m *TrustlineBalanceModel) BatchCopy(ctx context.Context, dbTx pgx.Tx, balances []TrustlineBalance) error {
	if len(balances) == 0 {
		return nil
	}

	start := time.Now()

	copyCount, err := dbTx.CopyFrom(
		ctx,
		pgx.Identifier{"trustline_balances"},
		[]string{
			"account_id",
			"asset_id",
			"balance",
			"trust_limit",
			"buying_liabilities",
			"selling_liabilities",
			"flags",
			"last_modified_ledger",
		},
		pgx.CopyFromSlice(len(balances), func(i int) ([]any, error) {
			tl := balances[i]
			accountIDBytes, err := tl.AccountID.Value()
			if err != nil {
				return nil, fmt.Errorf("converting account address to bytes: %w", err)
			}
			return []any{
				accountIDBytes,
				tl.AssetID,
				tl.Balance,
				tl.Limit,
				tl.BuyingLiabilities,
				tl.SellingLiabilities,
				tl.Flags,
				tl.LedgerNumber,
			}, nil
		}),
	)
	if err != nil {
		m.Metrics.QueryDuration.WithLabelValues("BatchCopy", "trustline_balances").Observe(time.Since(start).Seconds())
		m.Metrics.QueriesTotal.WithLabelValues("BatchCopy", "trustline_balances").Inc()
		m.Metrics.QueryErrors.WithLabelValues("BatchCopy", "trustline_balances", utils.GetDBErrorType(err)).Inc()
		return fmt.Errorf("batch inserting trustline balances via COPY: %w", err)
	}

	if int(copyCount) != len(balances) {
		m.Metrics.QueryDuration.WithLabelValues("BatchCopy", "trustline_balances").Observe(time.Since(start).Seconds())
		m.Metrics.QueriesTotal.WithLabelValues("BatchCopy", "trustline_balances").Inc()
		m.Metrics.QueryErrors.WithLabelValues("BatchCopy", "trustline_balances", "row_count_mismatch").Inc()
		return fmt.Errorf("expected %d rows copied, got %d", len(balances), copyCount)
	}

	m.Metrics.QueryDuration.WithLabelValues("BatchCopy", "trustline_balances").Observe(time.Since(start).Seconds())
	m.Metrics.QueriesTotal.WithLabelValues("BatchCopy", "trustline_balances").Inc()
	return nil
}

// memo_migration_test.go tests that one `data-migrate run` of
// 2026-11-10-transactions-memo and 2026-12-01-operations-successful restores memos on
// history ingested before the memo columns existed and marks the operations of a failed
// transaction unsuccessful.
package integrationtests

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stellar/go-stellar-sdk/support/log"
	"github.com/stellar/go-stellar-sdk/toid"
	"github.com/stretchr/testify/suite"

	"github.com/stellar/wallet-backend/internal/data"
	"github.com/stellar/wallet-backend/internal/db"
	"github.com/stellar/wallet-backend/internal/integrationtests/infrastructure"
	"github.com/stellar/wallet-backend/pkg/wbclient/types"
)

const (
	memoMigrationName                 = "2026-11-10-transactions-memo"
	operationsSuccessfulMigrationName = "2026-12-01-operations-successful"
)

// MemoMigrationTestSuite rewinds the database to the shape an earlier release left (memo
// columns NULL, the operations of a failed transaction stored as successful, no
// data_migrations rows) and checks the operator sequence: the command refuses until the
// ingester has recorded the migrations, then one run of both fixes every row while live
// ingestion runs.
type MemoMigrationTestSuite struct {
	suite.Suite
	testEnv *infrastructure.TestEnvironment
}

type storedMemo struct {
	MemoType *int16
	Memo     []byte
}

func (s *MemoMigrationTestSuite) TestMemoMigrationRestoresClearedMemos() {
	ctx := context.Background()
	containers := s.testEnv.Containers

	dbURL, err := containers.GetWalletDBConnectionString(ctx)
	s.Require().NoError(err)
	pool, err := db.OpenDBConnectionPool(ctx, dbURL)
	s.Require().NoError(err)
	defer pool.Close()
	migrations := &data.DataMigrationModel{DB: pool}
	migrationNames := []string{memoMigrationName, operationsSuccessfulMigrationName}
	runCommand := "data-migrate run " + memoMigrationName + " " + operationsSuccessfulMigrationName

	// A transaction that fails on chain, ingested before the ingester is stopped. Its
	// first operation is coded op_success.
	failed, err := infrastructure.SubmitFailedTransactionFixture(ctx, s.testEnv)
	s.Require().NoError(err)
	s.Require().NoError(containers.WaitForIngestCatchup(ctx), "ingest did not catch up after the failed transaction")
	failedOpIDs := []int64{
		toid.New(int32(failed.Ledger), int32(failed.ApplicationOrder), 1).ToInt64(),
		toid.New(int32(failed.Ledger), int32(failed.ApplicationOrder), 2).ToInt64(),
	}
	var firstOpCode string
	s.Require().NoError(pool.QueryRow(ctx, `SELECT result_code FROM operations WHERE id = $1`, failedOpIDs[0]).Scan(&firstOpCode),
		"the failed transaction's first operation should be ingested")
	s.Require().Equal("op_success", firstOpCode)

	// Stop ingestion so no ledger lands between the snapshot and the clear. If the
	// test fails before the restart, resume it so later suites still have live ingest.
	s.Require().NoError(containers.StopIngestContainer(ctx))
	restarted := false
	defer func() {
		if !restarted {
			if startErr := containers.StartIngestContainer(ctx); startErr != nil {
				log.Ctx(ctx).Errorf("resuming ingest container after failed memo migration test: %v", startErr)
			}
		}
	}()

	before := s.readMemos(ctx, pool)
	s.Require().NotEmpty(before, "transactions table should hold the ingested fixtures")
	for toID, m := range before {
		s.Require().NotNil(m.MemoType, "transaction %d was ingested without a memo before the clear", toID)
	}

	_, err = pool.Exec(ctx, `UPDATE transactions SET memo_type = NULL, memo = NULL`)
	s.Require().NoError(err, "clearing transaction memos")
	tag, err := pool.Exec(ctx, `UPDATE operations SET successful = true WHERE id = ANY($1)`, failedOpIDs)
	s.Require().NoError(err, "marking the failed transaction's operations successful")
	s.Require().EqualValues(len(failedOpIDs), tag.RowsAffected())
	_, err = pool.Exec(ctx, `DELETE FROM data_migrations WHERE name = ANY($1)`, migrationNames)
	s.Require().NoError(err, "removing the data migration rows")

	paymentUseCase := infrastructure.FindUseCase(s.testEnv.UseCases, "Stellarclassic/paymentOp")
	s.Require().NotNil(paymentUseCase, "paymentOp use case not found")
	paymentHash := paymentUseCase.GetTransactionResult.Hash
	cleared, err := s.testEnv.WBClient.GetTransactionByHash(ctx, paymentHash)
	s.Require().NoError(err)
	s.Require().Nil(cleared.MemoType, "memoType should be null while the migration is pending")
	s.Require().Nil(cleared.Memo, "memo should be null while the migration is pending")

	// Before the ingester has recorded the migrations their boundaries are unknown.
	exitCode, logs, err := containers.RunWalletBackendCommand(ctx, "wallet-backend-data-migrate-unrecorded", runCommand, nil)
	s.Require().NoError(err)
	s.Require().NotZerof(exitCode, "data-migrate run should refuse before the ingester records the migration; logs:\n%s", logs)

	s.Require().NoError(containers.RestartIngestContainer(ctx, nil))
	restarted = true
	s.Require().NoError(containers.WaitForIngestCatchup(ctx), "ingest did not catch up after restart")

	for _, name := range migrationNames {
		row, getErr := migrations.Get(ctx, name)
		s.Require().NoError(getErr)
		s.Require().NotNil(row, "the ingester should record %s at startup", name)
		s.Require().Equal(data.DataMigrationPending, row.Status, name)
		s.Require().Greater(row.BoundaryLedger, uint32(failed.Ledger), "%s should cover the failed transaction's ledger", name)
	}

	exitCode, logs, err = containers.RunWalletBackendCommand(ctx, "wallet-backend-data-migrate", runCommand, nil)
	s.Require().NoError(err)
	s.Require().Zerof(exitCode, "data-migrate run should exit 0 (see `docker logs wallet-backend-data-migrate`); logs:\n%s", logs)

	for _, name := range migrationNames {
		row, getErr := migrations.Get(ctx, name)
		s.Require().NoError(getErr)
		s.Require().Equal(data.DataMigrationDone, row.Status, name)
	}
	for _, id := range failedOpIDs {
		var successful bool
		s.Require().NoError(pool.QueryRow(ctx, `SELECT successful FROM operations WHERE id = $1`, id).Scan(&successful))
		s.Require().Falsef(successful, "operation %d of the failed transaction should be unsuccessful after the migration", id)
	}

	after := s.readMemos(ctx, pool)
	for toID, want := range before {
		got, ok := after[toID]
		s.Require().True(ok, "transaction %d disappeared during the memo migration", toID)
		s.Require().Equal(want, got, "transaction %d memo differs after the migration", toID)
	}

	// The API serves the restored memo again.
	tx, err := s.testEnv.WBClient.GetTransactionByHash(ctx, paymentHash)
	s.Require().NoError(err)
	s.Require().NotNil(tx.MemoType, "memoType should be set after the migration")
	s.Require().Equal(types.MemoTypeText, *tx.MemoType)
	s.Require().NotNil(tx.Memo)
	s.Require().Equal(infrastructure.PaymentOpMemoText, *tx.Memo)
}

// readMemos returns every transactions row's stored memo keyed by to_id.
func (s *MemoMigrationTestSuite) readMemos(ctx context.Context, pool *pgxpool.Pool) map[int64]storedMemo {
	rows, err := pool.Query(ctx, `SELECT to_id, memo_type, memo FROM transactions`)
	s.Require().NoError(err, "querying transaction memos")
	defer rows.Close()

	memos := make(map[int64]storedMemo)
	for rows.Next() {
		var toID int64
		var m storedMemo
		s.Require().NoError(rows.Scan(&toID, &m.MemoType, &m.Memo))
		memos[toID] = m
	}
	s.Require().NoError(rows.Err())
	return memos
}

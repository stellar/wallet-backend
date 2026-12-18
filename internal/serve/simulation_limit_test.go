package serve

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stellar/wallet-backend/internal/data"
	"github.com/stellar/wallet-backend/internal/metrics"
	"github.com/stellar/wallet-backend/internal/services"
)

// countingSimulationService counts the simulations it is asked to run.
type countingSimulationService struct {
	calls atomic.Int64
}

func (s *countingSimulationService) SimulateStateChanges(_ context.Context, _ string) (*services.SimulatedStateChanges, error) {
	s.calls.Add(1)
	return &services.SimulatedStateChanges{LatestLedger: 1}, nil
}

func newSimulationTestHandler(t *testing.T, simulationService services.TransactionSimulationService) http.Handler {
	t.Helper()

	m := metrics.NewMetrics(prometheus.NewRegistry())
	models, err := data.NewModels(complexityTestPool, m.DB)
	require.NoError(t, err)

	return handler(handlerDeps{
		Models:                 models,
		Metrics:                m,
		TrustlineBalanceModel:  models.TrustlineBalance,
		NativeBalanceModel:     models.NativeBalance,
		SACBalanceModel:        models.SACBalance,
		SimulationService:      simulationService,
		GraphQLComplexityLimit: 30_000,
	})
}

func TestGraphQLSimulationLimit(t *testing.T) {
	testCases := []struct {
		name      string
		query     string
		wantCalls int64
		wantError bool
	}{
		{
			name:      "one simulation runs",
			query:     `query { simulateStateChanges(transactionXdr: "AAAA") { latestLedger } }`,
			wantCalls: 1,
		},
		{
			name:      "the same field selected twice is merged and runs once",
			query:     `query { simulateStateChanges(transactionXdr: "AAAA") { latestLedger } ... on Query { simulateStateChanges(transactionXdr: "AAAA") { latestLedger } } }`,
			wantCalls: 1,
		},
		{
			name:      "two aliases are rejected",
			query:     `query { a: simulateStateChanges(transactionXdr: "AAAA") { latestLedger } b: simulateStateChanges(transactionXdr: "AAAA") { latestLedger } }`,
			wantError: true,
		},
		{
			name:      "an alias inside a fragment is counted",
			query:     `query { a: simulateStateChanges(transactionXdr: "AAAA") { latestLedger } ...Extra } fragment Extra on Query { b: simulateStateChanges(transactionXdr: "AAAA") { latestLedger } }`,
			wantError: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			simulationService := &countingSimulationService{}
			h := newSimulationTestHandler(t, simulationService)

			resp := performGraphQLRequest(t, h, tc.query)

			if tc.wantError {
				require.Len(t, resp.Errors, 1)
				assert.Equal(t, "TOO_MANY_SIMULATIONS", resp.Errors[0].Extensions["code"])
				assert.Equal(t, "null", string(resp.Data))
			} else {
				require.Empty(t, resp.Errors)
			}
			assert.Equal(t, tc.wantCalls, simulationService.calls.Load())
		})
	}
}

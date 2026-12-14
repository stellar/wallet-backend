package cmd

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stellar/wallet-backend/internal/data"
)

func TestValidateDataMigrateWorkers(t *testing.T) {
	testCases := []struct {
		name    string
		workers int
		wantErr string
	}{
		{name: "zero", workers: 0, wantErr: "--data-migration-workers must be at least 1, got 0"},
		{name: "one", workers: 1},
		{name: "as_many_as_the_pool_serves", workers: 10},
		{name: "more_than_the_pool_serves", workers: 11, wantErr: "--data-migration-workers must be at most 10: the run's database pool has 12 connections, one per worker plus 2 the run holds, got 11"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := validateDataMigrateWorkers(tc.workers)
			if tc.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			require.EqualError(t, err, tc.wantErr)
		})
	}
}

func TestSplitMigrationNames(t *testing.T) {
	testCases := []struct {
		name             string
		args             []string
		wantWalk         []string
		wantHistory      []string
		wantCurrentState []string
		wantErr          string
	}{
		{
			name:     "a dated migration",
			args:     []string{"2026-11-10-transactions-memo"},
			wantWalk: []string{"2026-11-10-transactions-memo"},
		},
		{
			name:        "a dated migration and a protocol's history share a run",
			args:        []string{"2026-11-10-transactions-memo", "sep41-history"},
			wantWalk:    []string{"2026-11-10-transactions-memo", "sep41-history"},
			wantHistory: []string{"SEP41"},
		},
		{
			name:             "the current state of two protocols shares a run",
			args:             []string{"sep41-current-state", "blend-current-state"},
			wantCurrentState: []string{"SEP41", "BLEND"},
		},
		{
			name:    "a protocol's history and current state are two runs",
			args:    []string{"sep41-history", "sep41-current-state"},
			wantErr: "a protocol's current state runs on its own",
		},
		{
			name:    "an unknown name lists the known ones",
			args:    []string{"sep41"},
			wantErr: `unknown data migration "sep41", known: 2026-11-10-transactions-memo`,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := splitMigrationNames(tc.args)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantWalk, got.walk)
			assert.Equal(t, tc.wantHistory, got.historyProtocols)
			assert.Equal(t, tc.wantCurrentState, got.currentStateProtocols)
		})
	}
}

func TestProtocolsToClassify(t *testing.T) {
	status := map[string]string{
		"BLEND": data.StatusSuccess,
		"SEP41": data.StatusFailed,
		"OTHER": data.StatusNotStarted,
	}
	testCases := []struct {
		name        string
		protocolIDs []string
		redo        bool
		want        []string
	}{
		{name: "a classified protocol is skipped", protocolIDs: []string{"BLEND"}},
		{name: "a redo classifies a classified protocol again", protocolIDs: []string{"BLEND"}, redo: true, want: []string{"BLEND"}},
		{name: "a failed classification runs again", protocolIDs: []string{"SEP41"}, want: []string{"SEP41"}},
		{name: "a protocol not classified yet is classified", protocolIDs: []string{"OTHER"}, want: []string{"OTHER"}},
		{name: "a protocol with no row is classified", protocolIDs: []string{"NEW"}, want: []string{"NEW"}},
		{name: "only the ones not classified, sorted", protocolIDs: []string{"SEP41", "BLEND", "OTHER"}, want: []string{"OTHER", "SEP41"}},
		{name: "a redo classifies every one, sorted", protocolIDs: []string{"SEP41", "BLEND", "OTHER"}, redo: true, want: []string{"BLEND", "OTHER", "SEP41"}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, protocolsToClassify(tc.protocolIDs, status, tc.redo))
		})
	}
}

func TestKnownMigrationNames(t *testing.T) {
	names := knownMigrationNames()
	for _, want := range []string{
		"2026-11-10-transactions-memo", "2026-12-01-operations-successful",
		"blend-history", "sep41-history", "blend-current-state", "sep41-current-state",
	} {
		assert.Contains(t, names, want)
	}
}

func TestCurrentStateStatus(t *testing.T) {
	const run = "data-migrate run sep41-current-state --start-ledger <LEDGER>"
	testCases := []struct {
		status        string
		wantWord      string
		wantLastError string
		wantToRun     string
	}{
		{status: data.StatusNotStarted, wantWord: "off", wantLastError: "-", wantToRun: run},
		{status: "", wantWord: "off", wantLastError: "-", wantToRun: run},
		{
			status: data.StatusInProgress, wantWord: data.DataMigrationInProgress, wantLastError: "-",
			wantToRun: run + " (a run is going, or was killed: this continues it; --redo is refused in this state)",
		},
		{
			status: data.StatusFailed, wantWord: data.DataMigrationInProgress, wantLastError: "the last run stopped before it finished",
			wantToRun: run + " (continues; --redo starts over)",
		},
		{status: data.StatusSuccess, wantWord: data.DataMigrationDone, wantLastError: "-", wantToRun: "-"},
	}
	for _, tc := range testCases {
		t.Run(tc.status, func(t *testing.T) {
			word, lastError, toRun := currentStateStatus(tc.status, "sep41-current-state")
			assert.Equal(t, tc.wantWord, word)
			assert.Equal(t, tc.wantLastError, lastError)
			assert.Equal(t, tc.wantToRun, toRun)
		})
	}
}

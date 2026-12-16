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
			name:     "a release migration",
			args:     []string{"2026-11-10-transactions-memo"},
			wantWalk: []string{"2026-11-10-transactions-memo"},
		},
		{
			name:        "a release migration and a protocol's history share a run",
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

func TestCheckRunNames(t *testing.T) {
	testCases := []struct {
		name              string
		args              []string
		redo              bool
		currentStateFlags []string
		wantErr           string
	}{
		{name: "a release migration", args: []string{"2026-11-10-transactions-memo"}},
		{name: "a redo of a protocol's history", args: []string{"sep41-history"}, redo: true},
		{name: "a redo of a protocol's current state", args: []string{"sep41-current-state"}, redo: true, currentStateFlags: []string{"--start-ledger"}},
		{name: "current-state flags with a current-state name", args: []string{"sep41-current-state"}, currentStateFlags: []string{"--start-ledger", "--window-size"}},
		{
			name:    "an unknown name lists the known ones",
			args:    []string{"sep41"},
			wantErr: `unknown data migration "sep41", known: 2026-11-10-transactions-memo`,
		},
		{name: "a release migration name given twice", args: []string{"2026-11-10-transactions-memo", "2026-11-10-transactions-memo"}, wantErr: `data migration "2026-11-10-transactions-memo" is named twice`},
		{name: "a history name given twice", args: []string{"sep41-history", "sep41-history"}, wantErr: `data migration "sep41-history" is named twice`},
		{name: "a current-state name given twice", args: []string{"sep41-current-state", "sep41-current-state"}, wantErr: `data migration "sep41-current-state" is named twice`},
		{
			name:    "a redo of a release migration",
			args:    []string{"sep41-history", "2026-11-10-transactions-memo"},
			redo:    true,
			wantErr: "data migration 2026-11-10-transactions-memo cannot be redone",
		},
		{name: "both kinds", args: []string{"sep41-history", "blend-current-state"}, wantErr: "a protocol's current state runs on its own"},
		{
			name:              "--start-ledger without a current-state name",
			args:              []string{"sep41-history"},
			currentStateFlags: []string{"--start-ledger"},
			wantErr:           "--start-ledger only applies to <protocol>-current-state names",
		},
		{
			name:              "--window-size without a current-state name",
			args:              []string{"2026-11-10-transactions-memo"},
			currentStateFlags: []string{"--window-size"},
			wantErr:           "--window-size only applies to <protocol>-current-state names",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := checkRunNames(tc.args, tc.redo, tc.currentStateFlags)
			if tc.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

// The run refuses bad names and flags before it opens the database, so a refused run
// classifies nothing and writes nothing. The database URL does not parse: a run that got
// past the checks fails on opening the database.
func TestDataMigrateRun_RefusesBeforeOpeningTheDatabase(t *testing.T) {
	testCases := []struct {
		name    string
		args    []string
		wantErr string
	}{
		{name: "an unknown name", args: []string{"sep41"}, wantErr: `unknown data migration "sep41"`},
		{name: "a name given twice", args: []string{"sep41-current-state", "sep41-current-state", "--start-ledger", "10"}, wantErr: "is named twice"},
		{name: "a redo of a release migration", args: []string{"sep41-history", "2026-11-10-transactions-memo", "--redo"}, wantErr: "cannot be redone"},
		{name: "both kinds", args: []string{"sep41-history", "sep41-current-state"}, wantErr: "a protocol's current state runs on its own"},
		{name: "--start-ledger with a history", args: []string{"sep41-history", "--start-ledger", "10"}, wantErr: "--start-ledger only applies"},
		{name: "--window-size with a history", args: []string{"sep41-history", "--window-size", "100"}, wantErr: "--window-size only applies"},
		{name: "a valid run gets to the database", args: []string{"sep41-history"}, wantErr: "opening database connection"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cmd := (&dataMigrateCmd{}).runCommand()
			cmd.SetArgs(append([]string{"--database-url", "::not-a-url", "--network-passphrase", "test", "--rpc-url", "http://localhost:1"}, tc.args...))
			cmd.SilenceUsage = true
			cmd.SilenceErrors = true

			require.ErrorContains(t, cmd.Execute(), tc.wantErr)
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

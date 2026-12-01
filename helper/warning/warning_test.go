package warning

import (
	"apercu-cli/config"
	"apercu-cli/helper"
	metricshelper "apercu-cli/helper/metrics"
	"apercu-cli/internal/pgcontract"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// roundTrip serializes a warning's state, feeds it back through the
// converter registry (ConvertStatesToWarnings), and returns the
// reconstructed warning. It mirrors what happens when a warning is
// persisted to the state file and read back on the next run.
func roundTrip(t *testing.T, w Warning, prodMetrics *metricshelper.DatabaseMetrics) Warning {
	t.Helper()

	state, err := w.GetStateValues()
	require.NoError(t, err)

	store := WarningStore{
		Warnings: make([]Warning, 0),
		rawStateWarnings: map[string]json.RawMessage{
			w.GetFullCode(): state,
		},
	}

	got := store.PopulateRawStateWarnings(prodMetrics)
	require.Len(t, got, 1, "expected exactly one reconstructed warning")
	return got[0]
}

func assertEquivalent(t *testing.T, want, got Warning) {
	t.Helper()
	require.NotNil(t, got)
	assert.Equal(t, want.GetFullCode(), got.GetFullCode(), "full code mismatch")
	assert.Equal(t, want.GetText(), got.GetText(), "text mismatch")
	assert.Equal(t, want.GetTextLong(), got.GetTextLong(), "long text mismatch")
	assert.Equal(t, want.GetLevel(), got.GetLevel(), "level mismatch")
	assert.Equal(t, want.GetIsIdempotent(), got.GetIsIdempotent(), "idempotency mismatch")
}

func TestConverterRoundTrip(t *testing.T) {
	t.Parallel()

	prodMetrics := metricshelper.DatabaseMetrics{
		DatabaseSize:  0,
		ServerVersion: 0,
		TablesMetrics: map[helper.FullRelationName]metricshelper.TableMetrics{
			helper.FullRelationName{Schema: "public", Table: "orders"}: {RowCount: 1000, TableSize: 5 * 1024 * 1024 * 1024},
		},
	}

	lockWarnings := NewLockWarnings(&pgcontract.QueryEventAnalysis{
		Event:          &pgcontract.QueryEvent{SQL: "CREATE INDEX idx_orders_id ON public.orders (id)"},
		Type:           metricshelper.EventOperationTypeScanUnderLock,
		AffectedTables: []helper.FullRelationName{{Schema: "public", Table: "orders"}},
		Lock:           metricshelper.QueryLockShare,
	}, CodeCreateIndexWithoutConcurrently, &prodMetrics)
	require.Len(t, lockWarnings, 1, "test setup: expected one lock warning")

	cases := []struct {
		name string
		w    Warning
	}{
		{"state_file", NewStateFileWarning("/tmp/state.json")},
		{"explain_path_not_found", NewExplainQueryFileWarning(CodeExplainQueryPathNotFound, "queries/a.sql")},
		{"explain_no_queries", NewExplainQueryFileWarning(CodeExplainQueryNoQueries, "queries/b.sql")},
		{"explain_read_error", NewExplainQueryFileWarning(CodeExplainQueryFailedToReadFile, "queries/c.sql")},
		{"explain_stat_statements_missing", NewExplainQueryProdFetchWarning(CodeExplainQueryStatStatementsMissing, "")},
		{"explain_prod_fetch_failed", NewExplainQueryProdFetchWarning(CodeExplainQueryProdFetchFailed, "")},
		{"plan_ordering_regression", NewExplainPlanOrderingRegressionWarning(WarningLevelMedium, "public.users")},
		{"plan_scan_regression", NewExplainPlanScanRegressionWarning(WarningLevelHigh, "public.users", "Index Scan", "Seq Scan")},
		{"missing_env_var", &MissingEnvVarsWarning{variable: "DATABASE_URL"}},
		{"wal_size", NewWALSizeWarning(2*1024*1024*1024, 1024*1024*1024)},
		{"migration_table_not_found", &MigrationTableNotFound{}},
		{"seed_file_open_err", NewSeedingError(CodeFailedToOpenSeedFile, "seeds/a.sql")},
		{"seed_file_not_found", NewSeedingError(CodeSeedFileNotFound, "seeds/b.sql")},
		{
			"table_rewritten",
			NewRewriteWarning(
				helper.FullRelationName{Schema: "public", Table: "orders"},
				&metricshelper.TableMetrics{RowCount: 1000, TableSize: 5 * 1024 * 1024 * 1024},
			),
		},
		{"lock_create_index_without_concurrently", lockWarnings[0]},
		{"finding_warning", NewFindingWarnings(newTestFinding(pgcontract.LevelMedium, findingOrders), "ALTER TABLE public.orders ...")[0]},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.NotNil(t, tc.w, "test setup: warning constructor returned nil")
			got := roundTrip(t, tc.w, &prodMetrics)
			assertEquivalent(t, tc.w, got)
		})
	}
}

// TestStatePersistenceRoundTrip exercises the full persistence path: a
// warning is stored in DatabaseState.LastWarnings, the State is marshaled
// to JSON (as config.State.Save does), parsed back, and the warning is
// reconstructed. This catches warnings whose GetStateValues produces
// JSON that cannot survive a marshal/unmarshal of the state file.
func TestStatePersistenceRoundTrip(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		w    Warning
	}{
		{"state_file", NewStateFileWarning("/tmp/state.json")},
		{"explain_stat_statements_missing", NewExplainQueryProdFetchWarning(CodeExplainQueryStatStatementsMissing, "")},
		{"migration_table_not_found", &MigrationTableNotFound{}},
		{"wal_size", NewWALSizeWarning(2*1024*1024*1024, 1024*1024*1024)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.NotNil(t, tc.w)

			value, err := tc.w.GetStateValues()
			require.NoError(t, err)

			dbState := config.NewDatabaseState()
			dbState.LastWarnings[tc.w.GetFullCode()] = value
			state := config.NewState()
			state.Databases["db"] = dbState

			// Marshal exactly like config.State.Save.
			data, err := json.Marshal(state)
			require.NoError(t, err, "state with this warning could not be marshaled")

			var parsed config.State
			require.NoError(t, json.Unmarshal(data, &parsed))

			store := WarningStore{
				Warnings:         make([]Warning, 0),
				rawStateWarnings: parsed.Databases["db"].LastWarnings,
			}
			got := store.PopulateRawStateWarnings(nil)
			require.Len(t, got, 1)
			assertEquivalent(t, tc.w, got[0])
		})
	}
}

func TestConvertStatesToWarnings_UnknownCodeSkipped(t *testing.T) {
	t.Parallel()

	states := map[string]json.RawMessage{
		"TOTALLY_UNKNOWN_CODE.key":                  json.RawMessage(`{"path":"x"}`),
		NewStateFileWarning("/tmp/x").GetFullCode(): mustState(t, NewStateFileWarning("/tmp/x")),
	}

	store := WarningStore{
		Warnings:         make([]Warning, 0),
		rawStateWarnings: states,
	}
	got := store.PopulateRawStateWarnings(nil)
	require.Len(t, got, 1)
	assert.Equal(t, CodeStateFileFailedToRead, got[0].GetCode())
}

// newTestLockWarning builds a lock warning on public.orders for the given metrics.
func newTestLockWarning(t *testing.T, prodMetrics *metricshelper.DatabaseMetrics) *LockWarning {
	t.Helper()

	w := NewLockWarnings(&pgcontract.QueryEventAnalysis{
		Event:          &pgcontract.QueryEvent{SQL: "CREATE INDEX idx_orders_id ON public.orders (id)"},
		Type:           metricshelper.EventOperationTypeScanUnderLock,
		AffectedTables: []helper.FullRelationName{{Schema: "public", Table: "orders"}},
		Lock:           metricshelper.QueryLockShare,
	}, CodeCreateIndexWithoutConcurrently, prodMetrics)
	require.Len(t, w, 1)
	return w[0]
}

// A lock warning carries no metrics in its state, they are read back from the run
// that reconstructs it.
func TestLockWarningConverter_UsesCurrentProdMetrics(t *testing.T) {
	t.Parallel()

	table := helper.FullRelationName{Schema: "public", Table: "orders"}
	previousRun := metricshelper.DatabaseMetrics{
		ServerVersion: 15,
		TablesMetrics: map[helper.FullRelationName]metricshelper.TableMetrics{
			table: {RowCount: 10, TableSize: 1024},
		},
	}
	currentRun := metricshelper.DatabaseMetrics{
		ServerVersion: 17,
		TablesMetrics: map[helper.FullRelationName]metricshelper.TableMetrics{
			table: {RowCount: 5000, TableSize: 5 * 1024 * 1024 * 1024, WriteActivity: metricshelper.TableActivityHot},
		},
	}

	got := roundTrip(t, newTestLockWarning(t, &previousRun), &currentRun)

	lock, ok := got.(*LockWarning)
	require.True(t, ok, "expected a *LockWarning")
	assert.Equal(t, currentRun.TablesMetrics[table], lock.tableStats, "table stats must come from the current run")
	assert.Equal(t, currentRun.ServerVersion, lock.pgVersion, "server version must come from the current run")
	assert.Equal(t, table, lock.table)
	assert.Equal(t, CodeCreateIndexWithoutConcurrently, lock.GetCode())
	assert.NotEmpty(t, lock.remediation, "remediation must be restored from the code")
}

// If the table is gone from the prod database the warning no longer applies, it must
// be dropped rather than rebuilt with empty metrics.
func TestLockWarningConverter_TableMissingFromProd(t *testing.T) {
	t.Parallel()

	prodMetrics := metricshelper.DatabaseMetrics{
		ServerVersion: 17,
		TablesMetrics: map[helper.FullRelationName]metricshelper.TableMetrics{
			{Schema: "public", Table: "orders"}: {RowCount: 5000, TableSize: 5 * 1024 * 1024 * 1024},
		},
	}
	w := newTestLockWarning(t, &prodMetrics)

	store := WarningStore{
		Warnings: make([]Warning, 0),
		rawStateWarnings: map[string]json.RawMessage{
			w.GetFullCode(): mustState(t, w),
		},
	}

	// The table is not part of the prod database anymore
	got := store.PopulateRawStateWarnings(&metricshelper.DatabaseMetrics{ServerVersion: 17})
	assert.Empty(t, got, "a lock warning on a table missing from prod must be dropped")
}

func TestWarningStore_AddDedup(t *testing.T) {
	t.Parallel()

	store := NewWarningStore()
	w := NewStateFileWarning("/tmp/x")

	store.AddWarning(w)
	store.AddWarning(w)   // same pointer, must dedup
	store.AddWarning(nil) // must be ignored

	assert.Len(t, store.GetWarningsRaw(), 1)
}

func TestWarningStore_AddDedupByIdentity(t *testing.T) {
	t.Parallel()

	store := NewWarningStore()
	// Two distinct instances representing the same logical warning
	// (same full code). A logical de-duplication should collapse them.
	store.AddWarning(NewStateFileWarning("/tmp/x"))
	store.AddWarning(NewStateFileWarning("/tmp/x"))

	assert.Len(t, store.GetWarningsRaw(), 1,
		"warnings with the same full code should be de-duplicated")
}

func TestReconcile_NilState(t *testing.T) {
	t.Parallel()

	store := NewWarningStore()
	store.AddWarning(NewStateFileWarning("/tmp/x"))

	solved, added := store.ReconcileWarningsWithState(nil, nil)
	assert.Zero(t, solved)
	assert.Zero(t, added)
}

func TestReconcile_NewWarningPersisted(t *testing.T) {
	t.Parallel()

	store := NewWarningStore()
	w := NewStateFileWarning("/tmp/x")
	store.AddWarning(w)

	dbState := config.NewDatabaseState()
	solved, added := store.ReconcileWarningsWithState(&dbState, nil)

	assert.Equal(t, 0, solved)
	assert.Equal(t, 1, added, "a warning absent from last run is new")
	_, ok := dbState.LastWarnings[w.GetFullCode()]
	assert.True(t, ok, "current warning must be persisted to LastWarnings")
}

func TestReconcile_KnownWarningNotCountedNew(t *testing.T) {
	t.Parallel()

	w := NewStateFileWarning("/tmp/x")

	dbState := config.NewDatabaseState()
	dbState.LastWarnings[w.GetFullCode()] = mustState(t, w)

	store := NewWarningStore()
	store.AddWarning(w)

	solved, added := store.ReconcileWarningsWithState(&dbState, nil)
	assert.Equal(t, 0, added, "a warning already in LastWarnings is not new")
	assert.Equal(t, 0, solved)
	_, ok := dbState.LastWarnings[w.GetFullCode()]
	assert.True(t, ok, "warning must still be persisted")
}

func TestReconcile_SolvedNonIdempotent(t *testing.T) {
	t.Parallel()

	// WAL warning is non-idempotent. It was present last run but is gone now.
	prev := NewWALSizeWarning(2*1024*1024*1024, 1024*1024*1024)
	require.NotNil(t, prev)
	require.False(t, prev.GetIsIdempotent())

	dbState := config.NewDatabaseState()
	dbState.LastWarnings[prev.GetFullCode()] = mustState(t, prev)

	store := NewWarningStore() // empty: warning no longer reproduced
	solved, added := store.ReconcileWarningsWithState(&dbState, nil)

	assert.Equal(t, 1, solved, "a disappeared non-idempotent warning is solved")
	assert.Equal(t, 0, added)
	assert.Empty(t, store.GetWarningsRaw(), "solved warning must not be re-added")
	assert.Empty(t, dbState.LastWarnings, "solved warning must not be persisted again")
}

func TestReconcile_IdempotentReAddedWhenAbsent(t *testing.T) {
	t.Parallel()

	// State file warning is idempotent. It was present last run; even if not
	// reproduced this run it should be carried over (re-added & persisted).
	prev := NewStateFileWarning("/tmp/x")
	require.True(t, prev.GetIsIdempotent())

	dbState := config.NewDatabaseState()
	dbState.LastWarnings[prev.GetFullCode()] = mustState(t, prev)

	store := NewWarningStore() // empty this run
	solved, added := store.ReconcileWarningsWithState(&dbState, nil)

	assert.Equal(t, 0, solved)
	assert.Equal(t, 0, added)
	require.Len(t, store.GetWarningsRaw(), 1, "idempotent warning should be carried over")
	_, ok := dbState.LastWarnings[prev.GetFullCode()]
	assert.True(t, ok, "carried-over warning must be persisted")
}

func TestReconcile_IgnoredIdempotentFilteredOut(t *testing.T) {
	t.Parallel()

	w := NewStateFileWarning("/tmp/x")
	require.True(t, w.GetIsIdempotent())

	dbState := config.NewDatabaseState()
	dbState.IgnoredWarnings[w.GetFullCode()] = mustState(t, w)

	store := NewWarningStore()
	store.AddWarning(w)

	solved, added := store.ReconcileWarningsWithState(&dbState, nil)

	assert.Equal(t, 0, added)
	assert.Equal(t, 0, solved)
	assert.Empty(t, store.GetWarningsRaw(), "ignored idempotent warning must be filtered out")
	_, ok := dbState.LastWarnings[w.GetFullCode()]
	assert.False(t, ok, "ignored warning must not be persisted")
}

func TestCollapseLockTimeoutWarnings(t *testing.T) {
	t.Parallel()

	q := &helper.QueryWithAffectedTables{
		Query:          "SQL",
		AffectedTables: make([]helper.FullRelationName, 0),
	}
	lockOrders := NewLockTimeoutWarning(helper.FullRelationName{Schema: "public", Table: "orders"}, q)
	lockUsers := NewLockTimeoutWarning(helper.FullRelationName{Schema: "public", Table: "users"}, q)
	stateFile := NewStateFileWarning("/tmp/x")
	wal := NewWALSizeWarning(2*1024*1024*1024, 1024*1024*1024)

	cases := []struct {
		name             string
		in               []Warning
		wantOther        []Warning
		wantCollapsed    bool
		wantTablesInLock int
	}{
		{
			name: "empty",
		},
		{
			name:      "no lock timeout warning",
			in:        []Warning{stateFile, wal},
			wantOther: []Warning{stateFile, wal},
		},
		{
			name:          "single lock timeout warning is not collapsed",
			in:            []Warning{lockOrders},
			wantCollapsed: false,
			wantOther:     []Warning{lockOrders},
		},
		{
			name:             "several lock timeout warnings collapse into one",
			in:               []Warning{lockOrders, lockUsers},
			wantCollapsed:    true,
			wantTablesInLock: 2,
		},
		{
			name:             "mixed warnings keep the others and collapse the locks",
			in:               []Warning{stateFile, lockOrders, wal, lockUsers},
			wantOther:        []Warning{stateFile, wal},
			wantCollapsed:    true,
			wantTablesInLock: 2,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := collapseLockTimeoutWarnings(tc.in)

			var others []Warning
			var collapsed []*LockTimeoutCollapsed
			for _, w := range got {
				require.NotNil(t, w, "collapse must never emit a nil warning")
				if c, ok := w.(*LockTimeoutCollapsed); ok {
					collapsed = append(collapsed, c)
					continue
				}
				others = append(others, w)
			}

			assert.Equal(t, tc.wantOther, others, "non lock warnings must be preserved in order")

			if !tc.wantCollapsed {
				assert.Empty(t, collapsed, "no collapsed warning expected when there is no lock timeout warning")
				return
			}

			require.Len(t, collapsed, 1, "lock timeout warnings must collapse into exactly one warning")
			assert.Len(t, collapsed[0].tables, tc.wantTablesInLock)

			// The collapsed warning must be usable: rendering it is what the
			// markdown template does, and a nil entry would panic there.
			assert.NotEmpty(t, collapsed[0].GetText())
			assert.Equal(t, string(CodeLockTimeoutNotSet), collapsed[0].GetFullCode())
		})
	}
}

func TestGetWarnings_CollapsesLockTimeouts(t *testing.T) {
	t.Parallel()

	q := &helper.QueryWithAffectedTables{
		Query:          "SQL",
		AffectedTables: make([]helper.FullRelationName, 0),
	}
	store := NewWarningStore()
	store.AddWarning(NewStateFileWarning("/tmp/x"))
	store.AddWarning(NewLockTimeoutWarning(helper.FullRelationName{Schema: "public", Table: "orders"}, q))
	store.AddWarning(NewLockTimeoutWarning(helper.FullRelationName{Schema: "public", Table: "users"}, q))

	assert.Len(t, store.GetWarningsRaw(), 3, "raw warnings must not be collapsed")

	got := store.GetWarnings()
	require.Len(t, got, 2, "the two lock timeout warnings must collapse into one")
	assert.Equal(t, CodeStateFileFailedToRead, got[0].GetCode())
	assert.IsType(t, &LockTimeoutCollapsed{}, got[1])
}

func mustState(t *testing.T, w Warning) json.RawMessage {
	t.Helper()
	v, err := w.GetStateValues()
	require.NoError(t, err)
	return v
}

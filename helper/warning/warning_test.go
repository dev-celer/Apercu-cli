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

// roundTrip serializes a warning's state and rebuilds it through the converter registry, as when a warning is
// persisted to the state file and read back on the next run.
func roundTrip(t *testing.T, w Warning, prodMetrics *metricshelper.DatabaseMetrics) Warning {
	t.Helper()
	got := rebuildWarning(w.GetFullCode(), mustState(t, w), prodMetrics)
	require.NotNil(t, got, "expected a reconstructed warning")
	return got
}

func assertEquivalent(t *testing.T, want, got Warning) {
	t.Helper()
	require.NotNil(t, got)
	assert.Equal(t, want.GetFullCode(), got.GetFullCode(), "full code mismatch")
	assert.Equal(t, want.GetText(), got.GetText(), "text mismatch")
	assert.Equal(t, want.GetTextLong(), got.GetTextLong(), "long text mismatch")
	assert.Equal(t, want.GetLevel(), got.GetLevel(), "level mismatch")
	assert.Equal(t, want.GetIsIdempotent(), got.GetIsIdempotent(), "idempotency mismatch")
	assert.Equal(t, want.GetQuery(), got.GetQuery(), "query mismatch")
	if wantLinked, ok := want.(ExplainLinked); ok {
		gotLinked, ok := got.(ExplainLinked)
		require.True(t, ok, "explain link lost")
		wantSource, wantQuery := wantLinked.GetExplainQuery()
		gotSource, gotQuery := gotLinked.GetExplainQuery()
		assert.Equal(t, wantSource, gotSource, "explain source mismatch")
		assert.Equal(t, wantQuery, gotQuery, "explained query mismatch")
	}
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
		{"plan_ordering_regression", NewExplainPlanOrderingRegressionWarning(WarningLevelMedium, "public.users", "queries/a.sql", "SELECT 1")},
		{"plan_scan_regression", NewExplainPlanScanRegressionWarning(WarningLevelHigh, "public.users", "Index Scan", "Seq Scan", "queries/a.sql", "SELECT 1")},
		{"query_bricked", NewExplainQueryBrickedWarning("queries/a.sql", "SELECT email FROM users", `column "email" does not exist`)},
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

			got := rebuildWarning(tc.w.GetFullCode(), parsed.Databases["db"].LastWarnings[tc.w.GetFullCode()], nil)
			assertEquivalent(t, tc.w, got)
		})
	}
}

func TestRebuildWarning_UnknownCodeSkipped(t *testing.T) {
	t.Parallel()

	assert.Nil(t, rebuildWarning("TOTALLY_UNKNOWN_CODE.key", json.RawMessage(`{"path":"x"}`), nil))
}

func TestWarningStore_AddIgnoresNil(t *testing.T) {
	t.Parallel()

	store := NewWarningStore()
	store.AddWarning(NewStateFileWarning("/tmp/x"))
	store.AddWarning(nil) // must be ignored

	assert.Len(t, store.GetWarningsRaw(), 1)
}

func TestWarningStore_AddMergesSameFullCode(t *testing.T) {
	t.Parallel()

	// The same relation can be warned on by several statements, e.g. a V-08 raised again at a higher level.
	low := ordersWarning(pgcontract.LevelLow, "first")
	high := ordersWarning(pgcontract.LevelHigh, "second")
	other := NewStateFileWarning("/tmp/x")

	store := NewWarningStore()
	store.AddWarning(low)
	store.AddWarning(other)
	store.AddWarning(high)                                         // higher level replaces it in place
	store.AddWarning(ordersWarning(pgcontract.LevelHigh, "third")) // same level keeps the first
	store.AddWarning(low)                                          // lower level is dropped

	assert.Equal(t, []Warning{high, other}, store.GetWarningsRaw())
}

func TestReconcile_NewWarning(t *testing.T) {
	t.Parallel()

	w := NewStateFileWarning("/tmp/x")
	store := NewWarningStore()
	store.AddWarning(w)

	dbState := config.NewDatabaseState()
	b := store.ReconcileWarningsWithState(&dbState, nil, nil)

	assert.Equal(t, Warnings{w}, b.New, "a warning absent from last run is new")
	assert.Empty(t, b.Open)
	assert.Contains(t, dbState.LastWarnings, w.GetFullCode(), "current warning must be persisted to LastWarnings")
}

func TestReconcile_OpenWhenReproduced(t *testing.T) {
	t.Parallel()

	w := NewStateFileWarning("/tmp/x")
	dbState := config.NewDatabaseState()
	dbState.LastWarnings[w.GetFullCode()] = mustState(t, w)

	store := NewWarningStore()
	store.AddWarning(w)
	b := store.ReconcileWarningsWithState(&dbState, nil, nil)

	assert.Empty(t, b.New, "a warning already in LastWarnings is not new")
	assert.Equal(t, Warnings{w}, b.Open)
	assert.Empty(t, b.Carried, "a reproduced warning is not carried over")
	assert.Contains(t, dbState.LastWarnings, w.GetFullCode(), "warning must still be persisted")
}

func TestReconcile_OpenWhenCarriedOver(t *testing.T) {
	t.Parallel()

	// WAL warning is non-idempotent. It came from a migration that ran on an
	// earlier run and is not run again, so its absence doesn't mean it's fixed.
	prev := NewWALSizeWarning(2*1024*1024*1024, 1024*1024*1024)
	require.NotNil(t, prev)
	require.False(t, prev.GetIsIdempotent())

	dbState := config.NewDatabaseState()
	dbState.LastWarnings[prev.GetFullCode()] = mustState(t, prev)

	store := NewWarningStore() // empty: warning not reproduced this run
	b := store.ReconcileWarningsWithState(&dbState, nil, nil)

	assert.Empty(t, b.Fixed, "a non-idempotent warning is not fixed by its absence")
	assert.Empty(t, b.New, "a carried-over warning is not new")
	assert.Equal(t, []string{prev.GetFullCode()}, fullCodes(b.Open))
	assert.Equal(t, map[string]bool{prev.GetFullCode(): true}, b.Carried)
	require.Len(t, store.GetWarningsRaw(), 1, "a carried-over warning is reported")
	assert.Contains(t, dbState.LastWarnings, prev.GetFullCode(), "carried-over warning must be persisted")
}

func TestReconcile_FixedWhenIdempotentGone(t *testing.T) {
	t.Parallel()

	// State file warning is idempotent: it is raised on every run while its
	// cause is there. Present last run, gone now, so it is fixed.
	prev := NewStateFileWarning("/tmp/x")
	require.True(t, prev.GetIsIdempotent())

	dbState := config.NewDatabaseState()
	dbState.LastWarnings[prev.GetFullCode()] = mustState(t, prev)

	store := NewWarningStore() // empty this run
	b := store.ReconcileWarningsWithState(&dbState, nil, nil)

	assert.Equal(t, []string{prev.GetFullCode()}, fullCodes(b.Fixed))
	assert.Empty(t, b.Open)
	assert.Empty(t, store.GetWarningsRaw(), "fixed warning must not be reported")
	assert.Empty(t, dbState.LastWarnings, "fixed warning must not be persisted again")
}

func TestReconcile_IgnoredWhenReproduced(t *testing.T) {
	t.Parallel()

	w := NewStateFileWarning("/tmp/x")
	require.True(t, w.GetIsIdempotent())

	dbState := config.NewDatabaseState()
	dbState.IgnoredWarnings[w.GetFullCode()] = mustState(t, w)

	store := NewWarningStore()
	store.AddWarning(w)
	b := store.ReconcileWarningsWithState(&dbState, nil, nil)

	assert.Empty(t, b.New)
	assert.Equal(t, IgnoredWarnings{{Warning: w, Source: IgnoredOnPR}}, b.Ignored)
	assert.Empty(t, store.GetWarningsRaw(), "ignored warning must not be reported")
	assert.Empty(t, dbState.LastWarnings, "ignored warning must not be persisted")
	assert.Empty(t, dbState.IgnoredLastWarnings, "an idempotent warning comes back by itself, it is not parked")
}

func TestReconcile_IgnoredCarriedOverIsParked(t *testing.T) {
	t.Parallel()

	prev := NewWALSizeWarning(2*1024*1024*1024, 1024*1024*1024)
	require.NotNil(t, prev)
	require.False(t, prev.GetIsIdempotent())

	dbState := config.NewDatabaseState()
	dbState.IgnoredWarnings[prev.GetFullCode()] = mustState(t, prev)
	dbState.LastWarnings[prev.GetFullCode()] = mustState(t, prev)

	store := NewWarningStore() // not reproduced: it would otherwise be carried over
	b := store.ReconcileWarningsWithState(&dbState, nil, nil)

	assert.Equal(t, map[string]IgnoreSource{prev.GetFullCode(): IgnoredOnPR}, ignoredSources(b.Ignored))
	assert.Empty(t, b.Fixed, "an ignored warning is not fixed")
	assert.Empty(t, b.Open)
	assert.Empty(t, store.GetWarningsRaw(), "ignored warning must not be carried over")
	assert.Empty(t, dbState.LastWarnings, "ignored warning must not be persisted")
	assert.Contains(t, dbState.IgnoredLastWarnings, prev.GetFullCode(), "ignored carried-over warning must be parked")
}

func TestReconcile_IgnoredReproducedNonIdempotentIsParked(t *testing.T) {
	t.Parallel()

	w := ordersWarning(pgcontract.LevelHigh, "q")
	dbState := config.NewDatabaseState()
	dbState.IgnoredWarnings[w.GetFullCode()] = mustState(t, w)

	store := NewWarningStore()
	store.AddWarning(w)
	b := store.ReconcileWarningsWithState(&dbState, nil, nil)

	assert.Equal(t, IgnoredWarnings{{Warning: w, Source: IgnoredOnPR}}, b.Ignored)
	assert.Equal(t, mustState(t, w), dbState.IgnoredLastWarnings[w.GetFullCode()],
		"a non-idempotent warning is never reproduced again, so it is parked")
}

func TestReconcile_IgnoredRebuiltFromIgnoredWarnings(t *testing.T) {
	t.Parallel()

	// Ignored, cause gone: neither reproduced nor reported last run, still listed so it can be un-ignored
	w := NewStateFileWarning("/tmp/x")
	dbState := config.NewDatabaseState()
	dbState.IgnoredWarnings[w.GetFullCode()] = mustState(t, w)
	dbState.IgnoredWarnings["TOTALLY_UNKNOWN_CODE.key"] = json.RawMessage(`{"path":"x"}`)

	store := NewWarningStore()
	b := store.ReconcileWarningsWithState(&dbState, nil, nil)

	require.Len(t, b.Ignored, 1, "an unregistered code can't be rebuilt and is skipped")
	assertEquivalent(t, w, b.Ignored[0].Warning)
	assert.Equal(t, IgnoredOnPR, b.Ignored[0].Source)
}

func TestReconcile_UnignoredCarriedOverComesBackOpen(t *testing.T) {
	t.Parallel()

	prev := ordersWarning(pgcontract.LevelHigh, "q")
	dbState := config.NewDatabaseState()
	dbState.LastWarnings[prev.GetFullCode()] = mustState(t, prev)

	// Ignored: parked
	dbState.IgnoredWarnings[prev.GetFullCode()] = mustState(t, prev)
	NewWarningStore().ReconcileWarningsWithState(&dbState, nil, nil)
	require.Contains(t, dbState.IgnoredLastWarnings, prev.GetFullCode())
	require.Empty(t, dbState.LastWarnings)

	// Still ignored: stays parked
	b := NewWarningStore().ReconcileWarningsWithState(&dbState, nil, nil)
	assert.Equal(t, map[string]IgnoreSource{prev.GetFullCode(): IgnoredOnPR}, ignoredSources(b.Ignored))
	require.Contains(t, dbState.IgnoredLastWarnings, prev.GetFullCode())

	// Un-ignored: restored as still open
	delete(dbState.IgnoredWarnings, prev.GetFullCode())
	store := NewWarningStore()
	b = store.ReconcileWarningsWithState(&dbState, nil, nil)

	assert.Equal(t, []string{prev.GetFullCode()}, fullCodes(b.Open))
	assert.Equal(t, map[string]bool{prev.GetFullCode(): true}, b.Carried, "a restored warning is carried over")
	assert.Empty(t, b.New)
	assert.Empty(t, b.Ignored)
	assert.Len(t, store.GetWarningsRaw(), 1)
	assert.Contains(t, dbState.LastWarnings, prev.GetFullCode())
	assert.Empty(t, dbState.IgnoredLastWarnings)
}

func TestReconcile_UnignoredIdempotentComesBackNew(t *testing.T) {
	t.Parallel()

	w := NewStateFileWarning("/tmp/x")
	dbState := config.NewDatabaseState()
	dbState.IgnoredWarnings[w.GetFullCode()] = mustState(t, w)

	store := NewWarningStore()
	store.AddWarning(w)
	store.ReconcileWarningsWithState(&dbState, nil, nil)

	// Un-ignored, reproduced by the next run
	delete(dbState.IgnoredWarnings, w.GetFullCode())
	store = NewWarningStore()
	store.AddWarning(w)
	b := store.ReconcileWarningsWithState(&dbState, nil, nil)

	assert.Equal(t, Warnings{w}, b.New)
	assert.Empty(t, b.Ignored)
}

func TestReconcile_StateWithoutMaps(t *testing.T) {
	t.Parallel()

	// A state file from an older version, or reset's empty state, has nil maps
	w := ordersWarning(pgcontract.LevelHigh, "q")
	var dbState config.DatabaseState

	store := NewWarningStore()
	store.AddWarning(w)
	b := store.ReconcileWarningsWithState(&dbState, nil, nil)

	assert.Equal(t, Warnings{w}, b.New)
	assert.Contains(t, dbState.LastWarnings, w.GetFullCode())
	assert.NotNil(t, dbState.IgnoredLastWarnings)
}

func TestReconcile_ConfigIgnoredWhenReproduced(t *testing.T) {
	t.Parallel()

	w := ordersWarning(pgcontract.LevelHigh, "q")
	dbState := config.NewDatabaseState()

	store := NewWarningStore()
	store.AddWarning(w)
	b := store.ReconcileWarningsWithState(&dbState, mustIgnoreList(t, string(testFindingCode)), nil)

	assert.Empty(t, b.New)
	assert.Equal(t, IgnoredWarnings{{Warning: w, Source: IgnoredInConfig}}, b.Ignored)
	assert.Empty(t, store.GetWarningsRaw(), "a warning ignored in the config is not reported")
	assert.Contains(t, dbState.LastWarnings, w.GetFullCode(), "a warning ignored in the config stays in last_warnings")
	assert.Empty(t, dbState.IgnoredLastWarnings, "a warning ignored in the config is not parked")
}

func TestReconcile_ConfigIgnoredCarriedOverComesBackOpen(t *testing.T) {
	t.Parallel()

	prev := ordersWarning(pgcontract.LevelHigh, "q")
	dbState := config.NewDatabaseState()
	dbState.LastWarnings[prev.GetFullCode()] = mustState(t, prev)

	// Ignored in the config: kept in last_warnings
	b := NewWarningStore().ReconcileWarningsWithState(&dbState, mustIgnoreList(t, prev.GetFullCode()), nil)
	assert.Equal(t, map[string]IgnoreSource{prev.GetFullCode(): IgnoredInConfig}, ignoredSources(b.Ignored))
	assert.Empty(t, b.Open)
	require.Contains(t, dbState.LastWarnings, prev.GetFullCode())

	// Entry removed: open again
	store := NewWarningStore()
	b = store.ReconcileWarningsWithState(&dbState, nil, nil)
	assert.Equal(t, []string{prev.GetFullCode()}, fullCodes(b.Open))
	assert.Empty(t, b.Ignored)
	assert.Len(t, store.GetWarningsRaw(), 1)
}

func TestReconcile_ConfigIgnoredIdempotentGoneIsFixed(t *testing.T) {
	t.Parallel()

	prev := NewStateFileWarning("/tmp/x")
	dbState := config.NewDatabaseState()
	dbState.LastWarnings[prev.GetFullCode()] = mustState(t, prev)

	b := NewWarningStore().ReconcileWarningsWithState(&dbState, mustIgnoreList(t, string(CodeStateFileFailedToRead)), nil)

	assert.Equal(t, []string{prev.GetFullCode()}, fullCodes(b.Fixed), "only an ignore on the PR keeps a gone idempotent warning out of fixed")
	assert.Empty(t, b.Ignored)
	assert.Empty(t, dbState.LastWarnings)
}

func TestReconcile_IgnoredOnPRAndInConfigListedOnce(t *testing.T) {
	t.Parallel()

	w := ordersWarning(pgcontract.LevelHigh, "q")
	dbState := config.NewDatabaseState()
	dbState.IgnoredWarnings[w.GetFullCode()] = mustState(t, w)

	store := NewWarningStore()
	store.AddWarning(w)
	b := store.ReconcileWarningsWithState(&dbState, mustIgnoreList(t, string(testFindingCode)), nil)

	assert.Equal(t, IgnoredWarnings{{Warning: w, Source: IgnoredInConfig}}, b.Ignored)
	assert.Contains(t, dbState.IgnoredLastWarnings, w.GetFullCode(), "the ignore on the PR decides the state: parked")
	assert.Empty(t, dbState.LastWarnings)
}

func TestReconcile_UnignoredOnPRStillIgnoredInConfig(t *testing.T) {
	t.Parallel()

	// Parked by an ignore on the PR, now unticked
	prev := ordersWarning(pgcontract.LevelHigh, "q")
	dbState := config.NewDatabaseState()
	dbState.IgnoredLastWarnings[prev.GetFullCode()] = mustState(t, prev)

	store := NewWarningStore()
	b := store.ReconcileWarningsWithState(&dbState, mustIgnoreList(t, prev.GetFullCode()), nil)

	assert.Equal(t, map[string]IgnoreSource{prev.GetFullCode(): IgnoredInConfig}, ignoredSources(b.Ignored))
	assert.Empty(t, store.GetWarningsRaw())
	assert.Contains(t, dbState.LastWarnings, prev.GetFullCode(), "restored to last_warnings")
	assert.Empty(t, dbState.IgnoredLastWarnings)
}

func TestReconcileFailedRun_IdempotentNotReproducedStaysOpen(t *testing.T) {
	t.Parallel()

	// The step that raises it may not have run
	prev := NewStateFileWarning("/tmp/x")
	dbState := config.NewDatabaseState()
	dbState.LastWarnings[prev.GetFullCode()] = mustState(t, prev)

	store := NewWarningStore()
	b := store.ReconcileFailedRun(&dbState, nil, nil)

	assert.Empty(t, b.Fixed)
	assert.Equal(t, []string{prev.GetFullCode()}, fullCodes(b.Open))
	assert.Len(t, store.GetWarningsRaw(), 1, "still reported")
}

func TestReconcileFailedRun_BucketsWithoutTouchingState(t *testing.T) {
	t.Parallel()

	added := &MissingEnvVarsWarning{variable: "NEW"}
	configIgnored := NewFindingWarnings(newTestFinding(pgcontract.LevelHigh, findingUsers), "q")[0]
	idempotent := NewStateFileWarning("/tmp/x")
	ignoredCarried := ordersWarning(pgcontract.LevelHigh, "q")
	unparked := NewWALSizeWarning(2*1024*1024*1024, 1024*1024*1024)

	dbState := config.NewDatabaseState()
	dbState.LastWarnings[idempotent.GetFullCode()] = mustState(t, idempotent)
	dbState.LastWarnings[ignoredCarried.GetFullCode()] = mustState(t, ignoredCarried) // a full reconcile would park it
	dbState.IgnoredWarnings[ignoredCarried.GetFullCode()] = mustState(t, ignoredCarried)
	dbState.IgnoredLastWarnings[unparked.GetFullCode()] = mustState(t, unparked) // a full reconcile would restore it
	before, err := json.Marshal(dbState)
	require.NoError(t, err)

	store := NewWarningStore()
	store.AddWarnings([]Warning{added, configIgnored})
	b := store.ReconcileFailedRun(&dbState, mustIgnoreList(t, configIgnored.GetFullCode()), nil)

	assert.Equal(t, []string{added.GetFullCode()}, fullCodes(b.New))
	assert.ElementsMatch(t, []string{idempotent.GetFullCode(), unparked.GetFullCode()}, fullCodes(b.Open))
	assert.Empty(t, b.Fixed)
	assert.Equal(t, map[string]IgnoreSource{
		ignoredCarried.GetFullCode(): IgnoredOnPR,
		configIgnored.GetFullCode():  IgnoredInConfig,
	}, ignoredSources(b.Ignored))
	assert.Len(t, store.GetWarningsRaw(), 3, "new and open are reported")

	after, err := json.Marshal(dbState)
	require.NoError(t, err)
	assert.JSONEq(t, string(before), string(after), "a failed run leaves the state untouched")
}

func ordersWarning(level pgcontract.Level, sql string) Warning {
	return NewFindingWarnings(newTestFinding(level, findingOrders), sql)[0]
}

func fullCodes(ws Warnings) []string {
	out := make([]string, len(ws))
	for i, w := range ws {
		out[i] = w.GetFullCode()
	}
	return out
}

// ignoredSources maps the ignored warnings' full codes to where they were ignored.
func ignoredSources(ws IgnoredWarnings) map[string]IgnoreSource {
	out := make(map[string]IgnoreSource, len(ws))
	for _, iw := range ws {
		out[iw.Warning.GetFullCode()] = iw.Source
	}
	return out
}

func mustState(t *testing.T, w Warning) json.RawMessage {
	t.Helper()
	v, err := w.GetStateValues()
	require.NoError(t, err)
	return v
}

func TestExplainRegressionWarnings_PayloadWithoutLink(t *testing.T) {
	t.Parallel()

	// Payloads stored before regressions were linked to their query
	cases := []struct {
		fullCode string
		payload  string
	}{
		{"EXPL_QUERY_PLAN_SCAN_REGR.public.users", `{"level":3,"key":"public.users","before":"Index Scan","after":"Seq Scan"}`},
		{"EXPL_QUERY_PLAN_ORDER_REGR.users.created_at", `{"level":2,"key":"users.created_at"}`},
	}

	for _, tc := range cases {
		t.Run(tc.fullCode, func(t *testing.T) {
			t.Parallel()

			got := rebuildWarning(tc.fullCode, json.RawMessage(tc.payload), nil)
			require.NotNil(t, got)
			assert.Equal(t, tc.fullCode, got.GetFullCode())
			source, query := got.(ExplainLinked).GetExplainQuery()
			assert.Empty(t, source)
			assert.Empty(t, query)
		})
	}
}

func TestExplainQueryBricked_FullCode(t *testing.T) {
	t.Parallel()

	w := NewExplainQueryBrickedWarning("queries/users.sql", "SELECT email FROM users", "boom")
	assert.Regexp(t, `^EXPL_QUERY_BRICKED\.queries_users\.sql\.[0-9a-f]{8}$`, w.GetFullCode())
	assert.Equal(t, CodeExplainQueryBricked, codeOf(w.GetFullCode()))

	sameQuery := NewExplainQueryBrickedWarning("queries/users.sql", "SELECT  email\n\tFROM users ", "other error")
	assert.Equal(t, w.GetFullCode(), sameQuery.GetFullCode(), "whitespace and error text must not change the code")

	otherQuery := NewExplainQueryBrickedWarning("queries/users.sql", "SELECT name FROM users", "boom")
	assert.NotEqual(t, w.GetFullCode(), otherQuery.GetFullCode(), "two queries of one file get two codes")

	otherSource := NewExplainQueryBrickedWarning("pg_stat_statements", "SELECT email FROM users", "boom")
	assert.NotEqual(t, w.GetFullCode(), otherSource.GetFullCode())

	assert.Equal(t, WarningLevelMedium, w.GetLevel())
	assert.True(t, w.GetIsIdempotent())
	assert.Equal(t, "Query fails after the migration: boom", w.GetText())
}

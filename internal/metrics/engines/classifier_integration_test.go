//go:build integration

package engines

import (
	"apercu-cli/config"
	"apercu-cli/helper/warning"
	"apercu-cli/internal/pgclassify/classifytest"
	"apercu-cli/internal/pgcontract"
	"apercu-cli/output"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// proxyLogs renders the statements as the proxy logs them, one cycle per statement.
func proxyLogs(t *testing.T, statements ...string) string {
	t.Helper()
	var logs strings.Builder
	for i, statement := range statements {
		line, err := json.Marshal(pgcontract.QueryEvent{SQL: statement, Cycle: i + 1})
		require.NoError(t, err)
		logs.Write(line)
		logs.WriteString("\n")
	}
	return logs.String()
}

// The engine captures the database before the migration and turns the graded findings into warnings.
func TestClassifierEngine_WarnsOnBlockingStatements(t *testing.T) {
	db := classifytest.StartPostgres(t, 17)
	_, err := db.Exec(`CREATE TABLE public.orders (id bigint PRIMARY KEY, total int)`)
	require.NoError(t, err)

	large, hot := pgcontract.WorkloadLarge, pgcontract.TrafficHot
	dbConfig := &config.Database{Grading: &config.DatabaseGrading{
		Relations: map[string]config.GradingRelationPin{"public.orders": {Workload: &large, Traffic: &hot}},
	}}
	store := warning.NewWarningStore()
	engine, err := NewClassifierEngine(db, db, dbConfig, store)
	require.NoError(t, err)

	require.NoError(t, engine.CollectPreMigrationMetrics())

	migration := []string{
		"CREATE INDEX orders_total_idx ON public.orders (total)",
		"CREATE TABLE public.audit (id bigint)",
	}
	for _, statement := range migration {
		_, err := db.Exec(statement)
		require.NoError(t, err)
	}
	engine.SendPgProxyLogs(proxyLogs(t, migration...) + "not a json line\n")
	require.NoError(t, engine.CollectPostMigrationMetrics())

	require.Len(t, engine.Analysis.Statements, 2)
	assert.NotEmpty(t, engine.Analysis.Statements[0].Warnings, "a blocking index build on a hot table must warn")
	assert.Empty(t, engine.Analysis.Statements[1].Warnings, "a table created by the migration is never graded above Info")

	metrics := output.NewOutputDatabaseMetrics()
	require.NoError(t, engine.StoreMetricsToOutput(metrics))
	require.NotNil(t, metrics.Analysis)
	assert.Equal(t, pgcontract.Exactly(17), metrics.Analysis.Versions, "production pins the version")
	serialized, err := json.Marshal(metrics)
	require.NoError(t, err)
	assert.Contains(t, string(serialized), `"raw_sql":"CREATE INDEX orders_total_idx ON public.orders (total)"`)

	require.NotEmpty(t, store.GetWarnings())
	for _, w := range store.GetWarnings() {
		assert.IsType(t, &warning.FindingWarning{}, w)
		assert.True(t, strings.HasSuffix(w.GetFullCode(), ".public.orders"), "unexpected warning %s", w.GetFullCode())
	}
}

// Without production the engine still classifies, grading on the defaults and checking every supported version.
func TestClassifierEngine_WithoutProduction(t *testing.T) {
	db := classifytest.StartPostgres(t, 17)
	_, err := db.Exec(`CREATE TABLE public.orders (id bigint PRIMARY KEY, total int)`)
	require.NoError(t, err)

	store := warning.NewWarningStore()
	engine, err := NewClassifierEngine(nil, db, nil, store)
	require.NoError(t, err)
	require.NoError(t, engine.CollectPreMigrationMetrics())

	const statement = "CREATE INDEX orders_total_idx ON public.orders (total)"
	_, err = db.Exec(statement)
	require.NoError(t, err)
	engine.SendPgProxyLogs(proxyLogs(t, statement))
	require.NoError(t, engine.CollectPostMigrationMetrics())

	require.Len(t, engine.Analysis.Statements, 1)
	finding := classifytest.FindingOf(t, engine.Analysis.Statements[0], "R-IX-CREATE")
	assert.Equal(t, pgcontract.LevelMedium, finding.Level, "a Large scan by default, on Warm traffic by default")
	assert.Equal(t, pgcontract.GradingSourceDefault, finding.GradingSource)
	assert.NotEqual(t, pgcontract.Exactly(17), engine.Analysis.Versions, "no production to pin the version")
	assert.Contains(t, fullCodes(store.GetWarnings()), "R-IX-CREATE.public.orders", "graded findings still warn")
}

// Syntax production's version refuses gives a High warning on every relation the statement names.
func TestClassifierEngine_WarnsOnRefusedSyntax(t *testing.T) {
	db := classifytest.StartPostgres(t, 16)
	_, err := db.Exec(`CREATE TABLE public.orders (id bigint PRIMARY KEY, status text GENERATED ALWAYS AS ('x') STORED);
		CREATE TABLE public.customers (id bigint PRIMARY KEY)`)
	require.NoError(t, err)

	store := warning.NewWarningStore()
	engine, err := NewClassifierEngine(db, db, nil, store)
	require.NoError(t, err)
	require.NoError(t, engine.CollectPreMigrationMetrics())

	// PostgreSQL 16 refuses both, so they only reach the classifier through the proxy logs.
	engine.SendPgProxyLogs(proxyLogs(t,
		"ALTER TABLE public.orders ALTER COLUMN status SET EXPRESSION AS ('y')",
		"VACUUM ONLY public.orders, public.customers",
	))
	require.NoError(t, engine.CollectPostMigrationMetrics())

	require.Len(t, engine.Analysis.Statements, 2)
	assert.Len(t, engine.Analysis.Statements[0].Warnings, 1)
	assert.Len(t, engine.Analysis.Statements[1].Warnings, 2)

	for _, w := range store.GetWarnings() {
		assert.IsType(t, &warning.ErrorWarning{}, w)
		assert.Equal(t, warning.WarningLevelHigh, w.GetLevel())
	}
	assert.ElementsMatch(t, []string{"V-02.public.orders", "V-02.public.customers"}, fullCodes(store.GetWarnings()), "one warning per relation, across statements")
}

func TestClassifierEngine_RejectsInvalidGrading(t *testing.T) {
	small, large := int64(10), int64(5)
	dbConfig := &config.Database{Grading: &config.DatabaseGrading{
		Workload: config.GradingWorkload{Rows: config.GradingBounds[int64]{Small: &small, Large: &large}},
	}}
	_, err := NewClassifierEngine(nil, nil, dbConfig, warning.NewWarningStore())
	assert.Error(t, err)
}

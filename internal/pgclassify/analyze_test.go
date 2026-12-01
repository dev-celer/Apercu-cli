package pgclassify_test

import (
	"testing"

	"apercu-cli/helper"
	"apercu-cli/internal/pgcatalog"
	"apercu-cli/internal/pgcatalog/snapshot"
	"apercu-cli/internal/pgclassify"
	"apercu-cli/internal/pgclassify/classifytest"
	"apercu-cli/internal/pgclassify/grade"
	"apercu-cli/internal/pgcontract"
	"apercu-cli/internal/pgparse"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func relationName(name string) helper.FullRelationName {
	return helper.FullRelationName{Schema: "apercu_snapshot_test", Table: name}
}

func TestLevelGradingCreatedRelation(t *testing.T) {
	t.Parallel()

	analysis := pgclassify.Analyze(classifytest.Catalog(t), classifytest.Apart(
		classifytest.Event("CREATE TABLE fresh (id bigint)"),
		classifytest.Event("ALTER TABLE fresh ADD COLUMN z int, ADD CONSTRAINT c CHECK (id >= 0)"),
		classifytest.Event("ALTER TABLE orders ADD COLUMN z int"),
	))
	require.Len(t, analysis.Statements, 3)

	// A table this migration created is empty: whatever the operation, it is information.
	for _, finding := range analysis.Statements[1].Findings {
		assert.Equal(t, pgcontract.LevelUnset, finding.Level, "%s only touches a table this migration created", finding.Code)
		assert.Equal(t, pgcontract.SeverityInfo, finding.Severity, "%s only touches a table this migration created", finding.Code)
	}

	// A catalog-only change is information whatever the table, production statistics or not.
	addColumn := classifytest.FindingOf(t, analysis.Statements[2], "R-AT-ADDCOL")
	assert.Equal(t, pgcontract.LevelUnset, addColumn.Level)
	assert.Equal(t, pgcontract.SeverityInfo, addColumn.Severity)
}

func TestShadowCatalogInAnalyze(t *testing.T) {
	t.Parallel()

	catalog := classifytest.Catalog(t)
	analysis := pgclassify.Analyze(catalog, classifytest.Apart(
		classifytest.Event("CREATE TABLE fresh (id bigint)"),
		classifytest.Event("ALTER TABLE fresh ADD COLUMN z int"),
	))

	require.Len(t, analysis.Statements, 2)
	assert.Equal(t, pgcontract.LockAccessExclusive, analysis.Statements[1].LockOn(relationName("fresh")))
	finding := classifytest.FindingOf(t, analysis.Statements[1], "R-AT-ADDCOL")
	assert.Equal(t, pgcontract.SeverityInfo, finding.Severity, "the table is known as the migration's own")
}

func TestAnalyzeWithoutEvents(t *testing.T) {
	t.Parallel()

	analysis := pgclassify.Analyze(classifytest.Catalog(t), nil)
	assert.Empty(t, analysis.Statements)
	assert.Empty(t, analysis.Envelopes)
}

func TestLevelGradingOnFindingWithoutRelation(t *testing.T) {
	t.Parallel()

	analysis := pgclassify.Analyze(classifytest.Catalog(t), []pgcontract.QueryEvent{classifytest.Event("CREATE TABLE fresh (id bigint)")})

	require.Len(t, analysis.Statements, 1)
	finding := classifytest.FindingOf(t, analysis.Statements[0], "R-TB-CREATE")
	require.Empty(t, finding.Targets)
	assert.Equal(t, pgcontract.LevelUnset, finding.Level)
}

func TestLevelGradingPerFinding(t *testing.T) {
	t.Parallel()

	classifier := pgclassify.NewClassifier(classifytest.Catalog(t))
	classifier.Analyze(pgparse.Parse("CREATE TABLE fresh (id bigint)"))
	state := classifier.State()
	require.True(t, state.CreatedByMigration(relationName("fresh")))

	findings := []pgcontract.Finding{
		{Code: "fixed", Level: pgcontract.LevelHigh, Targets: []pgcontract.Target{{Relation: pgcontract.Relation{Name: relationName("fresh")}}}},
		{Code: "unset", Targets: []pgcontract.Target{{Relation: pgcontract.Relation{Name: relationName("fresh")}}}},
	}
	findings[1].Targets[0].OpKind = pgcontract.OpKindScan
	findings[1].Severity = pgcontract.SeverityWarn
	pgclassify.LevelGrading(state, grade.Default(), findings)

	assert.Equal(t, pgcontract.LevelHigh, findings[0].Level)
	assert.Equal(t, pgcontract.LevelUnset, findings[1].Level)
	assert.Equal(t, pgcontract.SeverityInfo, findings[1].Severity, "a scan of an empty table is information, not a warning")
}

// largeHotUsers makes users a large table, read 500 times and written 20 times per second, and orders a cold one.
func largeHotUsers(t *testing.T) func(prod *snapshot.Snapshot) {
	return func(prod *snapshot.Snapshot) {
		users := classifytest.TableStat(t, prod, "users")
		users.LiveTup = 1_000_000
		users.TotalBytes = 2 * grade.GiB
		users.SeqScan, users.IdxScan = 100, 400
		users.TupIns, users.TupUpd, users.TupDel = 10, 5, 5

		orders := classifytest.TableStat(t, prod, "orders")
		orders.SeqScan, orders.IdxScan = 0, 0
		orders.TupIns, orders.TupUpd, orders.TupDel = 0, 0, 0
	}
}

// graded is the one statement of sql, analysed end to end so its findings are graded.
func graded(t *testing.T, catalog *pgcatalog.Catalog, sql string) pgcontract.StatementAnalysis {
	t.Helper()

	analysis := pgclassify.Analyze(catalog, []pgcontract.QueryEvent{classifytest.Event(sql)})
	require.Len(t, analysis.Statements, 1)
	return analysis.Statements[0]
}

func TestLevelGradingFromProduction(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		sql      string
		code     pgcontract.Code
		level    pgcontract.Level
		severity pgcontract.Severity
	}{
		// Workload None: information whatever the traffic.
		{"concurrent index", "CREATE INDEX CONCURRENTLY users_email_idx ON users (email)", "R-IX-CREATE-CONC", pgcontract.LevelUnset, pgcontract.SeverityInfo},
		// Scan on 1M rows is Large, ACCESS EXCLUSIVE counts the 500 reads/s: Hot.
		{"scan under access exclusive", "ALTER TABLE users ADD CONSTRAINT positive CHECK (id > 0)", "R-AT-ADDCHECK", pgcontract.LevelHigh, pgcontract.SeverityWarn},
		// Rewrite of 2 GiB is Large, Hot.
		{"rewrite under access exclusive", "ALTER TABLE users ALTER COLUMN email TYPE varchar(512)", "R-AT-TYPE", pgcontract.LevelHigh, pgcontract.SeverityWarn},
		// SHARE does not block the 500 reads/s, only the 20 writes/s: Warm.
		{"scan under share", "CREATE INDEX users_email_idx ON users (email)", "R-IX-CREATE", pgcontract.LevelMedium, pgcontract.SeverityWarn},
	}
	catalog := classifytest.ProdCatalog(t, largeHotUsers(t))
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			finding := classifytest.FindingOf(t, graded(t, catalog, test.sql), test.code)
			assert.Equal(t, test.level, finding.Level)
			assert.Equal(t, test.severity, finding.Severity)
		})
	}
}

func TestLevelGradingFollowsRenames(t *testing.T) {
	t.Parallel()

	analysis := pgclassify.Analyze(classifytest.ProdCatalog(t, largeHotUsers(t)), classifytest.Apart(
		classifytest.Event("ALTER TABLE users RENAME TO members"),
		classifytest.Event("ALTER TABLE members ADD CONSTRAINT positive CHECK (id > 0)"),
	))
	require.Len(t, analysis.Statements, 2)
	assert.Equal(t, pgcontract.LevelHigh, classifytest.FindingOf(t, analysis.Statements[1], "R-AT-ADDCHECK").Level,
		"members is graded on the production statistics of users")
}

func TestLevelGradingWithoutProduction(t *testing.T) {
	t.Parallel()

	sql := "ALTER TABLE users ADD CONSTRAINT positive CHECK (id > 0)"

	// Nothing to grade a scan on: the finding is left as the rule reported it.
	finding := classifytest.FindingOf(t, graded(t, classifytest.Catalog(t), sql), "R-AT-ADDCHECK")
	assert.Equal(t, pgcontract.LevelUnset, finding.Level)
	assert.Equal(t, pgcontract.SeverityInfo, finding.Severity)

	// Sizes without a statistics window can't tell the traffic either.
	windowless := classifytest.ProdCatalog(t, func(prod *snapshot.Snapshot) {
		largeHotUsers(t)(prod)
		prod.Header.StatsWindowSeconds = 0
	})
	finding = classifytest.FindingOf(t, graded(t, windowless, sql), "R-AT-ADDCHECK")
	assert.Equal(t, pgcontract.LevelUnset, finding.Level)
}

func TestLevelGradingPins(t *testing.T) {
	t.Parallel()

	huge, cold := pgcontract.WorkloadHuge, pgcontract.TrafficCold
	thresholds := grade.Default()
	thresholds.Relations[relationName("users")] = grade.Pin{Workload: &huge, Traffic: &cold}

	analysis := pgclassify.AnalyzeWith(classifytest.ProdCatalog(t, largeHotUsers(t)), thresholds,
		[]pgcontract.QueryEvent{classifytest.Event("ALTER TABLE users ADD CONSTRAINT positive CHECK (id > 0)")})
	require.Len(t, analysis.Statements, 1)
	assert.Equal(t, pgcontract.LevelMedium, classifytest.FindingOf(t, analysis.Statements[0], "R-AT-ADDCHECK").Level)
}

func TestLevelGradingTakesTheWorstTarget(t *testing.T) {
	t.Parallel()

	classifier := pgclassify.NewClassifier(classifytest.ProdCatalog(t, largeHotUsers(t)))
	state := classifier.State()
	scan := func(table string) pgcontract.Target {
		return pgcontract.Target{Relation: pgcontract.Relation{Name: relationName(table)}, Lock: pgcontract.LockAccessExclusive, OpKind: pgcontract.OpKindScan}
	}

	findings := []pgcontract.Finding{
		{Code: "both", Severity: pgcontract.SeverityInfo, Targets: []pgcontract.Target{scan("orders"), scan("users")}},
		{Code: "error", Severity: pgcontract.SeverityError, Targets: []pgcontract.Target{scan("orders")}},
		{Code: "ungraded", Severity: pgcontract.SeverityWarn, Targets: []pgcontract.Target{scan("users"), {Relation: pgcontract.Relation{Name: relationName("users")}, OpKind: pgcontract.OpKindNone}}},
	}
	pgclassify.LevelGrading(state, grade.Default(), findings)

	assert.Equal(t, pgcontract.LevelHigh, findings[0].Level, "users outweighs the small orders")
	assert.Equal(t, pgcontract.SeverityWarn, findings[0].Severity)
	assert.Equal(t, pgcontract.LevelUnset, findings[1].Level)
	assert.Equal(t, pgcontract.SeverityError, findings[1].Severity, "an error is never downgraded to information")
	assert.Equal(t, pgcontract.LevelUnset, findings[2].Level, "a target the grading does not cover leaves the finding as is")
	assert.Equal(t, pgcontract.SeverityWarn, findings[2].Severity)
}

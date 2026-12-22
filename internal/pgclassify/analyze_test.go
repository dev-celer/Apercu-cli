package pgclassify_test

import (
	"testing"
	"time"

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
	assert.Equal(t, pgcontract.GradingSourceProd, addColumn.GradingSource, "a size-independent grade counts as production")
}

func TestCreatedTargets(t *testing.T) {
	t.Parallel()

	analysis := pgclassify.Analyze(classifytest.Catalog(t), classifytest.Apart(
		classifytest.Event("CREATE TABLE fresh (id bigint)"),
		classifytest.Event("CREATE INDEX fresh_id_idx ON fresh (id)"),
		classifytest.Event("ALTER TABLE orders ADD COLUMN z int"),
		classifytest.Event("ALTER TABLE fresh RENAME TO renamed"),
		classifytest.Event("DROP TABLE renamed"),
	))
	require.Len(t, analysis.Statements, 5)

	createdOn := func(statement pgcontract.StatementAnalysis, name helper.FullRelationName) (created, found bool) {
		for _, finding := range statement.Findings {
			for _, target := range finding.Targets {
				if target.Relation.Name == name {
					return target.Created, true
				}
			}
		}
		return false, false
	}

	created, found := createdOn(analysis.Statements[1], relationName("fresh"))
	require.True(t, found, "the index build locks the table")
	assert.True(t, created, "a table an earlier statement created")

	created, found = createdOn(analysis.Statements[2], relationName("orders"))
	require.True(t, found)
	assert.False(t, created, "a table that existed before the migration")

	// Read before the statement's own drop or rename takes effect, as the validators do
	created, found = createdOn(analysis.Statements[3], relationName("fresh"))
	require.True(t, found)
	assert.True(t, created, "renaming a table the migration created")
	created, found = createdOn(analysis.Statements[4], relationName("renamed"))
	require.True(t, found)
	assert.True(t, created, "dropping a table the migration created")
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
	assert.Equal(t, pgcontract.GradingSourceUnset, findings[0].GradingSource, "a level the rule decided is not graded")
	assert.Equal(t, pgcontract.LevelUnset, findings[1].Level)
	assert.Equal(t, pgcontract.SeverityInfo, findings[1].Severity, "a scan of an empty table is information, not a warning")
	assert.Equal(t, pgcontract.GradingSourceProd, findings[1].GradingSource)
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
	return gradedWith(t, catalog, grade.Default(), sql)
}

// gradedWith is graded with the thresholds.
func gradedWith(t *testing.T, catalog *pgcatalog.Catalog, thresholds grade.Thresholds, sql string) pgcontract.StatementAnalysis {
	t.Helper()

	analysis := pgclassify.AnalyzeWith(catalog, thresholds, []pgcontract.QueryEvent{classifytest.Event(sql)})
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
		// SHARE UPDATE EXCLUSIVE blocks no traffic, but the measured Large scan still counts: Cold.
		{"scan under a lock blocking nothing", "ANALYZE users", "R-MT-ANALYZE", pgcontract.LevelLow, pgcontract.SeverityWarn},
	}
	catalog := classifytest.ProdCatalog(t, largeHotUsers(t))
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			finding := classifytest.FindingOf(t, graded(t, catalog, test.sql), test.code)
			assert.Equal(t, test.level, finding.Level)
			assert.Equal(t, test.severity, finding.Severity)
			assert.Equal(t, pgcontract.GradingSourceProd, finding.GradingSource)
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

	tests := []struct {
		name     string
		sql      string
		code     pgcontract.Code
		level    pgcontract.Level
		severity pgcontract.Severity
		source   pgcontract.GradingSource
	}{
		// Large rows by default, Warm by default.
		{"scan", "ALTER TABLE users ADD CONSTRAINT positive CHECK (id > 0)", "R-AT-ADDCHECK", pgcontract.LevelMedium, pgcontract.SeverityWarn, pgcontract.GradingSourceDefault},
		// Huge bytes by default, Warm by default.
		{"rewrite", "ALTER TABLE users ALTER COLUMN email TYPE varchar(512)", "R-AT-TYPE", pgcontract.LevelHigh, pgcontract.SeverityWarn, pgcontract.GradingSourceDefault},
		// A catalog-only change needs no production statistics.
		{"metadata", "ALTER TABLE users ADD COLUMN z int", "R-AT-ADDCOL", pgcontract.LevelUnset, pgcontract.SeverityInfo, pgcontract.GradingSourceProd},
		// SHARE UPDATE EXCLUSIVE blocks no traffic: a default workload under it is information.
		{"scan under a lock blocking nothing", "ALTER TABLE orders VALIDATE CONSTRAINT orders_total_nv", "R-AT-VALIDATE", pgcontract.LevelUnset, pgcontract.SeverityInfo, pgcontract.GradingSourceDefault},
	}
	catalog := classifytest.Catalog(t)
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			finding := classifytest.FindingOf(t, graded(t, catalog, test.sql), test.code)
			assert.Equal(t, test.level, finding.Level)
			assert.Equal(t, test.severity, finding.Severity)
			assert.Equal(t, test.source, finding.GradingSource)
		})
	}
}

func TestLevelGradingFallsBackPerDataPoint(t *testing.T) {
	t.Parallel()

	// Sizes without a statistics window: Large measured on production, Warm by default.
	windowless := classifytest.ProdCatalog(t, func(prod *snapshot.Snapshot) {
		largeHotUsers(t)(prod)
		prod.Header.StatsWindowSeconds = 0
	})
	finding := classifytest.FindingOf(t, graded(t, windowless, "ALTER TABLE users ADD CONSTRAINT positive CHECK (id > 0)"), "R-AT-ADDCHECK")
	assert.Equal(t, pgcontract.LevelMedium, finding.Level)
	assert.Equal(t, pgcontract.GradingSourceDefault, finding.GradingSource)
}

func TestLevelGradingShortStatsWindow(t *testing.T) {
	t.Parallel()

	// A compute that woke up a minute ago: Large measured on production, the Hot users traffic not trusted, Warm by default.
	woken := classifytest.ProdCatalog(t, func(prod *snapshot.Snapshot) {
		largeHotUsers(t)(prod)
		prod.Header.StatsWindowSeconds = 60
	})
	const sql = "ALTER TABLE users ADD CONSTRAINT positive CHECK (id > 0)"
	finding := classifytest.FindingOf(t, graded(t, woken, sql), "R-AT-ADDCHECK")
	assert.Equal(t, pgcontract.LevelMedium, finding.Level)
	assert.Equal(t, pgcontract.GradingSourceDefault, finding.GradingSource)

	thresholds := grade.Default()
	thresholds.MinStatsWindow = time.Minute
	finding = classifytest.FindingOf(t, gradedWith(t, woken, thresholds, sql), "R-AT-ADDCHECK")
	assert.Equal(t, pgcontract.LevelHigh, finding.Level, "a minimum the window reaches trusts it")
	assert.Equal(t, pgcontract.GradingSourceProd, finding.GradingSource)
}

func TestLevelGradingUnknownRelation(t *testing.T) {
	t.Parallel()

	classifier := pgclassify.NewClassifier(classifytest.ProdCatalog(t, largeHotUsers(t)))
	target := func(op pgcontract.OpKind) pgcontract.Target {
		return pgcontract.Target{Relation: pgcontract.Relation{Name: relationName("ghost")}, Lock: pgcontract.LockAccessExclusive, OpKind: op}
	}
	findings := []pgcontract.Finding{
		{Code: "scan", Severity: pgcontract.SeverityWarn, Targets: []pgcontract.Target{target(pgcontract.OpKindScan)}},
		{Code: "rewrite", Severity: pgcontract.SeverityWarn, Targets: []pgcontract.Target{target(pgcontract.OpKindRewrite)}},
		{Code: "metadata", Severity: pgcontract.SeverityWarn, Targets: []pgcontract.Target{target(pgcontract.OpKindMetadata)}},
	}
	pgclassify.LevelGrading(classifier.State(), grade.Default(), findings)

	assert.Equal(t, pgcontract.LevelMedium, findings[0].Level, "production does not know the relation: defaults")
	assert.Equal(t, pgcontract.GradingSourceDefault, findings[0].GradingSource)
	assert.Equal(t, pgcontract.LevelHigh, findings[1].Level)
	assert.Equal(t, pgcontract.GradingSourceDefault, findings[1].GradingSource)
	assert.Equal(t, pgcontract.LevelUnset, findings[2].Level, "a catalog-only change is information even on an unknown relation")
	assert.Equal(t, pgcontract.SeverityInfo, findings[2].Severity)
	assert.Equal(t, pgcontract.GradingSourceProd, findings[2].GradingSource)

	// A pin still applies to a relation nothing knows, the rest falls back to the defaults.
	hot := pgcontract.TrafficHot
	thresholds := grade.Default()
	thresholds.Relations[relationName("ghost")] = grade.Pin{Traffic: &hot}
	pinned := []pgcontract.Finding{{Code: "scan", Severity: pgcontract.SeverityWarn, Targets: []pgcontract.Target{target(pgcontract.OpKindScan)}}}
	pgclassify.LevelGrading(classifier.State(), thresholds, pinned)
	assert.Equal(t, pgcontract.LevelHigh, pinned[0].Level, "Large by default, Hot by the pin")
	assert.Equal(t, pgcontract.GradingSourcePin, pinned[0].GradingSource)
}

func TestLevelGradingConfiguredDefaults(t *testing.T) {
	t.Parallel()

	thresholds := grade.Default()
	thresholds.Defaults = grade.Defaults{Rows: pgcontract.WorkloadSmall, Bytes: pgcontract.WorkloadLarge, Traffic: pgcontract.TrafficCold}

	catalog := classifytest.Catalog(t)
	scan := classifytest.FindingOf(t, gradedWith(t, catalog, thresholds, "ALTER TABLE users ADD CONSTRAINT positive CHECK (id > 0)"), "R-AT-ADDCHECK")
	assert.Equal(t, pgcontract.LevelUnset, scan.Level, "Small x Cold is information")
	assert.Equal(t, pgcontract.SeverityInfo, scan.Severity)
	assert.Equal(t, pgcontract.GradingSourceDefault, scan.GradingSource)
	rewrite := classifytest.FindingOf(t, gradedWith(t, catalog, thresholds, "ALTER TABLE users ALTER COLUMN email TYPE varchar(512)"), "R-AT-TYPE")
	assert.Equal(t, pgcontract.LevelLow, rewrite.Level, "Large x Cold")
	assert.Equal(t, pgcontract.GradingSourceDefault, rewrite.GradingSource)
}

func TestLevelGradingPins(t *testing.T) {
	t.Parallel()

	huge, cold := pgcontract.WorkloadHuge, pgcontract.TrafficCold
	thresholds := grade.Default()
	thresholds.Relations[relationName("users")] = grade.Pin{Workload: &huge, Traffic: &cold}

	sql := "ALTER TABLE users ADD CONSTRAINT positive CHECK (id > 0)"
	finding := classifytest.FindingOf(t, gradedWith(t, classifytest.ProdCatalog(t, largeHotUsers(t)), thresholds, sql), "R-AT-ADDCHECK")
	assert.Equal(t, pgcontract.LevelMedium, finding.Level)
	assert.Equal(t, pgcontract.GradingSourcePin, finding.GradingSource)

	// Without production, a workload pin is completed by the default traffic.
	onlyWorkload := grade.Default()
	onlyWorkload.Relations[relationName("users")] = grade.Pin{Workload: &huge}
	withoutProduction := classifytest.Catalog(t)
	finding = classifytest.FindingOf(t, gradedWith(t, withoutProduction, onlyWorkload, sql), "R-AT-ADDCHECK")
	assert.Equal(t, pgcontract.LevelHigh, finding.Level, "Huge by the pin, Warm by default")
	assert.Equal(t, pgcontract.GradingSourcePin, finding.GradingSource, "a pin outweighs the default")

	// A pinned workload under a lock blocking nothing is ungraded.
	finding = classifytest.FindingOf(t, gradedWith(t, withoutProduction, onlyWorkload, "ANALYZE users"), "R-MT-ANALYZE")
	assert.Equal(t, pgcontract.LevelUnset, finding.Level, "Non blocking, ungraded")
	assert.Equal(t, pgcontract.GradingSourcePin, finding.GradingSource)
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
	assert.Equal(t, pgcontract.GradingSourceProd, findings[0].GradingSource)
	assert.Equal(t, pgcontract.LevelUnset, findings[1].Level)
	assert.Equal(t, pgcontract.SeverityError, findings[1].Severity, "an error is never downgraded to information")
	assert.Equal(t, pgcontract.LevelUnset, findings[2].Level, "a target the grading does not cover leaves the finding as is")
	assert.Equal(t, pgcontract.SeverityWarn, findings[2].Severity)
	assert.Equal(t, pgcontract.GradingSourceUnset, findings[2].GradingSource)
}

package pgclassify_test

import (
	"slices"
	"testing"

	"apercu-cli/helper/warning"
	"apercu-cli/internal/pgcatalog"
	"apercu-cli/internal/pgcatalog/snapshot"
	"apercu-cli/internal/pgclassify"
	"apercu-cli/internal/pgclassify/classifytest"
	"apercu-cli/internal/pgclassify/grade"
	"apercu-cli/internal/pgclassify/validate"
	"apercu-cli/internal/pgcontract"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const rewriteUsers = "ALTER TABLE users ALTER COLUMN email TYPE varchar(512)"

// hotOrdersBigUsers makes orders read 500 times per second, and users a cold table of 1k rows and 2 GiB: a scan of it is
// Small, a rewrite of it Large.
func hotOrdersBigUsers(t *testing.T) func(prod *snapshot.Snapshot) {
	return func(prod *snapshot.Snapshot) {
		orders := classifytest.TableStat(t, prod, "orders")
		orders.SeqScan, orders.IdxScan = 100, 400
		orders.TupIns, orders.TupUpd, orders.TupDel = 0, 0, 0

		users := classifytest.TableStat(t, prod, "users")
		users.LiveTup = 1_000
		users.TotalBytes = 2 * grade.GiB
		users.SeqScan, users.IdxScan = 0, 0
		users.TupIns, users.TupUpd, users.TupDel = 0, 0, 0
	}
}

// heldLockFindings is the V-08 findings of every statement, by statement position.
func heldLockFindings(analysis pgcontract.MigrationAnalysis) map[int][]pgcontract.Finding {
	out := map[int][]pgcontract.Finding{}
	for i, statement := range analysis.Statements {
		for _, finding := range statement.Findings {
			if finding.Code == validate.HeldLockExposureCode {
				out[i] = append(out[i], finding)
			}
		}
	}
	return out
}

func TestHeldLockExposure(t *testing.T) {
	t.Parallel()

	analysis := pgclassify.Analyze(classifytest.ProdCatalog(t, hotOrdersBigUsers(t)), classifytest.Apart(
		classifytest.Event("BEGIN"),
		classifytest.Event("ALTER TABLE orders ADD COLUMN z int"),
		classifytest.Event(rewriteUsers),
		classifytest.Event("COMMIT"),
	))

	held := heldLockFindings(analysis)
	require.Len(t, held, 1)
	require.Len(t, held[2], 1, "raised on the rewrite")
	finding := held[2][0]
	assert.Equal(t, pgcontract.SeverityWarn, finding.Severity)
	assert.Equal(t, pgcontract.GradeLevel(pgcontract.WorkloadLarge, pgcontract.TrafficHot), finding.Level, "users workload, orders traffic")
	assert.Equal(t, pgcontract.GradingSourceProd, finding.GradingSource)
	require.Len(t, finding.Targets, 1)
	assert.Equal(t, relationName("orders"), finding.Targets[0].Relation.Name)
	assert.Equal(t, pgcontract.LockNone, finding.Targets[0].Lock, "the statement takes no lock on the held relation")
	assert.Contains(t, finding.Message, pgcontract.LockAccessExclusive.String())
	assert.Equal(t, "Commit before this statement, so "+relationName("orders").String()+" is released before it runs", finding.Recommendation,
		"a rewrite cannot be batched")

	assert.Equal(t, pgcontract.LockNone, analysis.Statements[2].LockOn(relationName("orders")))
	assert.Len(t, analysis.EnvelopesOn(relationName("orders")), 1, "the finding opens no envelope")

	warnings := warning.NewFindingWarnings(finding, analysis.Statements[2].RawSQL)
	require.Len(t, warnings, 1)
	assert.Equal(t, "V-08."+warning.FormatKey(relationName("orders").String()), warnings[0].GetFullCode())
}

func TestHeldLockExposureRaisedOnlyWhenLevelIncreases(t *testing.T) {
	t.Parallel()

	tune := func(prod *snapshot.Snapshot) {
		hotOrdersBigUsers(t)(prod)
		// 50 reads per second: Warm.
		orders := classifytest.TableStat(t, prod, "orders")
		orders.SeqScan, orders.IdxScan = 10, 40
	}
	analysis := pgclassify.Analyze(classifytest.ProdCatalog(t, tune), classifytest.Apart(
		classifytest.Event("BEGIN"),
		classifytest.Event("ALTER TABLE orders ADD COLUMN z int"),
		classifytest.Event("ALTER TABLE users ADD CONSTRAINT positive CHECK (id > 0)"),
		classifytest.Event(rewriteUsers),
		classifytest.Event("ALTER TABLE users ADD CONSTRAINT other CHECK (id > 0)"),
		classifytest.Event("COMMIT"),
	))

	held := heldLockFindings(analysis)
	require.Len(t, held[2], 1)
	assert.Equal(t, pgcontract.LevelLow, held[2][0].Level, "small scan, warm relation")
	require.Len(t, held[3], 1)
	assert.Equal(t, pgcontract.LevelMedium, held[3][0].Level, "large rewrite, warm relation")
	assert.Empty(t, held[4], "a lower level was already raised in this transaction")
}

func TestHeldLockExposureSkipped(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		events []pgcontract.QueryEvent
	}{
		{"autocommit statements", classifytest.Apart(
			classifytest.Event("ALTER TABLE orders ADD COLUMN z int"),
			classifytest.Event(rewriteUsers),
		)},
		{"lock blocking neither reads nor writes", classifytest.Apart(
			classifytest.Event("BEGIN"),
			classifytest.Event("ANALYZE orders"),
			classifytest.Event(rewriteUsers),
			classifytest.Event("COMMIT"),
		)},
		{"row exclusive", classifytest.Apart(
			classifytest.Event("BEGIN"),
			classifytest.Event("UPDATE orders SET status = 'done'"),
			classifytest.Event(rewriteUsers),
			classifytest.Event("COMMIT"),
		)},
		{"relation created by the migration", classifytest.Apart(
			classifytest.Event("BEGIN"),
			classifytest.Event("CREATE TABLE fresh (id bigint)"),
			classifytest.Event("ALTER TABLE fresh ADD COLUMN z int"),
			classifytest.Event(rewriteUsers),
			classifytest.Event("COMMIT"),
		)},
		{"dml statement touching no row", classifytest.Apart(
			classifytest.Event("BEGIN"),
			classifytest.Event("ALTER TABLE orders ADD COLUMN z int"),
			classifytest.Event("UPDATE users SET email = lower(email)"),
			classifytest.Event("COMMIT"),
		)},
		{"metadata statement", classifytest.Apart(
			classifytest.Event("BEGIN"),
			classifytest.Event("ALTER TABLE orders ADD COLUMN z int"),
			classifytest.Event("ALTER TABLE users ADD COLUMN z int"),
			classifytest.Event("COMMIT"),
		)},
	}
	catalog := classifytest.ProdCatalog(t, hotOrdersBigUsers(t))
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			assert.Empty(t, heldLockFindings(pgclassify.Analyze(catalog, test.events)))
		})
	}
}

func TestHeldLockExposureInImplicitTransaction(t *testing.T) {
	t.Parallel()

	analysis := pgclassify.Analyze(classifytest.ProdCatalog(t, hotOrdersBigUsers(t)), []pgcontract.QueryEvent{
		classifytest.Event("ALTER TABLE orders ADD COLUMN z int; " + rewriteUsers),
	})

	finding := classifytest.FindingOf(t, analysis.Statements[1], validate.HeldLockExposureCode)
	classifytest.TargetOf(t, finding, relationName("orders").String())
}

func TestHeldLockExposureCoveredByTheStatementOwnFinding(t *testing.T) {
	t.Parallel()

	// users is held, then rewritten: the rewrite already warns on users at the level V-08 would.
	analysis := pgclassify.Analyze(classifytest.ProdCatalog(t, largeHotUsers(t)), classifytest.Apart(
		classifytest.Event("BEGIN"),
		classifytest.Event("ALTER TABLE users ADD COLUMN z int"),
		classifytest.Event(rewriteUsers),
		classifytest.Event("COMMIT"),
	))

	assert.Equal(t, pgcontract.LevelHigh, classifytest.FindingOf(t, analysis.Statements[2], "R-AT-TYPE").Level)
	assert.Empty(t, heldLockFindings(analysis))
}

// hotOrdersMillionRows makes orders read 500 times per second, and users and orders hold a million rows on production
// against 500 on the preview: a statement touching every preview row touches a million on production, Large.
func hotOrdersMillionRows(t *testing.T) func(prod *snapshot.Snapshot) {
	return func(prod *snapshot.Snapshot) {
		hotOrdersBigUsers(t)(prod)
		classifytest.TableStat(t, prod, "users").LiveTup = 1_000_000
		classifytest.TableStat(t, prod, "orders").LiveTup = 1_000_000
	}
}

// failed is an event the server stopped with an error.
func failed(event pgcontract.QueryEvent) pgcontract.QueryEvent {
	event.Error = "division by zero"
	return event
}

// heldDuring is the V-08 findings of a statement run while the transaction holds orders under ACCESS EXCLUSIVE.
func heldDuring(catalog *pgcatalog.Catalog, statement pgcontract.QueryEvent) (pgcontract.MigrationAnalysis, []pgcontract.Finding) {
	return heldDuringWith(catalog, grade.Default(), statement)
}

// heldDuringWith is heldDuring graded with the thresholds.
func heldDuringWith(catalog *pgcatalog.Catalog, thresholds grade.Thresholds, statement pgcontract.QueryEvent) (pgcontract.MigrationAnalysis, []pgcontract.Finding) {
	analysis := pgclassify.AnalyzeWith(catalog, thresholds, classifytest.Apart(
		classifytest.Event("BEGIN"),
		classifytest.Event("ALTER TABLE orders ADD COLUMN z int"),
		statement,
		classifytest.Event("COMMIT"),
	))
	return analysis, heldLockFindings(analysis)[2]
}

func TestHeldLockExposureDML(t *testing.T) {
	t.Parallel()

	analysis, held := heldDuring(classifytest.ProdCatalog(t, hotOrdersMillionRows(t)),
		classifytest.EventTags("UPDATE users SET email = lower(email)", "UPDATE 500"))

	require.Len(t, held, 1)
	finding := held[0]
	assert.Equal(t, pgcontract.GradeLevel(pgcontract.WorkloadLarge, pgcontract.TrafficHot), finding.Level, "500 of 500 preview rows is a million on production")
	assert.Equal(t, pgcontract.GradingSourceProd, finding.GradingSource)
	assert.Equal(t, relationName("orders"), finding.Targets[0].Relation.Name)
	assert.Contains(t, finding.Message, "updates "+relationName("users").String())
	assert.Contains(t, finding.Recommendation, "in batches", "DML can be split")
	assert.Equal(t, pgcontract.LevelUnset, classifytest.FindingOf(t, analysis.Statements[2], "R-DML-UPDATE").Level,
		"the statement's own DML finding stays ungraded")
}

func TestHeldLockExposureDMLWorkload(t *testing.T) {
	t.Parallel()

	small := pgcontract.GradeLevel(pgcontract.WorkloadSmall, pgcontract.TrafficHot)
	large := pgcontract.GradeLevel(pgcontract.WorkloadLarge, pgcontract.TrafficHot)
	tests := []struct {
		name  string
		event pgcontract.QueryEvent
		level pgcontract.Level // LevelUnset for no finding.
	}{
		{"update projected", classifytest.EventTags("UPDATE users SET email = lower(email) WHERE id < 5", "UPDATE 5"), small},
		{"delete projected", classifytest.EventTags("DELETE FROM users", "DELETE 500"), large},
		{"insert values as is", classifytest.EventTags("INSERT INTO users (id) VALUES (1)", "INSERT 0 500000"), large},
		{"few inserted values", classifytest.EventTags("INSERT INTO users (id) VALUES (1)", "INSERT 0 500"), small},
		{"copy as is", classifytest.EventTags("COPY users FROM STDIN", "COPY 500000"), large},
		{"insert select projected on its relation", classifytest.EventTags("INSERT INTO users (id) SELECT id + 1000 FROM users", "INSERT 0 500"), large},
		{"insert select joined on a unique key", classifytest.EventTags(
			"INSERT INTO users (id) SELECT o.id FROM orders o JOIN users u ON u.id = o.user_id", "INSERT 0 500"), large},
		{"insert select joined on a non-unique key", classifytest.EventTags(
			"INSERT INTO users (id) SELECT u.id FROM users u JOIN orders o ON o.user_id = u.id", "INSERT 0 500"), pgcontract.LevelUnset},
		{"insert select aggregate", classifytest.EventTags("INSERT INTO users (id) SELECT max(id) + 1 FROM users", "INSERT 0 1"), small},
		{"insert select of a set operation", classifytest.EventTags(
			"INSERT INTO users (id) SELECT id FROM users UNION SELECT id FROM orders", "INSERT 0 500"), pgcontract.LevelUnset},
		{"rows unknown", classifytest.Event("DELETE FROM users"), pgcontract.LevelUnset},
		{"no row touched", classifytest.EventTags("DELETE FROM users", "DELETE 0"), pgcontract.LevelUnset},
		{"statement of a several statement event", classifytest.EventTags("DELETE FROM users; SELECT 1", "DELETE 500", "SELECT 1"), large},
		{"comment only statement gets no result", classifytest.EventTags("DELETE FROM users; /* done */; SELECT 1", "DELETE 500", "SELECT 1"), large},
		{"statement completed before an error", failed(classifytest.EventTags("DELETE FROM users; SELECT 1 / 0", "DELETE 500")), large},
		{"tag of another command", classifytest.EventTags("DELETE FROM users", "UPDATE 500"), pgcontract.LevelUnset},
		{"results out of line", classifytest.EventTags("DELETE FROM users; SELECT 1", "SELECT 1", "DELETE 500"), pgcontract.LevelUnset},
		{"result missing without an error", classifytest.EventTags("DELETE FROM users; SELECT 1", "DELETE 500"), pgcontract.LevelUnset},
		{"failing statement has a result", failed(classifytest.EventTags("DELETE FROM users", "DELETE 500")), pgcontract.LevelUnset},
	}
	catalog := classifytest.ProdCatalog(t, hotOrdersMillionRows(t))
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			_, held := heldDuring(catalog, test.event)
			if test.level == pgcontract.LevelUnset {
				assert.Empty(t, held)
				return
			}
			require.Len(t, held, 1)
			assert.Equal(t, test.level, held[0].Level)
		})
	}
}

func TestHeldLockExposureDMLWithoutProductionRows(t *testing.T) {
	t.Parallel()

	tune := func(prod *snapshot.Snapshot) {
		hotOrdersMillionRows(t)(prod)
		prod.TableStats = slices.DeleteFunc(prod.TableStats, func(stat snapshot.TableStat) bool { return stat.Name == "users" })
	}
	_, held := heldDuring(classifytest.ProdCatalog(t, tune), classifytest.EventTags("DELETE FROM users", "DELETE 500"))

	require.Len(t, held, 1)
	assert.Equal(t, pgcontract.GradeLevel(pgcontract.WorkloadSmall, pgcontract.TrafficHot), held[0].Level, "the preview rows as they are")
	assert.Equal(t, pgcontract.GradingSourceDefault, held[0].GradingSource, "production lacks the rows to project on")
}

func TestHeldLockExposureWithoutProduction(t *testing.T) {
	t.Parallel()

	catalog := classifytest.Catalog(t)
	_, held := heldDuring(catalog, classifytest.Event(rewriteUsers))
	require.Len(t, held, 1)
	assert.Equal(t, pgcontract.GradeLevel(pgcontract.WorkloadHuge, pgcontract.TrafficWarm), held[0].Level, "default rewrite workload, default traffic")
	assert.Equal(t, pgcontract.GradingSourceDefault, held[0].GradingSource)

	cold := pgcontract.TrafficCold
	thresholds := grade.Default()
	thresholds.Relations[relationName("orders")] = grade.Pin{Traffic: &cold}
	_, held = heldDuringWith(catalog, thresholds, classifytest.Event(rewriteUsers))
	require.Len(t, held, 1)
	assert.Equal(t, pgcontract.GradeLevel(pgcontract.WorkloadHuge, pgcontract.TrafficCold), held[0].Level, "default rewrite workload, pinned traffic")
	assert.Equal(t, pgcontract.GradingSourcePin, held[0].GradingSource)

	// A scan under a lock blocking nothing is information on its own, but keeps orders blocked for its default workload.
	analysis, held := heldDuring(catalog, classifytest.Event("ANALYZE users"))
	assert.Equal(t, pgcontract.SeverityInfo, classifytest.FindingOf(t, analysis.Statements[2], "R-MT-ANALYZE").Severity)
	require.Len(t, held, 1)
	assert.Equal(t, pgcontract.GradeLevel(pgcontract.WorkloadLarge, pgcontract.TrafficWarm), held[0].Level, "default scan workload, default traffic")
	assert.Equal(t, pgcontract.GradingSourceDefault, held[0].GradingSource)
}

package pgclassify_test

import (
	"testing"

	"apercu-cli/helper/warning"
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
	require.Len(t, finding.Targets, 1)
	assert.Equal(t, relationName("orders"), finding.Targets[0].Relation.Name)
	assert.Equal(t, pgcontract.LockNone, finding.Targets[0].Lock, "the statement takes no lock on the held relation")
	assert.Contains(t, finding.Message, pgcontract.LockAccessExclusive.String())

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
		{"dml statement", classifytest.Apart(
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

package output

import (
	"apercu-cli/internal/pgcontract"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	ordersRelation = pgcontract.NewRelation("public", "orders", pgcontract.RelationKindTable)
	usersRelation  = pgcontract.NewRelation("public", "users", pgcontract.RelationKindTable)
)

func target(relation pgcontract.Relation, lock pgcontract.Lock) pgcontract.Target {
	return pgcontract.Target{Relation: relation, Lock: lock}
}

// testAnalysis is a two statement transaction on orders, then a statement with an error on users.
func testAnalysis() *pgcontract.MigrationAnalysis {
	return &pgcontract.MigrationAnalysis{
		Statements: []pgcontract.StatementAnalysis{
			{
				RawSQL:  "ALTER TABLE public.orders\n  ADD COLUMN total int",
				Command: "ALTER TABLE",
				Findings: []pgcontract.Finding{
					{Code: "R-INFO", Severity: pgcontract.SeverityInfo, Message: "metadata only", Targets: []pgcontract.Target{target(ordersRelation, pgcontract.LockAccessExclusive)}},
				},
			},
			{
				RawSQL:  "CREATE INDEX ON public.orders (total)",
				Command: "CREATE INDEX",
				Findings: []pgcontract.Finding{
					{Code: "R-UNGRADED", Severity: pgcontract.SeverityWarn, Message: "scan | under lock", Targets: []pgcontract.Target{target(ordersRelation, pgcontract.LockShare)}},
					{Code: "R-GRADED", Severity: pgcontract.SeverityWarn, Level: pgcontract.LevelHigh, Message: "graded", Targets: []pgcontract.Target{target(ordersRelation, pgcontract.LockShare)}},
				},
			},
			{
				RawSQL:  "ALTER TABLE public.users SET ACCESS METHOD heap2",
				Command: "ALTER TABLE",
				Errors:  []pgcontract.Error{{Code: "V-GATE", Message: "not on this version", Versions: pgcontract.AtLeast(18)}},
				Findings: []pgcontract.Finding{
					{Code: "R-ERR", Severity: pgcontract.SeverityError, Message: "refused", Targets: []pgcontract.Target{target(usersRelation, pgcontract.LockAccessExclusive)}},
				},
			},
		},
		Envelopes: []pgcontract.LockEnvelope{
			{Relation: ordersRelation, Lock: pgcontract.LockAccessExclusive, OpenedBy: 0, StatementsWindow: 2},
			{Relation: ordersRelation, Lock: pgcontract.LockShare, OpenedBy: 1, StatementsWindow: 1, Covered: true},
		},
		Versions: pgcontract.Between(15, 17),
	}
}

func TestAnalysisErrors(t *testing.T) {
	t.Parallel()
	got := analysisErrors(testAnalysis())
	require.Len(t, got, 2)
	assert.Equal(t, AnalysisError{Code: "V-GATE", Message: "not on this version (valid on PostgreSQL 18+)", SQL: "ALTER TABLE public.users SET ACCESS METHOD heap2"}, got[0])
	assert.Equal(t, "R-ERR", got[1].Code)
	assert.Nil(t, analysisErrors(nil))
}

func TestAnalysisNotes_InfoAndUngradedOnly(t *testing.T) {
	t.Parallel()
	got := analysisNotes(testAnalysis())
	require.Len(t, got, 2)
	assert.Equal(t, AnalysisNote{Code: "R-INFO", Message: "metadata only", Targets: "public.orders"}, got[0])
	assert.Equal(t, AnalysisNote{Code: "R-UNGRADED", Message: `scan \| under lock`, Targets: "public.orders"}, got[1])
}

func TestAnalysisLocks_HeldOverTheTransaction(t *testing.T) {
	t.Parallel()
	got := analysisLocks(testAnalysis())
	require.Len(t, got, 3)
	assert.Equal(t, AnalysisLock{Statement: 1, Command: "ALTER TABLE", Relation: "public.orders", Lock: "ACCESS_EXCLUSIVE", HeldFor: "2 statement(s)"}, got[0])
	assert.Equal(t, "already held", got[1].HeldFor)
	assert.Equal(t, AnalysisLock{Statement: 3, Command: "ALTER TABLE", Relation: "public.users", Lock: "ACCESS_EXCLUSIVE", HeldFor: "1 statement(s)"}, got[2])
}

func TestAnalysisVersions(t *testing.T) {
	t.Parallel()
	analysis := testAnalysis()
	assert.Equal(t, "PostgreSQL 15-17", analysisVersions(analysis))

	analysis.Versions = pgcontract.Between(18, 15)
	assert.Equal(t, "no supported PostgreSQL version", analysisVersions(analysis))

	assert.Empty(t, analysisVersions(&pgcontract.MigrationAnalysis{}))
	assert.Empty(t, analysisVersions(nil))
}

func TestRenderMarkdown_Analysis(t *testing.T) {
	t.Parallel()
	o := NewPreviewOutput()
	o.Migration = NewMigrationOutput()
	o.Migration.Metrics = NewOutputDatabaseMetrics()
	o.Migration.Metrics.Analysis = testAnalysis()

	md, err := o.RenderMarkdown()
	require.NoError(t, err)

	assert.Contains(t, md, "**Runs on PostgreSQL 15-17**")
	assert.Contains(t, md, "|V-GATE|not on this version (valid on PostgreSQL 18+)|`ALTER TABLE public.users SET ACCESS METHOD heap2`|")
	assert.Contains(t, md, "<summary><b>ℹ️ Notes</b><sub>2 finding(s) not graded as warnings</sub></summary>")
	assert.Contains(t, md, "|R-UNGRADED|scan \\| under lock|public.orders|")
	assert.Contains(t, md, "|1|ALTER TABLE|public.orders|ACCESS_EXCLUSIVE|2 statement(s)|")
	assert.NotContains(t, md, "R-GRADED", "graded findings are reported as warnings, not notes")
}

func TestRenderMarkdown_NoAnalysis(t *testing.T) {
	t.Parallel()
	o := NewPreviewOutput()
	o.Migration = NewMigrationOutput()
	o.Migration.Metrics = NewOutputDatabaseMetrics()

	md, err := o.RenderMarkdown()
	require.NoError(t, err)
	assert.NotContains(t, md, "Runs on")
	assert.NotContains(t, md, "Notes")
	assert.NotContains(t, md, "Locks")
}

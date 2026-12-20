package output

import (
	"apercu-cli/helper"
	metricshelper "apercu-cli/helper/metrics"
	"apercu-cli/helper/warning"
	"apercu-cli/internal/pgclassify/grade"
	"apercu-cli/internal/pgcontract"
	"strings"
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

// V-02 errors become warnings once their code is registered, which the validators do in the classifier.
func init() {
	warning.RegisterErrorCodes(pgcontract.VersionGateCode)
}

var (
	invoicesRelation    = pgcontract.NewRelation("public", "invoices", pgcontract.RelationKindTable)
	customersRelation   = pgcontract.NewRelation("public", "customers", pgcontract.RelationKindTable)
	paymentsRelation    = pgcontract.NewRelation("public", "payments", pgcontract.RelationKindTable)
	eventsRelation      = pgcontract.NewRelation("public", "order_events", pgcontract.RelationKindTable)
	invoicesIdxRelation = pgcontract.NewRelation("public", "invoices_status_idx", pgcontract.RelationKindIndex)
)

func lockTarget(relation pgcontract.Relation, lock pgcontract.Lock, op pgcontract.OpKind, role pgcontract.TargetRole) pgcontract.Target {
	return pgcontract.Target{Relation: relation, Lock: lock, OpKind: op, Role: role}
}

func graded(code pgcontract.Code, level pgcontract.Level, targets ...pgcontract.Target) pgcontract.Finding {
	return pgcontract.Finding{Code: code, Severity: pgcontract.SeverityWarn, Level: level, Message: string(code), Targets: targets}
}

// reportAnalysis is a migration shaped like the report mock, numbered from 1:
//
//	#1–6 a transaction on orders: ALTER (ACCESS EXCLUSIVE), UPDATE (V-08), CREATE INDEX, a lockless SELECT, COMMIT
//	#7–8 order_events, created by the migration
//	#9 a trigger on orders, #10 a foreign key from invoices to customers, #11 an index drop on invoices
//	#12 a statement production's version refuses (V-02), #13 a rename on users whose warning is ignored
//	#14–15 an implicit transaction on payments, one simple Query message
//
// The reported warnings are every warning the statements raised but the ignored one.
func reportAnalysis() (*pgcontract.MigrationAnalysis, []warning.Warning) {
	direct, implicit, expanded := pgcontract.TargetRoleDirect, pgcontract.TargetRoleImplicit, pgcontract.TargetRoleExpanded
	ae, sre, share, re := pgcontract.LockAccessExclusive, pgcontract.LockShareRowExclusive, pgcontract.LockShare, pgcontract.LockRowExclusive
	created := func(t pgcontract.Target) pgcontract.Target { t.Created = true; return t }

	inTxn := func(sql string, command pgcontract.Command, findings ...pgcontract.Finding) pgcontract.StatementAnalysis {
		return pgcontract.StatementAnalysis{RawSQL: sql, Command: command, InTransaction: true, TxnGroup: 1, Cycle: 1, Findings: findings}
	}
	apart := func(cycle int, sql string, command pgcontract.Command, findings ...pgcontract.Finding) pgcontract.StatementAnalysis {
		return pgcontract.StatementAnalysis{RawSQL: sql, Command: command, Cycle: cycle, Findings: findings}
	}

	gate := pgcontract.Error{Code: pgcontract.VersionGateCode, Message: "SET EXPRESSION AS requires PostgreSQL 17, production runs 16", Relations: []pgcontract.Relation{invoicesRelation}}
	statements := []pgcontract.StatementAnalysis{
		inTxn("BEGIN", "BEGIN"),
		inTxn("ALTER TABLE orders ADD COLUMN status text", "ALTER TABLE",
			pgcontract.Finding{Code: "R-AT-ADDCOL", Severity: pgcontract.SeverityInfo, Targets: []pgcontract.Target{lockTarget(ordersRelation, ae, pgcontract.OpKindMetadata, direct)}}),
		inTxn("UPDATE orders SET status = 'paid'", "UPDATE",
			pgcontract.Finding{Code: "R-DML", Severity: pgcontract.SeverityInfo, Targets: []pgcontract.Target{lockTarget(ordersRelation, re, pgcontract.OpKindDML, direct)}},
			graded("V-08", pgcontract.LevelHigh, lockTarget(ordersRelation, pgcontract.LockNone, pgcontract.OpKindNone, implicit))),
		inTxn("CREATE INDEX orders_status_idx ON orders (status)", "CREATE INDEX",
			graded("R-IX-CREATE", pgcontract.LevelMedium, lockTarget(ordersRelation, share, pgcontract.OpKindScan, direct))),
		inTxn("SELECT pg_sleep(1)", "SELECT"),
		inTxn("COMMIT", "COMMIT"),
		apart(2, "CREATE TABLE order_events (id bigint)", "CREATE TABLE",
			pgcontract.Finding{Code: "R-CREATE", Severity: pgcontract.SeverityInfo, Targets: []pgcontract.Target{created(lockTarget(eventsRelation, ae, pgcontract.OpKindMetadata, direct))}}),
		apart(3, "CREATE INDEX ON order_events (id)", "CREATE INDEX",
			pgcontract.Finding{Code: "R-IX-CREATE", Severity: pgcontract.SeverityInfo, Targets: []pgcontract.Target{created(lockTarget(eventsRelation, share, pgcontract.OpKindScan, direct))}}),
		apart(4, "CREATE TRIGGER orders_audit AFTER UPDATE ON orders EXECUTE FUNCTION audit()", "CREATE TRIGGER",
			pgcontract.Finding{Code: "R-TRIGGER", Severity: pgcontract.SeverityInfo, Targets: []pgcontract.Target{lockTarget(ordersRelation, sre, pgcontract.OpKindMetadata, direct)}}),
		apart(5, "ALTER TABLE invoices ADD CONSTRAINT fk FOREIGN KEY (customer_id) REFERENCES customers (id)", "ALTER TABLE",
			graded("R-AT-ADDFK", pgcontract.LevelMedium, lockTarget(invoicesRelation, sre, pgcontract.OpKindScan, direct)),
			graded("V-01", pgcontract.LevelHigh, lockTarget(invoicesRelation, sre, pgcontract.OpKindScan, direct), lockTarget(customersRelation, sre, pgcontract.OpKindScan, implicit))),
		apart(6, "DROP INDEX invoices_status_idx", "DROP INDEX",
			graded("R-IX-DROP", pgcontract.LevelLow, lockTarget(invoicesIdxRelation, ae, pgcontract.OpKindMetadata, direct), lockTarget(invoicesRelation, ae, pgcontract.OpKindMetadata, expanded)),
			graded("V-01", pgcontract.LevelHigh, lockTarget(invoicesRelation, ae, pgcontract.OpKindMetadata, expanded))),
		{RawSQL: "ALTER TABLE invoices ALTER COLUMN total SET EXPRESSION AS (a + b)", Command: "ALTER TABLE", Cycle: 7, Errors: []pgcontract.Error{gate}},
		apart(8, "ALTER TABLE users RENAME COLUMN name TO full_name", "ALTER TABLE",
			graded("R-AT-RENAMECOL", pgcontract.LevelLow, lockTarget(usersRelation, ae, pgcontract.OpKindMetadata, direct))),
		apart(9, "ALTER TABLE payments ADD COLUMN x int", "ALTER TABLE",
			pgcontract.Finding{Code: "R-AT-ADDCOL", Severity: pgcontract.SeverityInfo, Targets: []pgcontract.Target{lockTarget(paymentsRelation, ae, pgcontract.OpKindMetadata, direct)}}),
		apart(9, "UPDATE payments SET x = 1", "UPDATE",
			pgcontract.Finding{Code: "R-DML", Severity: pgcontract.SeverityInfo, Targets: []pgcontract.Target{lockTarget(paymentsRelation, re, pgcontract.OpKindDML, direct)}}),
	}

	// As the classifier engine does: the warnings are kept on their statement and in the store
	store := warning.NewWarningStore()
	for i := range statements {
		statement := &statements[i]
		for _, f := range statement.Findings {
			statement.Warnings = append(statement.Warnings, warning.NewFindingWarnings(f, statement.RawSQL)...)
		}
		for _, e := range statement.Errors {
			statement.Warnings = append(statement.Warnings, warning.NewErrorWarnings(e, statement.RawSQL)...)
		}
		store.AddWarnings(statement.Warnings)
	}
	var reported []warning.Warning
	for _, w := range store.GetWarnings() {
		if w.GetFullCode() != "R-AT-RENAMECOL.public.users" {
			reported = append(reported, w)
		}
	}

	return &pgcontract.MigrationAnalysis{
		Statements: statements,
		// As the envelope tracker builds them: the BEGIN group #1–6 and the implicit group #14–15
		Envelopes: []pgcontract.LockEnvelope{
			{Relation: ordersRelation, Lock: ae, TxnGroup: 1, OpenedBy: 1, StatementsWindow: 5},
			{Relation: ordersRelation, Lock: re, TxnGroup: 1, OpenedBy: 2, StatementsWindow: 4, Covered: true},
			{Relation: ordersRelation, Lock: share, TxnGroup: 1, OpenedBy: 3, StatementsWindow: 3, Covered: true},
			{Relation: paymentsRelation, Lock: ae, OpenedBy: 13, StatementsWindow: 2},
			{Relation: paymentsRelation, Lock: re, OpenedBy: 14, StatementsWindow: 1, Covered: true},
		},
	}, reported
}

// warningCodes is the full codes of the warnings, in order.
func warningCodes(ws []warning.Warning) []string {
	out := make([]string, 0, len(ws))
	for _, w := range ws {
		out = append(out, w.GetFullCode())
	}
	return out
}

func TestBlockedBy(t *testing.T) {
	t.Parallel()
	cases := map[pgcontract.Lock]Blocked{
		pgcontract.LockAccessExclusive:      BlockedReadsWrites,
		pgcontract.LockExclusive:            BlockedWrites,
		pgcontract.LockShareRowExclusive:    BlockedWrites,
		pgcontract.LockShare:                BlockedWrites,
		pgcontract.LockShareUpdateExclusive: BlockedNone,
		pgcontract.LockRowExclusive:         BlockedNone,
		pgcontract.LockAccessShare:          BlockedNone,
		pgcontract.LockNone:                 BlockedNone,
	}
	for lock, want := range cases {
		assert.Equal(t, want, blockedBy(pgcontract.LockSetOf(lock)), lock.String())
	}
	assert.Equal(t, BlockedWrites, blockedBy(pgcontract.LockSetOf(pgcontract.LockShare, pgcontract.LockRowExclusive)),
		"modes held together block what either blocks, still not reads")
}

func TestStatementNumbers(t *testing.T) {
	t.Parallel()
	analysis, _ := reportAnalysis()
	numbers := statementNumbers(analysis)

	assert.Equal(t, []int{10, 11}, numbers["V-01.public.invoices"], "raised by two statements")
	assert.Equal(t, []int{3}, numbers["V-08.public.orders"])
	assert.Equal(t, []int{12}, numbers["V-02.public.invoices"])
	assert.Equal(t, []int{13}, numbers["R-AT-RENAMECOL.public.users"], "ignored warnings keep their numbers")
	assert.Empty(t, statementNumbers(nil))
}

func TestFullAnalysis(t *testing.T) {
	t.Parallel()
	analysis, reported := reportAnalysis()
	got := fullAnalysis(analysis, reported)

	assert.Equal(t, 11, got.Shown, "BEGIN, COMMIT and the statements on order_events only are left out")

	type row struct {
		Statement int
		Relation  string
		Lock      pgcontract.Lock
		Blocks    Blocked
		HeldLock  pgcontract.Lock
		HeldFrom  int
		HeldUntil int
		Command   pgcontract.Command
		Analysed  bool
		Op        pgcontract.OpKind
		Warnings  []string
	}
	rows := make([]row, 0, len(got.Rows))
	for _, r := range got.Rows {
		rows = append(rows, row{r.Statement, r.Relation.String(), r.Lock, r.Blocks(), r.HeldLock, r.HeldFrom, r.HeldUntil, r.HeldUntilCommand, !r.NotAnalysed, r.Op, warningCodes(r.Warnings)})
	}

	ae, sre, share, re, none := pgcontract.LockAccessExclusive, pgcontract.LockShareRowExclusive, pgcontract.LockShare, pgcontract.LockRowExclusive, pgcontract.LockNone
	assert.Equal(t, []row{
		{2, "public.orders", ae, BlockedReadsWrites, none, 0, 6, "COMMIT", true, pgcontract.OpKindMetadata, []string{}},
		{3, "public.orders", re, BlockedNone, ae, 2, 6, "COMMIT", true, pgcontract.OpKindDML, []string{"V-08.public.orders"}},
		{4, "public.orders", share, BlockedWrites, ae, 2, 6, "COMMIT", true, pgcontract.OpKindScan, []string{"R-IX-CREATE.public.orders"}},
		{5, "public.orders", none, BlockedNone, ae, 2, 6, "COMMIT", true, pgcontract.OpKindNone, []string{}},
		{9, "public.orders", sre, BlockedWrites, none, 0, 0, "", true, pgcontract.OpKindMetadata, []string{}},
		{10, "public.invoices", sre, BlockedWrites, none, 0, 0, "", true, pgcontract.OpKindScan, []string{"R-AT-ADDFK.public.invoices", "V-01.public.invoices"}},
		{0, "public.customers", sre, BlockedWrites, none, 0, 0, "", true, pgcontract.OpKindScan, []string{"V-01.public.customers"}},
		{11, "public.invoices_status_idx", ae, BlockedReadsWrites, none, 0, 0, "", true, pgcontract.OpKindMetadata, []string{"R-IX-DROP.public.invoices_status_idx"}},
		{0, "public.invoices", ae, BlockedReadsWrites, none, 0, 0, "", true, pgcontract.OpKindMetadata, []string{"R-IX-DROP.public.invoices", "V-01.public.invoices"}},
		{12, "public.invoices", none, BlockedNone, none, 0, 0, "", false, pgcontract.OpKindNone, []string{"V-02.public.invoices"}},
		{13, "public.users", ae, BlockedReadsWrites, none, 0, 0, "", true, pgcontract.OpKindMetadata, []string{}},
		{14, "public.payments", ae, BlockedReadsWrites, none, 0, 15, "", true, pgcontract.OpKindMetadata, []string{}},
		{15, "public.payments", re, BlockedNone, ae, 14, 15, "", true, pgcontract.OpKindDML, []string{}},
	}, rows)

	assert.Equal(t, "UPDATE orders SET status = 'paid'", got.Rows[1].SQL, "the first row of a statement carries its SQL")
	assert.Empty(t, got.Rows[6].SQL, "a later row leaves it out")
	assert.Equal(t, FullAnalysis{}, fullAnalysis(nil, nil))
}

func TestFullAnalysis_UnlinkedWarningOnFirstRow(t *testing.T) {
	t.Parallel()
	finding := graded("R-NOTARGET", pgcontract.LevelLow)
	statement := pgcontract.StatementAnalysis{RawSQL: "VACUUM", Command: "VACUUM", Findings: []pgcontract.Finding{finding}}
	statement.Warnings = warning.NewFindingWarnings(finding, statement.RawSQL)

	got := fullAnalysis(&pgcontract.MigrationAnalysis{Statements: []pgcontract.StatementAnalysis{statement}}, statement.Warnings)
	require.Len(t, got.Rows, 1)
	assert.Equal(t, 1, got.Rows[0].Statement)
	assert.True(t, got.Rows[0].Relation.IsZero())
	assert.Equal(t, []string{"R-NOTARGET"}, warningCodes(got.Rows[0].Warnings))
}

func TestImpactRows(t *testing.T) {
	t.Parallel()
	analysis, reported := reportAnalysis()
	thresholds := grade.Default()
	thresholds.Relations = map[helper.FullRelationName]grade.Pin{paymentsRelation.Name: {Traffic: new(pgcontract.TrafficHot)}}

	metrics := NewOutputDatabaseMetrics()
	metrics.Analysis = analysis
	metrics.Grading = &thresholds
	metrics.Prod.TablesMetrics = map[helper.FullRelationName]metricshelper.TableMetrics{
		// Reads blocked: the busier of the scan and write rates
		ordersRelation.Name:   {RowCount: 48_200_000, TableSize: 31 << 30, ScanPerSecond: new(500.0), WritesPerSecond: new(20.0)},
		invoicesRelation.Name: {ScanPerSecond: new(5.0), WritesPerSecond: new(0.2)},
		// Writes blocked only: the write rate alone
		customersRelation.Name: {ScanPerSecond: new(500.0), WritesPerSecond: new(0.5)},
		paymentsRelation.Name:  {ScanPerSecond: new(0.0), WritesPerSecond: new(0.0)},
	}
	got := impactRows(metrics, reported)

	type row struct {
		Relation string
		Level    warning.Level
		Traffic  ImpactTraffic
		Blocked  []string
	}
	rows := make([]row, 0, len(got))
	for _, r := range got {
		var blocked []string
		for _, b := range r.Blocked {
			blocked = append(blocked, b.String())
		}
		rows = append(rows, row{r.Relation.String(), r.Level, r.Traffic, blocked})
	}

	assert.Equal(t, []row{
		{"public.customers", warning.WarningLevelHigh, ImpactTraffic{Traffic: pgcontract.TrafficCold, Known: true}, []string{"writes in #10"}},
		{"public.invoices", warning.WarningLevelHigh, ImpactTraffic{Traffic: pgcontract.TrafficWarm, Known: true}, []string{"reads + writes in #11", "writes in #10"}},
		{"public.orders", warning.WarningLevelHigh, ImpactTraffic{Traffic: pgcontract.TrafficHot, Known: true}, []string{"reads + writes in #2–6", "writes in #9"}},
		{"public.payments", 0, ImpactTraffic{Traffic: pgcontract.TrafficHot, Known: true, Pinned: true}, []string{"reads + writes in #14–15"}},
		{"public.users", 0, ImpactTraffic{}, []string{"reads + writes in #13"}},
	}, rows, "created relations and indexes are left out, the ignored warning on users doesn't count")

	require.NotNil(t, got[2].Prod)
	assert.Equal(t, int64(48_200_000), got[2].Prod.RowCount)
	assert.Nil(t, got[4].Prod, "production doesn't know users")
	assert.Nil(t, impactRows(nil, reported))
	assert.Nil(t, impactRows(NewOutputDatabaseMetrics(), reported))
}

func TestImpactRows_DefaultThresholds(t *testing.T) {
	t.Parallel()
	analysis, reported := reportAnalysis()
	metrics := NewOutputDatabaseMetrics()
	metrics.Analysis = analysis
	got := impactRows(metrics, reported)

	require.Len(t, got, 5)
	assert.Equal(t, ImpactTraffic{}, got[3].Traffic, "no pin and no production: unknown")
}

func TestCompressRanges(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "#3–6, #8, #10", compressRanges([]int{3, 4, 5, 6, 8, 10}))
	assert.Equal(t, "#9–11", compressRanges([]int{9, 10, 11}))
	assert.Equal(t, "#3–4", compressRanges([]int{3, 4}))
	assert.Equal(t, "#4", compressRanges([]int{4}))
	assert.Empty(t, compressRanges(nil))
}

func TestCropSQL(t *testing.T) {
	t.Parallel()
	sixty := strings.Repeat("x", 60)
	assert.Equal(t, sixty, cropSQL(sixty), "60 characters fit")
	assert.Equal(t, strings.Repeat("x", 59)+"…", cropSQL(sixty+"y"))
	assert.Equal(t, "SELECT * FROM orders WHERE id = 1", cropSQL("SELECT *\n  FROM orders\n\tWHERE id = 1"))
	assert.Equal(t, "ALTER TABLE orders ADD COLUMN status text NOT NULL DEFAULT…",
		cropSQL("ALTER TABLE orders ADD COLUMN status text NOT NULL DEFAULT 'pending'"), "no space before the ellipsis")
	assert.Equal(t, "é"+strings.Repeat("x", 58)+"…", cropSQL("é"+strings.Repeat("x", 60)), "counted in characters, not bytes")
}

func TestCodeSpan(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "`SELECT 1`", codeSpan("SELECT 1"))
	assert.Equal(t, "``SELECT `a` FROM t``", codeSpan("SELECT `a` FROM t"))
	assert.Equal(t, "``` ``a`` ```", codeSpan("``a``"), "a backtick at an edge is kept apart from the fence")
	assert.Empty(t, codeSpan(""))
	assert.Equal(t, "`a \\|\\| b`", tableCell(codeSpan(cropSQL("a ||\n b"))), "a table cell escapes the pipes")
}

func TestWarningCounts(t *testing.T) {
	t.Parallel()
	_, reported := reportAnalysis()
	o := NewPreviewOutput()
	o.Warnings.AddWarnings(reported)
	o.WarningStatus = map[string]warning.WarningStatus{}
	for _, w := range reported {
		o.WarningStatus[w.GetFullCode()] = warning.WarningStatusNew
	}
	o.WarningStatus["V-01.public.invoices"] = warning.WarningStatusOpen
	o.FixedWarnings = warning.Warnings{reported[0], reported[1]}
	o.IgnoredWarnings = warning.IgnoredWarnings{{Warning: reported[2], Source: warning.IgnoredOnPR}}

	got := o.warningCounts()
	require.Len(t, reported, 8)
	assert.Equal(t, 7, got.New)
	assert.Equal(t, 1, got.Open)
	assert.Equal(t, 2, got.Fixed)
	assert.Equal(t, 1, got.Ignored)
	assert.Equal(t, map[warning.Level]int{warning.WarningLevelHigh: 4, warning.WarningLevelMedium: 2, warning.WarningLevelLow: 2}, got.ByLevel)
	assert.Equal(t, map[warning.Level]int{warning.WarningLevelHigh: 3, warning.WarningLevelMedium: 2, warning.WarningLevelLow: 2}, got.NewByLevel)
}

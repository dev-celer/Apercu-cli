package output

import (
	"apercu-cli/helper"
	metricshelper "apercu-cli/helper/metrics"
	"apercu-cli/helper/warning"
	"apercu-cli/internal/pgclassify/grade"
	"apercu-cli/internal/pgcontract"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// assertGolden compares the report with testdata/<name>.md, rewritten instead when APERCU_UPDATE_FIXTURES is set.
func assertGolden(t *testing.T, name, got string) {
	t.Helper()
	path := filepath.Join("testdata", name+".md")
	if os.Getenv("APERCU_UPDATE_FIXTURES") != "" {
		require.NoError(t, os.MkdirAll("testdata", 0o755))
		require.NoError(t, os.WriteFile(path, []byte(got), 0o644))
		return
	}
	want, err := os.ReadFile(path)
	require.NoError(t, err, "run with APERCU_UPDATE_FIXTURES=1 to create it")
	assert.Equal(t, string(want), got)
}

func explainRun(nodeType, index, relation string, cost float64, cond string) *OutputDatabaseMigrationExplainQueryRun {
	return &OutputDatabaseMigrationExplainQueryRun{ExplainedQuery: &metricshelper.ExplainResult{Plan: metricshelper.Plan{
		NodeType: nodeType, IndexName: index, RelationName: relation, StartupCost: 0.43, TotalCost: cost, PlanRows: 4, PlanWidth: 8, IndexCond: cond,
	}}}
}

// weekSeconds is a production statistics window long enough to trust the rates over.
const weekSeconds = 7 * 24 * 60 * 60

func tableMetrics(rows, size int64, scans, writes float64) metricshelper.TableMetrics {
	return metricshelper.TableMetrics{RowCount: rows, TableSize: size, ScanPerSecond: &scans, WritesPerSecond: &writes}
}

// unsafeOutput is the mock's full report: every section, every kind of warning item.
func unsafeOutput() *PreviewOutput {
	analysis, reported := reportAnalysis()
	metrics := NewOutputDatabaseMetrics()
	metrics.Analysis = analysis
	payments := tableMetrics(9_800_000, 6_200<<20, 80, 30)
	metrics.Prod = metricshelper.DatabaseMetrics{StatsWindowSeconds: weekSeconds, TablesMetrics: map[helper.FullRelationName]metricshelper.TableMetrics{
		ordersRelation.Name:    tableMetrics(48_200_000, 31_400<<20, 1_900, 420),
		invoicesRelation.Name:  tableMetrics(12_700_000, 8_400<<20, 310, 95),
		customersRelation.Name: tableMetrics(2_100_000, 1_300<<20, 640, 12),
		paymentsRelation.Name:  payments,
	}}
	metrics.Storage = OutputDatabaseStorageMetrics{
		InitialSize: 2 << 30, FinalSize: 2<<30 + 840<<20, WALDelta: 1_200 << 20,
		EstimatedProdSizeDelta: new(int64(4_600 << 20)), EstimatedProdWALDelta: new(int64(6_800 << 20)),
	}
	metrics.SchemaDiff = map[string]*metricshelper.SchemaDiff{"public": {
		UpdatedTables: []metricshelper.TableDiff{{
			Name:               "invoices",
			DeletedColumns:     []metricshelper.Column{{Name: "legacy_ref", DataType: "character varying(64)", Nullable: true}},
			CreatedConstraints: []metricshelper.Constraint{{Name: "fk", Definition: "FOREIGN KEY (customer_id) REFERENCES customers(id)"}},
		}},
		CreatedTables: []metricshelper.Table{{Name: "order_events", Columns: []metricshelper.Column{{Name: "id", DataType: "bigint"}}}},
	}}
	bricked := "SELECT id, legacy_ref\nFROM invoices\nWHERE created_at > now() - interval '1 day'"
	regressed := "SELECT count(*)\nFROM invoices\nWHERE customer_id = $1 AND status = 'open'"
	metrics.Explains = map[string][]OutputDatabaseExplainQuery{
		"queries/exports.sql": {{
			Query:            bricked,
			PreMigrationRun:  explainRun("Index Scan", "invoices_created_at_idx", "invoices", 1184.2, "(created_at > (now() - '1 day'::interval))"),
			PostMigrationRun: &OutputDatabaseMigrationExplainQueryRun{Error: `column "legacy_ref" does not exist`},
			Change:           ExplainChangeBricked, Regression: true,
		}},
		"queries/reporting.sql": {{
			Query:            regressed,
			PreMigrationRun:  explainRun("Index Only Scan", "invoices_status_idx", "invoices", 8.45, "((customer_id = $1) AND (status = 'open'::text))"),
			PostMigrationRun: explainRun("Seq Scan", "", "invoices", 412871.59, ""),
			Change:           ExplainChangeRegression, Regression: true,
		}},
		ExplainSourcePgStatStatements: {
			{Query: "SELECT * FROM customers WHERE id = $1", Change: ExplainChangeSame},
			{Query: "SELECT id, total FROM orders WHERE customer_id = $1 AND status = $2", Change: ExplainChangeImprovement},
		},
	}

	// New: this run's warnings and two explain ones; still open: one reproduced, three from earlier runs
	explains := []warning.Warning{
		warning.NewExplainQueryBrickedWarning("queries/exports.sql", bricked, `column "legacy_ref" does not exist`),
		warning.NewExplainPlanScanRegressionWarning(warning.WarningLevelMedium, "invoices", "Index Only Scan", "Seq Scan", "queries/reporting.sql", regressed),
	}
	typeChange := warning.NewFindingWarnings(pgcontract.Finding{
		Code: "R-AT-TYPE", Severity: pgcontract.SeverityWarn, Level: pgcontract.LevelHigh,
		Message: "integer and numeric(12,2) do not share a representation, so every row is rewritten under ACCESS EXCLUSIVE",
		Targets: []pgcontract.Target{{Relation: paymentsRelation, Lock: pgcontract.LockAccessExclusive}},
	}, "ALTER TABLE payments ALTER COLUMN amount TYPE numeric(12,2)")[0]
	envVar := &warning.NewMissingEnvVarsWarnings("ANALYTICS_URL")[0]

	var fresh, open warning.Warnings
	for _, w := range append(reported, explains...) {
		if w.GetFullCode() == "V-01.public.invoices" {
			open = append(open, w)
		} else {
			fresh = append(fresh, w)
		}
	}
	open = append(open, typeChange, envVar)

	var renamed warning.Warning
	for _, statement := range analysis.Statements {
		for _, w := range statement.Warnings {
			if w.GetFullCode() == "R-AT-RENAMECOL.public.users" {
				renamed = w
			}
		}
	}

	o := NewPreviewOutput()
	o.Production = OutputProduction{StatsRead: true, ServerVersion: "16.4"}
	o.Migration = &OutputDatabaseMigration{Count: 2, Metrics: metrics}
	o.Seeding = &OutputDatabaseSeeding{SuccessCount: 3, FailedCount: 1, Logs: new("seeds/orders.sql: ok\nseeds/refunds.sql: ERROR: relation \"refunds\" does not exist\n")}
	o.Warnings.AddWarnings(fresh)
	o.Warnings.AddWarnings(open)
	o.SetWarningBuckets(warning.Buckets{
		New:  fresh,
		Open: open,
		Fixed: warning.Warnings{
			warning.NewExplainPlanOrderingRegressionWarning(warning.WarningLevelMedium, "orders.created_at", "queries/dashboard.sql", "SELECT * FROM orders ORDER BY created_at DESC LIMIT 20"),
			warning.NewSeedingError(warning.CodeSeedFileNotFound, "seeds/orders.sql"),
		},
		Ignored: warning.IgnoredWarnings{
			{Warning: renamed, Source: warning.IgnoredOnPR},
			{Warning: warning.NewWALSizeWarning(6_800<<20, 40<<30), Source: warning.IgnoredInConfig},
		},
		Carried: map[string]bool{typeChange.GetFullCode(): true},
	})
	o.Decide()
	return o
}

// safeOutput is a concurrent index build on orders: nothing blocks, two warnings of the last run are fixed.
func safeOutput() *PreviewOutput {
	sue := pgcontract.LockShareUpdateExclusive
	metrics := NewOutputDatabaseMetrics()
	metrics.Analysis = &pgcontract.MigrationAnalysis{Statements: []pgcontract.StatementAnalysis{
		{RawSQL: "SET lock_timeout = '5s'", Command: "SET"},
		{RawSQL: "CREATE INDEX CONCURRENTLY orders_status_idx ON orders (status)", Command: "CREATE INDEX", Findings: []pgcontract.Finding{
			{Code: "R-IX-CREATE", Severity: pgcontract.SeverityInfo, Targets: []pgcontract.Target{lockTarget(ordersRelation, sue, pgcontract.OpKindConcurrent, pgcontract.TargetRoleDirect)}},
		}},
		{RawSQL: "ANALYZE orders", Command: "ANALYZE"},
	}, Versions: pgcontract.Between(17, 17)}
	metrics.Prod = metricshelper.DatabaseMetrics{StatsWindowSeconds: weekSeconds, TablesMetrics: map[helper.FullRelationName]metricshelper.TableMetrics{
		ordersRelation.Name: tableMetrics(48_200_000, 31_400<<20, 1_900, 420),
	}}
	metrics.Storage = OutputDatabaseStorageMetrics{
		InitialSize: 2 << 30, FinalSize: 2<<30 + 12<<20, WALDelta: 18 << 20,
		EstimatedProdSizeDelta: new(int64(64 << 20)), EstimatedProdWALDelta: new(int64(95 << 20)),
	}
	metrics.SchemaDiff = map[string]*metricshelper.SchemaDiff{"public": {UpdatedTables: []metricshelper.TableDiff{{
		Name: "orders", CreatedIndexes: []metricshelper.Index{{Name: "orders_status_idx", Definition: "INDEX orders_status_idx (status)"}},
	}}}}
	metrics.Explains = map[string][]OutputDatabaseExplainQuery{
		ExplainSourcePgStatStatements: {{Query: "SELECT * FROM orders WHERE id = $1", Change: ExplainChangeSame}},
	}

	fixed := slices.Concat(
		warning.NewFindingWarnings(graded("V-01", pgcontract.LevelHigh, lockTarget(ordersRelation, pgcontract.LockShare, pgcontract.OpKindScan, pgcontract.TargetRoleDirect)), "CREATE INDEX orders_status_idx ON orders (status)"),
		warning.NewFindingWarnings(graded("R-IX-CREATE", pgcontract.LevelMedium, lockTarget(ordersRelation, pgcontract.LockShare, pgcontract.OpKindScan, pgcontract.TargetRoleDirect)), "CREATE INDEX orders_status_idx ON orders (status)"),
	)

	o := NewPreviewOutput()
	o.Production = OutputProduction{StatsRead: true, ServerVersion: "17.2"}
	o.Migration = &OutputDatabaseMigration{Count: 1, Metrics: metrics}
	o.SetWarningBuckets(warning.Buckets{Fixed: fixed})
	o.Decide()
	return o
}

// noProdOutput is a run without production statistics: locks ungraded, version unknown, no estimates.
func noProdOutput() *PreviewOutput {
	metrics := NewOutputDatabaseMetrics()
	metrics.Analysis = &pgcontract.MigrationAnalysis{
		Statements: []pgcontract.StatementAnalysis{
			{RawSQL: "SET lock_timeout = '5s'", Command: "SET"},
			{RawSQL: "BEGIN", Command: "BEGIN", InTransaction: true, TxnGroup: 1},
			{RawSQL: "ALTER TABLE orders ADD COLUMN status text NOT NULL DEFAULT 'pending'", Command: "ALTER TABLE", InTransaction: true, TxnGroup: 1, Findings: []pgcontract.Finding{
				{Code: "R-AT-ADDCOL", Severity: pgcontract.SeverityWarn, Targets: []pgcontract.Target{lockTarget(ordersRelation, pgcontract.LockAccessExclusive, pgcontract.OpKindMetadata, pgcontract.TargetRoleDirect)}},
			}},
			{RawSQL: "COMMIT", Command: "COMMIT", InTransaction: true, TxnGroup: 1},
		},
		Envelopes: []pgcontract.LockEnvelope{{Relation: ordersRelation, Lock: pgcontract.LockAccessExclusive, TxnGroup: 1, OpenedBy: 2, StatementsWindow: 2}},
		Versions:  pgcontract.Between(pgcontract.MinSupportedVersion, pgcontract.MaxSupportedVersion),
	}
	metrics.Storage = OutputDatabaseStorageMetrics{InitialSize: 50 << 20, FinalSize: 50<<20 + 3_200<<10, WALDelta: 9_400 << 10}
	envVar := &warning.NewMissingEnvVarsWarnings("SENTRY_DSN")[0]

	o := NewPreviewOutput()
	o.Production = OutputProduction{Error: "failed to get prod database stats age: dial tcp 10.0.0.12:5432: connect: connection refused"}
	o.Migration = &OutputDatabaseMigration{Count: 1, Metrics: metrics}
	o.Warnings.AddWarning(envVar)
	o.SetWarningBuckets(warning.Buckets{New: warning.Warnings{envVar}})
	o.Decide()
	return o
}

// migrationFailedOutput is a migration the server refused: the log explains it, and no metrics were captured after it.
func migrationFailedOutput() *PreviewOutput {
	o := NewPreviewOutput()
	o.Production = OutputProduction{StatsRead: true, ServerVersion: "16.4"}
	o.Migration = &OutputDatabaseMigration{Count: 1, Logs: new(`Migrating schema "public" to version "44 - unique external id"
ERROR: Migration V44__unique_external_id.sql failed
Message    : ERROR: could not create unique index "customers_external_id_key"
  Detail: Key (external_id)=(cus_8F2k) is duplicated.
`)}
	o.SetFailure(StepMigration, errors.New("migration failed: exit status 1"))
	o.SetWarningBuckets(warning.Buckets{})
	o.Decide()
	return o
}

// failedOutput is a run stopped before the migration: nothing can be said about it, carried-over warnings still show.
func failedOutput() *PreviewOutput {
	carried := warning.NewFindingWarnings(graded("V-01", pgcontract.LevelHigh, lockTarget(ordersRelation, pgcontract.LockShare, pgcontract.OpKindScan, pgcontract.TargetRoleDirect)), "CREATE INDEX orders_status_idx ON orders (status)")[0]

	o := NewPreviewOutput()
	o.Warnings.AddWarning(carried)
	o.SetFailure(StepPreviewBranch, errors.New("failed to create the preview branch: 409 Conflict: branch limit reached\nrequest id: 42"))
	o.SetWarningBuckets(warning.Buckets{Open: warning.Warnings{carried}, Carried: map[string]bool{carried.GetFullCode(): true}})
	o.Decide()
	return o
}

func TestRenderMarkdown_Golden(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name     string
		build    func() *PreviewOutput
		decision warning.Decision
	}{
		{"unsafe", unsafeOutput, warning.DecisionUnsafe},
		{"safe", safeOutput, warning.DecisionSafe},
		{"no-prod", noProdOutput, warning.DecisionReview},
		{"migration-failed", migrationFailedOutput, warning.DecisionUnsafe},
		{"failed", failedOutput, warning.DecisionFailed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			o := tc.build()
			require.Equal(t, tc.decision, o.Decision)
			md, err := o.RenderMarkdown()
			require.NoError(t, err)
			assertGolden(t, tc.name, md)
		})
	}
}

func TestRenderMarkdown_CommentSize(t *testing.T) {
	t.Parallel()

	// 500 statements locking one table, a 5,000-line log and 20 regressed queries with long plans
	statements := make([]pgcontract.StatementAnalysis, 500)
	for i := range statements {
		statements[i] = pgcontract.StatementAnalysis{
			RawSQL:  fmt.Sprintf("ALTER TABLE orders ADD COLUMN column_number_%d text NOT NULL DEFAULT 'a long default value'", i),
			Command: "ALTER TABLE",
			Findings: []pgcontract.Finding{{Code: "R-AT-ADDCOL", Severity: pgcontract.SeverityInfo, Targets: []pgcontract.Target{
				lockTarget(ordersRelation, pgcontract.LockAccessExclusive, pgcontract.OpKindMetadata, pgcontract.TargetRoleDirect),
			}}},
		}
	}
	metrics := NewOutputDatabaseMetrics()
	metrics.Analysis = &pgcontract.MigrationAnalysis{Statements: statements}
	plan := strings.Repeat("Seq Scan on orders  (cost=0.00..412871.59 rows=4 width=0)\n", 40)
	for i := range 20 {
		metrics.Explains["queries/q.sql"] = append(metrics.Explains["queries/q.sql"], OutputDatabaseExplainQuery{
			Query:            fmt.Sprintf("SELECT * FROM orders WHERE id = %d", i),
			PreMigrationRun:  &OutputDatabaseMigrationExplainQueryRun{Error: plan},
			PostMigrationRun: &OutputDatabaseMigrationExplainQueryRun{Error: plan},
			Change:           ExplainChangeRegression, Regression: true,
		})
	}
	logs := strings.Repeat("a migration log line that goes on for a while, as the tools print them\n", 5_000)

	o := NewPreviewOutput()
	o.Migration = &OutputDatabaseMigration{Count: 1, Metrics: metrics, Logs: &logs}
	o.SetFailure(StepMigration, errors.New("exit status 1"))
	o.Decide()
	md, err := o.RenderMarkdown()
	require.NoError(t, err)

	assert.LessOrEqual(t, utf8.RuneCountInString(md), commentLimit)
	assert.Contains(t, md, "more rows in the JSON report")
	assert.Contains(t, md, "more queries in the JSON report")
	assert.Contains(t, md, "earlier lines in the JSON report")
	assert.Contains(t, md, "| 1 | `ALTER TABLE orders ADD COLUMN column_number_0 text NOT NULL…` |", "the first rows are kept")
}

func TestWithCaps(t *testing.T) {
	t.Parallel()
	r := report{
		allRows:   make([]analysisCells, 5),
		diffLines: []string{"a", "b", "c"},
		allLogs:   []failedLog{{summary: "log", lines: []string{"1", "2", "3", "4"}}},
	}
	got := r.withCaps(reportCaps{Rows: 2, Queries: 1, DiffLines: 2, LogLines: 1})
	assert.Len(t, got.Rows, 2)
	assert.Equal(t, "3 more rows in the JSON report", got.MoreRows)
	assert.Equal(t, "a\nb", got.SchemaDiff)
	assert.Equal(t, "1 more line in the JSON report", got.MoreDiffLines)
	assert.Equal(t, []logBlock{{Summary: "log", Earlier: "3 earlier lines in the JSON report", Text: "4"}}, got.Logs)
	assert.Empty(t, got.MoreQueries)
	assert.Equal(t, "1\n2\n3\n4", got.withCaps(reportCaps{LogLines: 10}).Logs[0].Text, "caps apply to the full parts again")
}

func TestItemParts_Markdown(t *testing.T) {
	t.Parallel()
	analysis, reported := reportAnalysis()
	numbers := statementNumbers(analysis)
	byCode := reportedByCode(reported)
	envVar := &warning.NewMissingEnvVarsWarnings("A<B")[0]
	carried := warning.NewFindingWarnings(graded("V-01", pgcontract.LevelHigh, lockTarget(paymentsRelation, pgcontract.LockShare, pgcontract.OpKindScan, pgcontract.TargetRoleDirect)), "CREATE INDEX ON payments (x)")[0]
	bricked := warning.NewExplainQueryBrickedWarning("queries/q.sql", "SELECT\n  1", "boom")

	o := NewPreviewOutput()
	o.buckets.Carried = map[string]bool{carried.GetFullCode(): true}
	line := func(w warning.Warning, kind itemKind) string {
		return o.itemParts(item{w: w, kind: kind, numbers: numbers[w.GetFullCode()]}, analysis).markdown([]string{w.GetFullCode()})
	}

	assert.Equal(t, "- [ ] 🔴 **High** · `V-08.public.orders` · #&#8288;3 `UPDATE orders SET status = 'paid'`<br>"+findingTexts["V-08"][0]+
		"<br>💡 *"+findingTexts["V-08"][1]+"* <!-- apercu:w=V-08.public.orders -->", line(byCode["V-08.public.orders"], itemNew))
	assert.Contains(t, line(byCode["V-01.public.invoices"], itemOpen), "· `V-01.public.invoices` · #&#8288;10–11<br>", "reproduced: no tag, ranges without SQL")
	assert.Contains(t, line(carried, itemOpen), "· `V-01.public.payments` · carried over · `CREATE INDEX ON payments (x)`<br>")
	assert.Contains(t, line(envVar, itemOpen), "· `MISSING_ENV_VAR.A<B` · recurring<br>Missing environment variable used in config (A&lt;B)", "the message escapes <")
	assert.Contains(t, line(bricked, itemNew), " · query plan `SELECT 1`<br>")

	fixed := line(byCode["R-IX-CREATE.public.orders"], itemFixed)
	assert.Contains(t, fixed, "- [ ] 🟠 **Medium** · `R-IX-CREATE.public.orders` · fixed · #&#8288;4 `CREATE INDEX")
	assert.Contains(t, fixed, "<br>~~"+findingTexts["R-IX-CREATE"][0]+"~~ <!--", "struck through, no recommendation")

	assert.True(t, strings.HasPrefix(line(carried, itemIgnoredOnPR), "- [x] 🔴 **High** · `V-01.public.payments` · `CREATE INDEX ON payments (x)`<br>~~"))
	config := line(carried, itemIgnoredInConfig)
	assert.True(t, strings.HasPrefix(config, "- 🔴 **High** · `V-01.public.payments` · ignored in apercu.yaml · `CREATE"), config)
	assert.NotContains(t, config, "apercu:w", "a config ignore has no checkbox and no marker")
}

func TestGroupItems(t *testing.T) {
	t.Parallel()
	analysis, reported := reportAnalysis()
	numbers := statementNumbers(analysis)
	byCode := reportedByCode(reported)
	o := NewPreviewOutput()
	group := func(kind itemKind, fullCodes ...string) []string {
		items := make([]item, 0, len(fullCodes))
		for _, code := range fullCodes {
			items = append(items, item{w: byCode[code], kind: kind, numbers: numbers[code]})
		}
		return o.groupItems(items, analysis)
	}

	// The two warnings of one DROP INDEX finding read the same: one item, a checkbox and marker per full code
	drop := []string{"R-IX-DROP.public.invoices", "R-IX-DROP.public.invoices_status_idx"}
	got := group(itemNew, drop...)
	require.Len(t, got, 1)
	assert.Equal(t, "- 🔵 **Low** · `R-IX-DROP` · #&#8288;11 `DROP INDEX invoices_status_idx`<br>"+findingTexts["R-IX-DROP"][0]+"<br>💡 *"+findingTexts["R-IX-DROP"][1]+"*\n"+
		"  - [ ] `R-IX-DROP.public.invoices` <!-- apercu:w=R-IX-DROP.public.invoices -->\n"+
		"  - [ ] `R-IX-DROP.public.invoices_status_idx` <!-- apercu:w=R-IX-DROP.public.invoices_status_idx -->", got[0])

	ignored := group(itemIgnoredOnPR, drop...)[0]
	assert.Contains(t, ignored, "\n  - [x] `R-IX-DROP.public.invoices` <!--", "the boxes are ticked, not the item")
	assert.True(t, strings.HasPrefix(ignored, "- 🔵 **Low** · `R-IX-DROP`"), ignored)
	config := group(itemIgnoredInConfig, drop...)[0]
	assert.Contains(t, config, "\n  - `R-IX-DROP.public.invoices`\n")
	assert.NotContains(t, config, "apercu:w", "a config ignore has no checkbox and no marker")

	// V-01 on invoices was also raised by statement 11, so its link differs from the one on customers
	assert.Len(t, group(itemNew, "V-01.public.customers", "V-01.public.invoices"), 2)
}

func TestCompareItems(t *testing.T) {
	t.Parallel()
	high := func(code string, numbers ...int) item {
		w := warning.NewFindingWarnings(graded(pgcontract.Code(code), pgcontract.LevelHigh, lockTarget(ordersRelation, pgcontract.LockShare, pgcontract.OpKindScan, pgcontract.TargetRoleDirect)), "")[0]
		return item{w: w, numbers: numbers}
	}
	low := item{w: warning.NewSeedingError(warning.CodeSeedFileNotFound, "a.sql")}
	items := []item{low, high("V-01"), high("V-08", 9), high("R-B", 4), high("R-A", 4)}
	slices.SortStableFunc(items, compareItems)
	var codes []string
	for _, it := range items {
		codes = append(codes, it.w.GetFullCode())
	}
	assert.Equal(t, []string{"R-A.public.orders", "R-B.public.orders", "V-08.public.orders", "V-01.public.orders", "SEED_FILE_NOT_FOUND.a.sql"}, codes)
}

func TestReason(t *testing.T) {
	t.Parallel()
	// counts tallies the reported warnings by level and those of them new this run
	counts := func(byLevel, fresh map[warning.Level]int) WarningCounts {
		c := WarningCounts{ByLevel: byLevel, NewByLevel: fresh}
		for level, n := range byLevel {
			c.New += fresh[level]
			c.Open += n - fresh[level]
		}
		return c
	}
	high, medium, low := warning.WarningLevelHigh, warning.WarningLevelMedium, warning.WarningLevelLow
	cases := []struct {
		name         string
		o            PreviewOutput
		counts       WarningCounts
		migrationLog bool
		want         string
	}{
		{"high, some new", PreviewOutput{rule: warning.RuleHigh}, counts(map[warning.Level]int{high: 5, low: 1}, map[warning.Level]int{high: 4}), false, "⛔ **5 High warnings are open**, 4 of them new in this run"},
		{"high, all new", PreviewOutput{rule: warning.RuleHigh}, counts(map[warning.Level]int{high: 2}, map[warning.Level]int{high: 2}), false, "⛔ **2 High warnings are open**, all new in this run"},
		{"one high, new", PreviewOutput{rule: warning.RuleHigh}, counts(map[warning.Level]int{high: 1}, map[warning.Level]int{high: 1}), false, "⛔ **1 High warning is open**, new in this run"},
		{"medium, none new", PreviewOutput{rule: warning.RuleMedium}, counts(map[warning.Level]int{medium: 1}, nil), false, "⚠️ **1 Medium warning is open**"},
		{"production unread", PreviewOutput{rule: warning.RuleProductionUnread}, counts(nil, nil), false, productionUnreachable},
		{"low only", PreviewOutput{}, counts(map[warning.Level]int{low: 1}, nil), false, "✅ **No High or Medium warning is open**"},
		{"nothing", PreviewOutput{}, counts(nil, nil), false, "✅ **No warning is open**"},
		{"migration log", PreviewOutput{rule: warning.RuleMigrationFailed, Error: "exit status 1"}, counts(nil, nil), true, "💥 **The migration failed**, see the log below"},
		{"no migration log", PreviewOutput{rule: warning.RuleMigrationFailed, Error: "exit status 1\nmore"}, counts(nil, nil), false, "💥 **The migration failed**: `exit status 1`"},
		{"step failed", PreviewOutput{rule: warning.RuleStepFailed, FailedStep: StepMetricsCapture, Error: "timeout"}, counts(nil, nil), false, "💥 **The preview failed while capturing metrics**: `timeout`"},
	}
	for _, tc := range cases {
		assert.Equal(t, tc.want, tc.o.reason(tc.counts, tc.migrationLog), tc.name)
	}
}

func TestDescription_ProductionUnreachable(t *testing.T) {
	t.Parallel()
	lines := func(o PreviewOutput) []string { return o.description(WarningCounts{}, false) }
	refused := OutputProduction{Error: "dial tcp: connection refused\nmore detail"}
	const line = productionUnreachable + "<br>`dial tcp: connection refused`"
	assert.Contains(t, lines(PreviewOutput{rule: warning.RuleHigh, Production: refused}), line, "its own line next to another reason, the first line of the error under it")
	assert.Equal(t, line, lines(PreviewOutput{rule: warning.RuleProductionUnread, Production: refused})[0], "as the reason too")
	assert.Equal(t, 1, strings.Count(strings.Join(lines(PreviewOutput{rule: warning.RuleProductionUnread, Production: refused}), "\n"), "Production unreachable"), "not repeated when it is the reason")
	assert.NotContains(t, lines(PreviewOutput{rule: warning.RuleStepFailed}), productionUnreachable, "a step that failed before production was read says nothing about it")
	assert.Contains(t, lines(PreviewOutput{rule: warning.RuleStepFailed, Production: refused}), line, "one that failed after production was left out still says so")
}

func TestStatsWindowLine(t *testing.T) {
	t.Parallel()
	metrics := NewOutputDatabaseMetrics()
	metrics.Prod.StatsWindowSeconds = 252
	o := PreviewOutput{Production: OutputProduction{StatsRead: true}, Migration: &OutputDatabaseMigration{Metrics: metrics}}
	assert.Equal(t, "⏱️ **Production traffic not measured**: its statistics only cover the last 4m12s (minimum 1h) since a restart or a stats reset, traffic is graded on pins and defaults",
		o.statsWindowLine())
	assert.Contains(t, o.description(WarningCounts{}, false), o.statsWindowLine())

	thresholds := grade.Default()
	thresholds.MinStatsWindow = 90 * time.Minute
	metrics.Grading = &thresholds
	assert.Contains(t, o.statsWindowLine(), "(minimum 1h30m)", "the configured minimum")

	metrics.Prod.StatsWindowSeconds = weekSeconds
	assert.Empty(t, o.statsWindowLine(), "a window long enough")
	metrics.Prod.StatsWindowSeconds = 0
	o.Production.StatsRead = false
	assert.Empty(t, o.statsWindowLine(), "production unreachable says so on its own line")
	o.Production.StatsRead, o.Migration = true, nil
	assert.Empty(t, o.statsWindowLine(), "the run stopped before the metrics")
}

func TestDurationPretty(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "0s", durationPretty(0))
	assert.Equal(t, "45s", durationPretty(45*time.Second+300*time.Millisecond))
	assert.Equal(t, "4m12s", durationPretty(252*time.Second))
	assert.Equal(t, "4m", durationPretty(4*time.Minute))
	assert.Equal(t, "1h", durationPretty(time.Hour))
	assert.Equal(t, "1h30m", durationPretty(90*time.Minute))
	assert.Equal(t, "1h0m5s", durationPretty(time.Hour+5*time.Second))
}

func TestVersionLine(t *testing.T) {
	t.Parallel()
	analysis := &pgcontract.MigrationAnalysis{Statements: make([]pgcontract.StatementAnalysis, 1), Versions: pgcontract.AtLeast(16)}
	migration := &OutputDatabaseMigration{Count: 2, Metrics: &OutputDatabaseMetrics{Analysis: analysis}}

	o := PreviewOutput{Production: OutputProduction{ServerVersion: "16.10"}, Migration: migration}
	assert.Equal(t, "🐘 PostgreSQL **16.10** · 2 migrations · 1 statement", o.versionLine())

	o.Production.ServerVersion = ""
	assert.Equal(t, "🐘 PostgreSQL version unknown, statements checked against 16–18 · 2 migrations · 1 statement", o.versionLine())
	analysis.Versions = pgcontract.Between(17, 17)
	assert.Contains(t, o.versionLine(), "checked against 17 ·")
	migration.Metrics = nil
	assert.Equal(t, "🐘 PostgreSQL version unknown · 2 migrations", o.versionLine())

	o.Migration = nil
	assert.Empty(t, o.versionLine(), "the run stopped before knowing anything")
}

func TestStorageLines_NegativeSize(t *testing.T) {
	t.Parallel()
	o := PreviewOutput{Migration: &OutputDatabaseMigration{Metrics: &OutputDatabaseMetrics{Storage: OutputDatabaseStorageMetrics{
		InitialSize: 3 << 20, FinalSize: 2 << 20, WALDelta: 1 << 20, EstimatedProdSizeDelta: new(int64(-5 << 20)),
	}}}}
	assert.Equal(t, []string{
		"📦 Database size **-1.0 MiB** on the preview, ≈ **-5.0 MiB** on production",
		"📝 WAL generated **1.0 MiB** on the preview, no production estimate",
	}, o.storageLines())
}

func TestQueryPlans_Order(t *testing.T) {
	t.Parallel()
	rows, details := queryPlans(map[string][]OutputDatabaseExplainQuery{
		"b.sql":                       {{Query: "SELECT 1", Change: ExplainChangeSame}, {Query: "SELECT 2"}},
		"a.sql":                       {{Query: "SELECT 3", Change: ExplainChangeError}, {Query: "SELECT 4", Change: ExplainChangeNew}},
		ExplainSourcePgStatStatements: {{Query: "SELECT 5", Change: ExplainChangeImprovement}},
	})
	var got []string
	for _, r := range rows {
		got = append(got, r.Source+" "+r.Change)
	}
	assert.Equal(t, []string{"`a.sql` ❌ Error", "`a.sql` 🆕 New", "pg_stat_statements 🟢 Improvement", "`b.sql` ⚪ Same", "`b.sql` —"}, got)
	assert.Empty(t, details, "no query regressed or broke")
}

func TestFence(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "```sql\nSELECT 1\n```", fence("sql", "SELECT 1\n"))
	assert.Equal(t, "````\na ``` b\n````", fence("", "a ``` b"))
}

func TestRatePretty(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "0", ratePretty(0))
	assert.Equal(t, "0.3", ratePretty(0.3))
	assert.Equal(t, "420", ratePretty(420.4))
	assert.Equal(t, "1.9K", ratePretty(1_900))
}

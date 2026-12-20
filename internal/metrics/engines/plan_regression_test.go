package engines

import (
	"apercu-cli/helper"
	metricshelper "apercu-cli/helper/metrics"
	"apercu-cli/helper/warning"
	"apercu-cli/output"
	"errors"
	"fmt"
	"testing"

	"github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// scan is a plan node scanning a relation with the given node type.
func scan(nodeType, schema, relation string) metricshelper.Plan {
	return metricshelper.Plan{NodeType: nodeType, Schema: schema, RelationName: relation}
}

// scanNode builds a single-node plan that scans a relation with the given node type.
func scanNode(nodeType, schema, relation string) *metricshelper.ExplainResult {
	return &metricshelper.ExplainResult{Plan: scan(nodeType, schema, relation)}
}

// sortOver wraps a child relation scan in a Sort node over the given keys.
func sortOver(keys []string, child metricshelper.Plan) *metricshelper.ExplainResult {
	return &metricshelper.ExplainResult{
		Plan: metricshelper.Plan{
			NodeType: "Sort",
			SortKey:  keys,
			Plans:    []metricshelper.Plan{child},
		},
	}
}

func statsWith(schema, table string, rows int64) metricshelper.DatabaseMetrics {
	return metricshelper.DatabaseMetrics{
		TablesMetrics: map[helper.FullRelationName]metricshelper.TableMetrics{
			{Schema: schema, Table: table}: {RowCount: rows},
		},
	}
}

func TestAnalyzePlanRegression_ScanDegradationSeverityByRows(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		rows     int64
		known    bool
		expected warning.Level
	}{
		{"big table is high", bigTableRows, true, warning.WarningLevelHigh},
		{"mid table is medium", midTableRows, true, warning.WarningLevelMedium},
		{"small table is low", 100, true, warning.WarningLevelLow},
		{"unknown table is medium", 0, false, warning.WarningLevelMedium},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			pre := scanNode("Index Scan", "public", "users")
			post := scanNode("Seq Scan", "public", "users")

			var stats metricshelper.DatabaseMetrics
			if tt.known {
				stats = statsWith("public", "users", tt.rows)
			}

			regressions := analyzePlanRegression(pre, post, stats)

			require.Len(t, regressions, 1)
			assert.Equal(t, PlanScanRegressions, regressions[0].Kind)
			assert.Equal(t, "Index Scan", regressions[0].Before)
			assert.Equal(t, "Seq Scan", regressions[0].After)
			assert.Equal(t, tt.expected, regressions[0].Severity)
		})
	}
}

func TestAnalyzePlanRegression_IndexOnlyToIndexIsLow(t *testing.T) {
	t.Parallel()

	pre := scanNode("Index Only Scan", "public", "users")
	post := scanNode("Index Scan", "public", "users")

	regressions := analyzePlanRegression(pre, post, statsWith("public", "users", bigTableRows))

	require.Len(t, regressions, 1)
	assert.Equal(t, warning.WarningLevelLow, regressions[0].Severity)
}

func TestAnalyzePlanRegression_ImprovementNotFlagged(t *testing.T) {
	t.Parallel()

	pre := scanNode("Seq Scan", "public", "users")
	post := scanNode("Index Scan", "public", "users")

	regressions := analyzePlanRegression(pre, post, statsWith("public", "users", bigTableRows))

	assert.Empty(t, regressions)
}

func TestAnalyzePlanRegression_IdenticalPlanNoRegression(t *testing.T) {
	t.Parallel()

	pre := scanNode("Index Scan", "public", "users")
	post := scanNode("Index Scan", "public", "users")

	regressions := analyzePlanRegression(pre, post, statsWith("public", "users", bigTableRows))

	assert.Empty(t, regressions)
}

func TestAnalyzePlanRegression_NewSortIsLostOrdering(t *testing.T) {
	t.Parallel()

	// Pre: ordering came from an index scan, no Sort node.
	pre := scanNode("Index Scan", "public", "users")
	// Post: a Sort node appears over the same relation scan.
	post := sortOver([]string{"users.created_at"}, scan("Seq Scan", "public", "users"))

	regressions := analyzePlanRegression(pre, post, statsWith("public", "users", 100))

	// Expect both a scan degradation (index->seq) and a lost-ordering finding.
	var kinds []PlanRegressionsKind
	for _, r := range regressions {
		kinds = append(kinds, r.Kind)
	}
	assert.Contains(t, kinds, PlanScanRegressions)
	assert.Contains(t, kinds, PlanOrderingRegressions)

	for _, r := range regressions {
		if r.Kind == PlanOrderingRegressions {
			assert.Equal(t, warning.WarningLevelMedium, r.Severity)
		}
	}
}

func TestAnalyzePlanRegression_RelationOnlyInPostIgnored(t *testing.T) {
	t.Parallel()

	// A relation that only appears post-migration cannot be a degradation
	// (nothing to compare against).
	pre := scanNode("Index Scan", "public", "users")
	post := scanNode("Seq Scan", "public", "orders")

	regressions := analyzePlanRegression(pre, post, statsWith("public", "orders", bigTableRows))

	assert.Empty(t, regressions)
}

// joinOf is a plan joining the given child nodes.
func joinOf(children ...metricshelper.Plan) *metricshelper.ExplainResult {
	return &metricshelper.ExplainResult{Plan: metricshelper.Plan{NodeType: "Nested Loop", Plans: children}}
}

func okRun(res *metricshelper.ExplainResult) *output.OutputDatabaseMigrationExplainQueryRun {
	return &output.OutputDatabaseMigrationExplainQueryRun{ExplainedQuery: res}
}

// usersRun is a successful EXPLAIN scanning public.users with the given node type.
func usersRun(nodeType string) *output.OutputDatabaseMigrationExplainQueryRun {
	return okRun(scanNode(nodeType, "public", "users"))
}

func failedRun(msg string) *output.OutputDatabaseMigrationExplainQueryRun {
	return &output.OutputDatabaseMigrationExplainQueryRun{Error: msg}
}

func TestPlanChange(t *testing.T) {
	t.Parallel()

	usersSeq := scan("Seq Scan", "public", "users")
	usersIndex := scan("Index Scan", "public", "users")

	tests := []struct {
		name     string
		pre      *output.OutputDatabaseMigrationExplainQueryRun
		post     *output.OutputDatabaseMigrationExplainQueryRun
		expected output.ExplainChange
	}{
		{"better scan is an improvement", usersRun("Seq Scan"), usersRun("Index Scan"), output.ExplainChangeImprovement},
		{"removed sort is an improvement", okRun(sortOver([]string{"users.created_at"}, usersSeq)), usersRun("Seq Scan"), output.ExplainChangeImprovement},
		{"identical plans are the same", usersRun("Index Scan"), usersRun("Index Scan"), output.ExplainChangeSame},
		{"seq to bitmap is the same, as bitmap to seq is no regression", usersRun("Seq Scan"), usersRun("Bitmap Heap Scan"), output.ExplainChangeSame},
		{"worse scan is a regression", usersRun("Index Scan"), usersRun("Seq Scan"), output.ExplainChangeRegression},
		{
			"regression wins over an improvement",
			okRun(joinOf(usersIndex, scan("Seq Scan", "public", "orders"))),
			okRun(joinOf(usersSeq, scan("Index Scan", "public", "orders"))),
			output.ExplainChangeRegression,
		},
		{"post failing only is bricked", usersRun("Index Scan"), failedRun("boom"), output.ExplainChangeBricked},
		{"pre failing only is new", failedRun("boom"), usersRun("Index Scan"), output.ExplainChangeNew},
		{"both failing is an error", failedRun("boom"), failedRun("boom"), output.ExplainChangeError},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			change, regressions := planChange(tt.pre, tt.post, statsWith("public", "users", bigTableRows))

			assert.Equal(t, tt.expected, change)
			if change == output.ExplainChangeRegression {
				assert.NotEmpty(t, regressions)
			} else {
				assert.Empty(t, regressions)
			}
		})
	}
}

func TestAnalyzeAndAttach(t *testing.T) {
	t.Parallel()

	const (
		source = "queries/users.sql"
		query  = "SELECT email FROM users"
	)

	tests := []struct {
		name       string
		pre        *output.OutputDatabaseMigrationExplainQueryRun
		post       *output.OutputDatabaseMigrationExplainQueryRun
		change     output.ExplainChange
		regression bool
		texts      []string
	}{
		{"bricked", usersRun("Index Scan"), failedRun(`column "email" does not exist`), output.ExplainChangeBricked, true, []string{`Query fails after the migration: column "email" does not exist`}},
		{"regression", usersRun("Index Scan"), usersRun("Seq Scan"), output.ExplainChangeRegression, true, []string{"Plan scan regression on public.users: Index Scan -> Seq Scan"}},
		{"error raises nothing", failedRun("boom"), failedRun("boom"), output.ExplainChangeError, false, nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := warning.NewWarningStore()
			e := &ExplainQueryEngine{warningStore: store}
			out := &output.OutputDatabaseExplainQuery{Query: query, PreMigrationRun: tt.pre, PostMigrationRun: tt.post}

			e.analyzeAndAttach(source, out)

			assert.Equal(t, tt.change, out.Change)
			assert.Equal(t, tt.regression, out.Regression)

			var texts []string
			for _, w := range store.GetWarnings() {
				texts = append(texts, w.GetText())

				linked, ok := w.(warning.ExplainLinked)
				require.True(t, ok, "plan warnings are linked to their query")
				gotSource, gotQuery := linked.GetExplainQuery()
				assert.Equal(t, source, gotSource)
				assert.Equal(t, query, gotQuery)
			}
			assert.Equal(t, tt.texts, texts)
		})
	}
}

func TestExplainError(t *testing.T) {
	t.Parallel()

	serverErr := fmt.Errorf("explain query failed: %w", &pq.Error{Message: `column "email" does not exist`})
	assert.Equal(t, `column "email" does not exist`, explainError(serverErr))

	assert.Equal(t, "explain returned no results", explainError(errors.New("explain returned no results")))
}

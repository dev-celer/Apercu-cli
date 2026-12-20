package engines

import (
	"apercu-cli/helper/warning"
	"apercu-cli/internal/pgclassify/validate"
	"apercu-cli/internal/pgcontract"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fullCodes is the full code of every warning, in order.
func fullCodes(warnings []warning.Warning) []string {
	out := make([]string, 0, len(warnings))
	for _, w := range warnings {
		out = append(out, w.GetFullCode())
	}
	return out
}

// Version-gate errors become warnings like graded findings; the other errors are only reported.
func TestAddAnalysisWarnings(t *testing.T) {
	t.Parallel()

	orders := pgcontract.NewRelation("public", "orders", pgcontract.RelationKindTable)
	users := pgcontract.NewRelation("public", "users", pgcontract.RelationKindTable)
	analysis := pgcontract.MigrationAnalysis{Statements: []pgcontract.StatementAnalysis{
		{
			RawSQL: "CREATE INDEX orders_total_idx ON public.orders (total)",
			Findings: []pgcontract.Finding{{
				Code: validate.QueueRiskCode, Severity: pgcontract.SeverityWarn, Level: pgcontract.LevelHigh,
				Targets: []pgcontract.Target{{Relation: orders, Lock: pgcontract.LockShare}},
			}},
		},
		{
			RawSQL: "VACUUM ONLY public.orders, public.users",
			Errors: []pgcontract.Error{{Code: validate.GateCode, Message: "VACUUM ONLY requires PostgreSQL 18, production runs 17",
				Relations: []pgcontract.Relation{orders, users}}},
		},
		{
			RawSQL: "ALTER TABLE public.events SET UNLOGGED",
			Errors: []pgcontract.Error{{Code: "R-AT-LOGGED", Message: "refused"}},
		},
	}}

	store := warning.NewWarningStore()
	addAnalysisWarnings(&analysis, store)

	assert.Equal(t, []string{"V-01.public.orders"}, fullCodes(analysis.Statements[0].Warnings))
	assert.Equal(t, []string{"V-02.public.orders", "V-02.public.users"}, fullCodes(analysis.Statements[1].Warnings))
	assert.Empty(t, analysis.Statements[2].Warnings, "only the version gate's errors become warnings")

	require.Len(t, store.Warnings, 3)
	gate := store.Warnings[1]
	assert.IsType(t, &warning.ErrorWarning{}, gate)
	assert.Equal(t, warning.WarningLevelHigh, gate.GetLevel())
}

package warning

import (
	"apercu-cli/internal/pgcontract"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestDecide(t *testing.T) {
	t.Parallel()

	low := ordersWarning(pgcontract.LevelLow, "q")
	medium := ordersWarning(pgcontract.LevelMedium, "q")
	high := ordersWarning(pgcontract.LevelHigh, "q")
	prod := RunOutcome{ProductionRead: true}

	cases := []struct {
		name     string
		reported []Warning
		run      RunOutcome
		want     Decision
		rule     Rule
	}{
		{"no warning", nil, prod, DecisionSafe, RuleNone},
		{"low only", []Warning{low}, prod, DecisionSafe, RuleNone},
		{"medium", []Warning{low, medium}, prod, DecisionReview, RuleMedium},
		{"production unread", []Warning{low}, RunOutcome{}, DecisionReview, RuleProductionUnread},
		{"medium beats production unread", []Warning{medium}, RunOutcome{}, DecisionReview, RuleMedium},
		{"high", []Warning{medium, high}, prod, DecisionUnsafe, RuleHigh},
		{"high beats production unread", []Warning{high}, RunOutcome{}, DecisionUnsafe, RuleHigh},
		{"migration failed without warnings", nil, RunOutcome{MigrationFailed: true, ProductionRead: true}, DecisionUnsafe, RuleMigrationFailed},
		{"migration failed beats high", []Warning{high}, RunOutcome{MigrationFailed: true, ProductionRead: true}, DecisionUnsafe, RuleMigrationFailed},
		{"failed step beats high", []Warning{high}, RunOutcome{StepFailed: true, ProductionRead: true}, DecisionFailed, RuleStepFailed},
		{"failed step beats production unread", nil, RunOutcome{StepFailed: true}, DecisionFailed, RuleStepFailed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			decision, rule := Decide(tc.reported, tc.run)
			assert.Equal(t, tc.want, decision)
			assert.Equal(t, tc.rule, rule)
		})
	}
}

func TestImprovementAvailable(t *testing.T) {
	t.Parallel()

	f := newTestFinding(pgcontract.LevelHigh, findingOrders)
	f.Recommendation = "do it the safe way"
	recommended := NewFindingWarnings(f, "q")[0]
	without := ordersWarning(pgcontract.LevelHigh, "q")
	notRecommended := NewStateFileWarning("/tmp/x")

	assert.True(t, ImprovementAvailable([]Warning{notRecommended, recommended}))
	assert.False(t, ImprovementAvailable([]Warning{without, notRecommended}), "an empty recommendation is none")
	assert.False(t, ImprovementAvailable(nil))
}

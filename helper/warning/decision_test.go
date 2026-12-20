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
	}{
		{"no warning", nil, prod, DecisionSafe},
		{"low only", []Warning{low}, prod, DecisionSafe},
		{"medium", []Warning{low, medium}, prod, DecisionReview},
		{"production unread", []Warning{low}, RunOutcome{}, DecisionReview},
		{"high", []Warning{medium, high}, prod, DecisionUnsafe},
		{"high beats production unread", []Warning{high}, RunOutcome{}, DecisionUnsafe},
		{"migration failed without warnings", nil, RunOutcome{MigrationFailed: true, ProductionRead: true}, DecisionUnsafe},
		{"failed step beats high", []Warning{high}, RunOutcome{StepFailed: true, ProductionRead: true}, DecisionFailed},
		{"failed step beats production unread", nil, RunOutcome{StepFailed: true}, DecisionFailed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, Decide(tc.reported, tc.run))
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

package warning

import "slices"

// Decision is the merge verdict of a run.
type Decision string

const (
	DecisionSafe   Decision = "safe"
	DecisionReview Decision = "review"
	DecisionUnsafe Decision = "unsafe"
	// A step other than the migration stopped the run, so nothing can be said about the migration
	DecisionFailed Decision = "failed"
)

// RunOutcome is what the decision needs from a run besides its reported warnings.
type RunOutcome struct {
	// A step other than the migration stopped the run
	StepFailed      bool
	MigrationFailed bool
	ProductionRead  bool
}

// Rule is the rule of Decide that gave the decision, so a report can explain it.
type Rule uint8

const (
	// RuleNone is a run with no failure, no High or Medium warning, and production read
	RuleNone Rule = iota
	RuleStepFailed
	RuleMigrationFailed
	RuleHigh
	RuleMedium
	RuleProductionUnread
)

// Decide returns the decision for a run's reported warnings and the rule that gave it, first matching rule wins.
func Decide(reported []Warning, run RunOutcome) (Decision, Rule) {
	switch {
	case run.StepFailed:
		return DecisionFailed, RuleStepFailed
	case run.MigrationFailed:
		return DecisionUnsafe, RuleMigrationFailed
	case hasLevel(reported, WarningLevelHigh):
		return DecisionUnsafe, RuleHigh
	case hasLevel(reported, WarningLevelMedium):
		return DecisionReview, RuleMedium
	case !run.ProductionRead:
		return DecisionReview, RuleProductionUnread
	}
	return DecisionSafe, RuleNone
}

// ImprovementAvailable reports whether a reported warning carries a recommendation.
func ImprovementAvailable(reported []Warning) bool {
	return slices.ContainsFunc(reported, func(w Warning) bool {
		r, ok := w.(Recommended)
		return ok && r.GetRecommendation() != ""
	})
}

func hasLevel(ws []Warning, level Level) bool {
	return slices.ContainsFunc(ws, func(w Warning) bool { return w.GetLevel() == level })
}

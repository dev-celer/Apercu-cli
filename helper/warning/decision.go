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

// Decide returns the decision for a run's reported warnings, first matching rule wins.
func Decide(reported []Warning, run RunOutcome) Decision {
	switch {
	case run.StepFailed:
		return DecisionFailed
	case run.MigrationFailed || hasLevel(reported, WarningLevelHigh):
		return DecisionUnsafe
	case hasLevel(reported, WarningLevelMedium) || !run.ProductionRead:
		return DecisionReview
	}
	return DecisionSafe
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

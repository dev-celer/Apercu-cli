package output

import (
	"apercu-cli/internal/pgcontract"
	"fmt"
	"strings"
)

// AnalysisError is a statement that can't run as written, or a finding the classifier reported as an error.
type AnalysisError struct {
	Code    string
	Message string
	SQL     string
}

// AnalysisNote is a finding that wasn't turned into a warning: informational, or that couldn't be graded.
type AnalysisNote struct {
	Code    string
	Message string
	Targets string
}

// AnalysisLock is one relation a statement locks, and for how many statements the lock is held.
type AnalysisLock struct {
	Statement int
	Command   string
	Relation  string
	Lock      string
	HeldFor   string
}

// analysisErrors is every error of the migration, in statement order.
func analysisErrors(analysis *pgcontract.MigrationAnalysis) []AnalysisError {
	if analysis == nil {
		return nil
	}
	var out []AnalysisError
	for _, statement := range analysis.Statements {
		for _, e := range statement.Errors {
			out = append(out, AnalysisError{Code: string(e.Code), Message: tableCell(errorMessage(e)), SQL: tableCell(statement.RawSQL)})
		}
		for _, f := range statement.Findings {
			if f.Severity == pgcontract.SeverityError {
				out = append(out, AnalysisError{Code: string(f.Code), Message: tableCell(f.Message), SQL: tableCell(statement.RawSQL)})
			}
		}
	}
	return out
}

func errorMessage(e pgcontract.Error) string {
	if e.Versions.IsUnbounded() {
		return e.Message
	}
	return fmt.Sprintf("%s (valid on PostgreSQL %s)", e.Message, e.Versions)
}

// analysisNotes is every finding the warnings don't cover: Info, and Warn findings production couldn't grade.
func analysisNotes(analysis *pgcontract.MigrationAnalysis) []AnalysisNote {
	if analysis == nil {
		return nil
	}
	var out []AnalysisNote
	for _, statement := range analysis.Statements {
		for _, f := range statement.Findings {
			ungraded := f.Severity == pgcontract.SeverityWarn && !f.Level.Decided()
			if f.Severity != pgcontract.SeverityInfo && !ungraded {
				continue
			}
			out = append(out, AnalysisNote{Code: string(f.Code), Message: tableCell(f.Message), Targets: findingTargets(f)})
		}
	}
	return out
}

// findingTargets lists the distinct relations of a finding.
func findingTargets(f pgcontract.Finding) string {
	var names []string
	seen := map[string]bool{}
	for _, t := range f.Targets {
		name := t.Relation.String()
		if seen[name] {
			continue
		}
		seen[name] = true
		names = append(names, name)
	}
	return strings.Join(names, ", ")
}

// analysisLocks is every lock the migration takes, with the window it is held over when its transaction runs on.
func analysisLocks(analysis *pgcontract.MigrationAnalysis) []AnalysisLock {
	if analysis == nil {
		return nil
	}
	var out []AnalysisLock
	for i, statement := range analysis.Statements {
		for _, locked := range statement.LockedRelations() {
			out = append(out, AnalysisLock{
				Statement: i + 1,
				Command:   string(statement.Command),
				Relation:  locked.Relation.String(),
				Lock:      locked.Lock.String(),
				HeldFor:   heldFor(analysis.Envelopes, i, locked.Relation),
			})
		}
	}
	return out
}

func heldFor(envelopes []pgcontract.LockEnvelope, statement int, relation pgcontract.Relation) string {
	for _, envelope := range envelopes {
		if envelope.OpenedBy != statement || envelope.Relation != relation {
			continue
		}
		if envelope.Covered {
			return "already held"
		}
		return fmt.Sprintf("%d statement(s)", envelope.StatementsWindow)
	}
	return "1 statement(s)"
}

// analysisVersions is the PostgreSQL versions the migration runs on: the production one when it is known.
func analysisVersions(analysis *pgcontract.MigrationAnalysis) string {
	if analysis == nil || len(analysis.Statements) == 0 {
		return ""
	}
	if analysis.Versions.IsEmpty() {
		return "no supported PostgreSQL version"
	}
	return "PostgreSQL " + analysis.Versions.String()
}

// tableCell keeps a value on a single markdown table cell.
func tableCell(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	return strings.ReplaceAll(s, "|", `\|`)
}

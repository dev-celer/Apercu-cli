package pgclassify

import (
	"fmt"
	"slices"
	"strings"

	"apercu-cli/internal/pgcatalog"
	"apercu-cli/internal/pgclassify/grade"
	"apercu-cli/internal/pgclassify/stmt"
	"apercu-cli/internal/pgclassify/validate"
	"apercu-cli/internal/pgcontract"
)

// heldLockExposure raises a finding for every relation the transaction already holds under a blocking lock while the
// statement scans, rewrites or writes rows to a relation: the held relation stays blocked as long as the statement runs.
//
// The level is graded on the statement workload and the held relation traffic. A relation is raised again in the same
// transaction only when its level increases over what the earlier statements raised, and not when the statement already
// warns on it at that level.
func heldLockExposure(state *pgcatalog.State, thresholds grade.Thresholds, statement pgcontract.StatementAnalysis, view stmt.View,
	held map[pgcontract.Relation]pgcontract.LockSet, earlier []pgcontract.StatementAnalysis) []pgcontract.Finding {
	if statement.HasErrors() {
		return nil
	}

	type blocking struct {
		relation pgcontract.Relation
		lock     pgcontract.Lock
		info     pgcatalog.RelationInfo
	}
	var candidates []blocking
	for relation, locks := range held {
		lock := pgcontract.MaxLock(locks.Locks()...)
		if !lock.IsReadBlocking() && !lock.IsWriteBlocking() {
			continue
		}
		info, found := state.Find(relation.Name)
		if !found || info.Origin == pgcatalog.OriginCreated {
			continue
		}
		candidates = append(candidates, blocking{relation, lock, info})
	}
	if len(candidates) == 0 {
		return nil
	}
	workload, driver := statementWorkload(state, thresholds, statement, view)
	if workload == pgcontract.WorkloadNone {
		return nil
	}
	slices.SortFunc(candidates, func(a, b blocking) int {
		return strings.Compare(a.relation.Name.String(), b.relation.Name.String())
	})

	var out []pgcontract.Finding
	for _, candidate := range candidates {
		relation, lock := candidate.relation, candidate.lock
		traffic, ok := targetTraffic(state, candidate.info, thresholds.Pin(pinName(candidate.info)), lock, thresholds)
		if !ok {
			continue
		}
		level := pgcontract.GradeLevel(workload, traffic)
		if !level.Decided() || level <= raisedLevel(earlier, relation) || warnsOn(statement, relation, level) {
			continue
		}

		out = append(out, pgcontract.Finding{
			Code:     validate.HeldLockExposureCode,
			Severity: pgcontract.SeverityWarn,
			Level:    level,
			// LockNone keeps the held relation out of the statement's own locks: the transaction took it earlier.
			Targets: []pgcontract.Target{{Relation: relation, Lock: pgcontract.LockNone, OpKind: pgcontract.OpKindNone, Role: pgcontract.TargetRoleImplicit}},
			Message: fmt.Sprintf("%s stays locked in %s by the transaction while this statement %s %s (%s workload), blocking %s on a %s relation until the transaction ends",
				relation, lock, opVerb(driver.OpKind, statement.Command), driver.Relation, workload, blockedActivity(lock), traffic),
		})
	}
	return out
}

// statementWorkload is the heaviest scan, rewrite or DML workload of the statement and the target doing it,
// WorkloadNone when the statement does none or what it is graded on is missing.
func statementWorkload(state *pgcatalog.State, thresholds grade.Thresholds, statement pgcontract.StatementAnalysis, view stmt.View) (pgcontract.Workload, pgcontract.Target) {
	var (
		heaviest pgcontract.Workload
		driver   pgcontract.Target
	)
	for _, finding := range statement.Findings {
		for _, target := range finding.Targets {
			if !target.OpKind.ScalesWithTableSize() {
				continue
			}
			info, found := state.Find(target.Relation.Name)
			if !found {
				continue
			}
			workload, ok := targetWorkload(info, thresholds.Pin(pinName(info)), target.OpKind, thresholds)
			if ok && workload > heaviest {
				heaviest, driver = workload, target
			}
		}
	}
	if workload, target, ok := dmlWorkload(state, thresholds, statement, view); ok && workload > heaviest {
		heaviest, driver = workload, target
	}
	return heaviest, driver
}

// raisedLevel is the highest level a held lock finding was raised at on the relation by the earlier statements of the
// transaction.
func raisedLevel(earlier []pgcontract.StatementAnalysis, relation pgcontract.Relation) pgcontract.Level {
	var raised pgcontract.Level
	for _, statement := range earlier {
		for _, finding := range statement.Findings {
			if finding.Code == validate.HeldLockExposureCode && finding.Targets[0].Relation == relation {
				raised = max(raised, finding.Level)
			}
		}
	}
	return raised
}

// warnsOn reports whether the statement already has a warning on the relation at the level or above.
func warnsOn(statement pgcontract.StatementAnalysis, relation pgcontract.Relation, level pgcontract.Level) bool {
	for _, finding := range statement.Findings {
		if finding.Severity != pgcontract.SeverityWarn || finding.Level < level {
			continue
		}
		if slices.ContainsFunc(finding.Targets, func(target pgcontract.Target) bool { return target.Relation.Name == relation.Name }) {
			return true
		}
	}
	return false
}

func opVerb(op pgcontract.OpKind, command pgcontract.Command) string {
	switch op {
	case pgcontract.OpKindRewrite:
		return "rewrites"
	case pgcontract.OpKindDML:
		if verb, ok := dmlVerbs[command]; ok {
			return verb
		}
		return "writes to"
	default:
		return "scans"
	}
}

var dmlVerbs = map[pgcontract.Command]string{
	"INSERT":    "inserts into",
	"UPDATE":    "updates",
	"DELETE":    "deletes from",
	"MERGE":     "merges into",
	"COPY FROM": "copies into",
}

func blockedActivity(lock pgcontract.Lock) string {
	if lock.IsReadBlocking() {
		return "reads and writes"
	}
	return "writes"
}

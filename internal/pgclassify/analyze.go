// Package pgclassify turns the statement IR into the locks and findings a migration is graded on.
package pgclassify

import (
	"slices"

	"apercu-cli/helper"
	"apercu-cli/internal/pgcatalog"
	"apercu-cli/internal/pgclassify/grade"
	"apercu-cli/internal/pgclassify/validate"
	"apercu-cli/internal/pgcontract"
	"apercu-cli/internal/pgparse"
	"apercu-cli/internal/pgparse/ir"
)

// Analyze is the migration pipeline's entry point. It parses every event, classifies the statements
func Analyze(catalog *pgcatalog.Catalog, events []pgcontract.QueryEvent) pgcontract.MigrationAnalysis {
	return AnalyzeWith(catalog, grade.Default(), events)
}

// AnalyzeWith is Analyze with the thresholds the finding levels are graded on.
func AnalyzeWith(catalog *pgcatalog.Catalog, thresholds grade.Thresholds, events []pgcontract.QueryEvent) pgcontract.MigrationAnalysis {
	classifier := NewClassifier(catalog)
	intake := parseEvents(events)

	analysis := pgcontract.MigrationAnalysis{Versions: catalog.VersionRange()}
	var tracker envelopeTracker
	for i, source := range intake {
		statement, view := classifier.NextInCycle(source.statement, source.cycle, source.rowsAffected)
		statement.Cycle = source.cycle
		levelGrading(classifier.State(), thresholds, statement.Findings)

		// The transaction's locks are read before the statement adds its own.
		tracker.begin(i, statement)
		statement.Findings = append(statement.Findings, heldLockExposure(classifier.State(), thresholds, statement, view, tracker.held, analysis.Statements[tracker.start:])...)
		tracker.add(i, statement)

		analysis.Versions = validate.MigrationVersions(analysis.Versions, source.statement, statement.Errors)
		analysis.Statements = append(analysis.Statements, statement)
	}
	analysis.Envelopes = tracker.finish(len(analysis.Statements))
	pruneCoveredUnboundedQueueRisk(analysis.Statements, analysis.Envelopes)
	return analysis
}

// pruneCoveredUnboundedQueueRisk drops findings for unbounded statement lock_timeout on statements that where covered.
func pruneCoveredUnboundedQueueRisk(statements []pgcontract.StatementAnalysis, envelopes []pgcontract.LockEnvelope) {
	covered := map[int]map[pgcontract.Relation]bool{}
	for _, envelope := range envelopes {
		if !envelope.Covered {
			continue
		}
		if covered[envelope.OpenedBy] == nil {
			covered[envelope.OpenedBy] = map[pgcontract.Relation]bool{}
		}
		covered[envelope.OpenedBy][envelope.Relation] = true
	}

	for index, held := range covered {
		findings := statements[index].Findings[:0]
		for _, finding := range statements[index].Findings {
			if finding.Code == validate.QueueRiskCode {
				finding.Targets = slices.DeleteFunc(finding.Targets, func(target pgcontract.Target) bool { return held[target.Relation] })
				if len(finding.Targets) == 0 {
					continue
				}
			}
			findings = append(findings, finding)
		}
		statements[index].Findings = findings
	}
}

// source is one parsed statement with metadata information.
type source struct {
	statement ir.Statement
	cycle     int
	// rowsAffected is the rows the statement touched on the preview, -1 when unknown.
	rowsAffected int64
}

// parseEvents parse every event into its statements, each one tagged with the cycle it ran under.
//
// The rows affected are only kept for an event holding one statement: the command tag is the last statement's.
func parseEvents(events []pgcontract.QueryEvent) []source {
	var intake []source
	for _, event := range events {
		parsed := pgparse.Parse(event.SQL)
		rowsAffected := int64(-1)
		if len(parsed) == 1 {
			rowsAffected = event.RowsAffected
		}
		for _, statement := range parsed {
			intake = append(intake, source{statement: statement, cycle: event.Cycle, rowsAffected: rowsAffected})
		}
	}
	return intake
}

// levelGrading set the finding level from the production workload and traffic of its targets.
//
// A finding graded below Low is information rather than a warning. A finding a target can't be graded for is left as is.
func levelGrading(state *pgcatalog.State, thresholds grade.Thresholds, findings []pgcontract.Finding) {
	for i, finding := range findings {
		// Handle per-finding decided level
		if finding.Level.Decided() || len(finding.Targets) == 0 {
			continue
		}
		levels := make([]pgcontract.Level, 0, len(finding.Targets))
		graded := true
		for _, target := range finding.Targets {
			level, ok := targetLevel(state, thresholds, target)
			if !ok {
				graded = false
				break
			}
			levels = append(levels, level)
		}
		if !graded {
			continue
		}

		level := pgcontract.MaxLevel(levels...)
		findings[i].Level = level
		if level.Decided() {
			findings[i].Severity = max(finding.Severity, pgcontract.SeverityWarn)
		} else if finding.Severity != pgcontract.SeverityError {
			findings[i].Severity = pgcontract.SeverityInfo
		}
	}
}

// targetLevel grades one target, false when production lacks what it is graded on.
func targetLevel(state *pgcatalog.State, thresholds grade.Thresholds, target pgcontract.Target) (pgcontract.Level, bool) {
	info, found := state.Find(target.Relation.Name)
	if !found {
		return pgcontract.LevelUnset, false
	}
	pin := thresholds.Pin(pinName(info))

	workload, ok := targetWorkload(info, pin, target.OpKind, thresholds)
	if !ok {
		return pgcontract.LevelUnset, false
	}
	if workload == pgcontract.WorkloadNone {
		return pgcontract.GradeLevel(workload, pgcontract.TrafficCold), true
	}

	traffic, ok := targetTraffic(state, info, pin, target.Lock, thresholds)
	if !ok {
		return pgcontract.LevelUnset, false
	}
	return pgcontract.GradeLevel(workload, traffic), true
}

// pinName is the name a relation is pinned under: its production name, or for a created one, its current name.
func pinName(info pgcatalog.RelationInfo) helper.FullRelationName {
	if info.Origin == pgcatalog.OriginExisting {
		return info.Relation.RelationName()
	}
	return info.Name
}

// targetWorkload is how much work the operation does on the relation. Relations created by the migration are empty.
func targetWorkload(info pgcatalog.RelationInfo, pin grade.Pin, op pgcontract.OpKind, thresholds grade.Thresholds) (pgcontract.Workload, bool) {
	measure := grade.MeasureOf(op)
	switch {
	case measure == grade.MeasureUngraded:
		return pgcontract.WorkloadNone, false
	case measure == grade.MeasureNone:
		return pgcontract.WorkloadNone, true
	case pin.Workload != nil:
		return *pin.Workload, true
	case info.Origin == pgcatalog.OriginCreated:
		return pgcontract.WorkloadNone, true
	}

	value := info.ProdRows
	bounds := thresholds.Rows
	if measure == grade.MeasureBytes {
		value, bounds = info.ProdBytes, thresholds.Bytes
	}
	if value < 0 {
		return pgcontract.WorkloadNone, false
	}
	return bounds.Workload(value), true
}

// targetTraffic is how busy the relation is for the activity the lock blocks. Relations created by the migration are cold.
func targetTraffic(state *pgcatalog.State, info pgcatalog.RelationInfo, pin grade.Pin, lock pgcontract.Lock, thresholds grade.Thresholds) (pgcontract.Traffic, bool) {
	if pin.Traffic != nil {
		return *pin.Traffic, true
	}
	if info.Origin == pgcatalog.OriginCreated {
		return pgcontract.TrafficCold, true
	}
	activity, ok := state.ProdActivity(info.Name)
	if !ok {
		return pgcontract.TrafficCold, false
	}

	traffic := pgcontract.TrafficCold
	if lock.IsReadBlocking() {
		traffic = pgcontract.MaxTraffic(traffic, thresholds.Reads.Traffic(activity.ReadsPerSecond))
	}
	if lock.IsWriteBlocking() {
		traffic = pgcontract.MaxTraffic(traffic, thresholds.Writes.Traffic(activity.WritesPerSecond))
	}
	return traffic, true
}

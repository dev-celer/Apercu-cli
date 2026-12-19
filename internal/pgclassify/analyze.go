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

// parseEvents parse every event into its statements, each one tagged with the cycle it ran under and the rows it touched.
func parseEvents(events []pgcontract.QueryEvent) []source {
	var intake []source
	for _, event := range events {
		parsed := pgparse.Parse(event.SQL)
		rows := eventRows(parsed, event)
		for i, statement := range parsed {
			intake = append(intake, source{statement: statement, cycle: event.Cycle, rowsAffected: rows[i]})
		}
	}
	return intake
}

// levelGrading set the finding level from the workload and traffic of its targets, and where they came from.
//
// A finding graded below Low is information rather than a warning. A finding with a target the grading does not cover
// is left as is.
func levelGrading(state *pgcatalog.State, thresholds grade.Thresholds, findings []pgcontract.Finding) {
	for i, finding := range findings {
		// Handle per-finding decided level
		if finding.Level.Decided() {
			continue
		}
		level, source := findingLevel(state, thresholds, finding.Targets)
		if source == pgcontract.GradingSourceUnset {
			continue
		}

		findings[i].Level = level
		findings[i].GradingSource = source
		if level.Decided() {
			findings[i].Severity = max(finding.Severity, pgcontract.SeverityWarn)
		} else if finding.Severity != pgcontract.SeverityError {
			findings[i].Severity = pgcontract.SeverityInfo
		}
	}
}

// findingLevel is the highest level of the targets and where their data points came from, GradingSourceUnset when
// there are no targets or the grading does not cover one of them.
func findingLevel(state *pgcatalog.State, thresholds grade.Thresholds, targets []pgcontract.Target) (pgcontract.Level, pgcontract.GradingSource) {
	var (
		level  pgcontract.Level
		source pgcontract.GradingSource
	)
	for _, target := range targets {
		graded, from := targetLevel(state, thresholds, target)
		if from == pgcontract.GradingSourceUnset {
			return pgcontract.LevelUnset, pgcontract.GradingSourceUnset
		}
		level, source = pgcontract.MaxLevel(level, graded), max(source, from)
	}
	return level, source
}

// targetLevel grades one target and tells where its data points came from, GradingSourceUnset when the grading does
// not cover its operation.
func targetLevel(state *pgcatalog.State, thresholds grade.Thresholds, target pgcontract.Target) (pgcontract.Level, pgcontract.GradingSource) {
	info, _ := state.Find(target.Relation.Name)
	workload, workloadSource := targetWorkload(info, target.OpKind, thresholds)
	// No work, none graded, or a default or pinned one under a lock blocking no traffic: the traffic does not matter
	if workload == pgcontract.WorkloadNone || ((workloadSource == pgcontract.GradingSourceDefault || workloadSource == pgcontract.GradingSourcePin) && !target.Lock.BlocksTraffic()) {
		return pgcontract.GradeLevel(pgcontract.WorkloadNone, pgcontract.TrafficCold), workloadSource
	}

	traffic, trafficSource := targetTraffic(state, info, target.Lock, thresholds)
	return pgcontract.GradeLevel(workload, traffic), max(workloadSource, trafficSource)
}

// pinName is the name a relation is pinned under: its production name, or for a created or unknown one, its current name.
func pinName(info pgcatalog.RelationInfo) helper.FullRelationName {
	if info.Origin == pgcatalog.OriginExisting {
		return info.Relation.RelationName()
	}
	return info.Name
}

// targetWorkload is how much work the operation does on the relation, GradingSourceUnset when the grading does not
// cover it. It is pinned, measured on production, or the default when production lacks the measure. Relations created
// by the migration are empty.
func targetWorkload(info pgcatalog.RelationInfo, op pgcontract.OpKind, thresholds grade.Thresholds) (pgcontract.Workload, pgcontract.GradingSource) {
	measure := grade.MeasureOf(op)
	pin := thresholds.Pin(pinName(info))
	switch {
	case measure == grade.MeasureUngraded:
		return pgcontract.WorkloadNone, pgcontract.GradingSourceUnset
	case measure == grade.MeasureNone:
		return pgcontract.WorkloadNone, pgcontract.GradingSourceProd
	case pin.Workload != nil:
		return *pin.Workload, pgcontract.GradingSourcePin
	case info.Origin == pgcatalog.OriginCreated:
		return pgcontract.WorkloadNone, pgcontract.GradingSourceProd
	}

	value, bounds, fallback := info.ProdRows, thresholds.Rows, thresholds.Defaults.Rows
	if measure == grade.MeasureBytes {
		value, bounds, fallback = info.ProdBytes, thresholds.Bytes, thresholds.Defaults.Bytes
	}
	if value < 0 {
		return fallback, pgcontract.GradingSourceDefault
	}
	return bounds.Workload(value), pgcontract.GradingSourceProd
}

// targetTraffic is how busy the relation is for the activity the lock blocks. It is pinned, measured on production, or
// the default when production lacks the activity. Relations created by the migration, and locks blocking neither reads
// nor writes, are cold.
func targetTraffic(state *pgcatalog.State, info pgcatalog.RelationInfo, lock pgcontract.Lock, thresholds grade.Thresholds) (pgcontract.Traffic, pgcontract.GradingSource) {
	readBlocking, writeBlocking := lock.IsReadBlocking(), lock.IsWriteBlocking()
	pin := thresholds.Pin(pinName(info))
	switch {
	case pin.Traffic != nil:
		return *pin.Traffic, pgcontract.GradingSourcePin
	case info.Origin == pgcatalog.OriginCreated, !lock.BlocksTraffic():
		return pgcontract.TrafficCold, pgcontract.GradingSourceProd
	}
	activity, ok := state.ProdActivity(info.Name)
	if !ok {
		return thresholds.Defaults.Traffic, pgcontract.GradingSourceDefault
	}

	traffic := pgcontract.TrafficCold
	if readBlocking {
		traffic = pgcontract.MaxTraffic(traffic, thresholds.Reads.Traffic(activity.ReadsPerSecond))
	}
	if writeBlocking {
		traffic = pgcontract.MaxTraffic(traffic, thresholds.Writes.Traffic(activity.WritesPerSecond))
	}
	return traffic, pgcontract.GradingSourceProd
}

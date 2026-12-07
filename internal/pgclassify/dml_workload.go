package pgclassify

import (
	"slices"

	"apercu-cli/internal/pgcatalog"
	"apercu-cli/internal/pgclassify/grade"
	"apercu-cli/internal/pgclassify/stmt"
	"apercu-cli/internal/pgcontract"
	"apercu-cli/internal/pgparse/ir"
)

// dmlWorkload is the workload of a DML statement and the target writing the rows, false when it can't be estimated.
//
// The rows the statement touched on the preview are projected to production through the relation they come from. A
// fixed set of rows is the same on production, and so are the rows of a relation production lacks. The workload pins
// are left out: they describe the relation size, not the rows a statement touches.
//
// Only the held lock exposure grades DML: the level grading of the statement findings leaves it ungraded.
func dmlWorkload(state *pgcatalog.State, thresholds grade.Thresholds, statement pgcontract.StatementAnalysis, view stmt.View) (pgcontract.Workload, pgcontract.Target, bool) {
	driver, found := writtenTarget(statement)
	relations := view.Relations
	if !found || view.RowsAffected < 0 || len(relations) == 0 {
		return pgcontract.WorkloadNone, pgcontract.Target{}, false
	}
	if view.RowsAffected == 0 {
		return pgcontract.WorkloadNone, driver, true
	}

	rows := view.RowsAffected
	switch statement.Command {
	case "COPY FROM":
	case "INSERT":
		source := view.Statement.Insert
		switch {
		case source == nil:
			return pgcontract.WorkloadNone, pgcontract.Target{}, false
		case source.Kind == ir.InsertValues:
		case source.Kind == ir.InsertAggregate:
			return pgcontract.WorkloadSmall, driver, true
		case source.Kind == ir.InsertSelect && uniquelyJoined(state, relations, source.JoinKeys):
			rows = projectRows(relations[1], rows)
		default:
			return pgcontract.WorkloadNone, pgcontract.Target{}, false
		}
	case "UPDATE", "DELETE", "MERGE":
		rows = projectRows(relations[0], rows)
	default:
		return pgcontract.WorkloadNone, pgcontract.Target{}, false
	}
	return thresholds.Rows.Workload(rows), driver, true
}

// writtenTarget is the relation the statement writes its rows to, as it named it.
func writtenTarget(statement pgcontract.StatementAnalysis) (pgcontract.Target, bool) {
	for _, finding := range statement.Findings {
		for _, target := range finding.Targets {
			if target.OpKind == pgcontract.OpKindDML && target.Role == pgcontract.TargetRoleDirect {
				return target, true
			}
		}
	}
	return pgcontract.Target{}, false
}

// projectRows scales the rows touched on the preview to the relation size on production, as they are when either size
// is unknown.
func projectRows(info pgcatalog.RelationInfo, rows int64) int64 {
	if info.ProdRows < 0 || info.PreviewRows <= 0 {
		return rows
	}
	return int64(float64(rows) / float64(info.PreviewRows) * float64(info.ProdRows))
}

// uniquelyJoined reports whether every relation an INSERT … SELECT joins to its base one is joined on a unique key, so
// the rows inserted are bound by the base relation. The base is relations[1], the joined ones follow it.
func uniquelyJoined(state *pgcatalog.State, relations []pgcatalog.RelationInfo, keys [][]string) bool {
	if len(relations) != 2+len(keys) {
		return false
	}
	for i, columns := range keys {
		if !uniqueOn(state, relations[2+i], columns) {
			return false
		}
	}
	return true
}

// uniqueOn reports whether a unique index of the relation has its whole key among the columns.
func uniqueOn(state *pgcatalog.State, info pgcatalog.RelationInfo, columns []string) bool {
	if !info.Exists() {
		return false
	}
	for _, index := range state.IndexesOf(info.Key()) {
		def, ok := state.IndexState(index.Key)
		if ok && def.Unique && def.Comparable && len(def.Keys) > 0 && isSubset(def.Keys, columns) {
			return true
		}
	}
	return false
}

func isSubset(keys, columns []string) bool {
	for _, key := range keys {
		if !slices.Contains(columns, key) {
			return false
		}
	}
	return true
}

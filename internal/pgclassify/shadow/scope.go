// Package shadow follows what the migration does to the database as it goes, and records it in the shadow overlay:
// the relations it creates, links, drops, renames or moves, and their columns, constraints, indexes, triggers, owned
// sequences and view sources. A Shadow takes each statement in three phases, Declare, Apply and Retire, at the
// points of the classification its doc comments name.
package shadow

import (
	"apercu-cli/internal/pgcatalog"
	"apercu-cli/internal/pgclassify/stmt"
	"apercu-cli/internal/pgparse/ir"
)

// Scope is a view, with the questions about the tables' constraints and columns the rules ask of it.
type Scope struct {
	stmt.View
}

// Check is one CHECK constraint a table carries, its columns under their current names.
type Check struct {
	Name string
	Expr *ir.Expr
}

// ChecksOn lists the validated CHECKs a table carries at this point of the migration.
func (s Scope) ChecksOn(table pgcatalog.RelationInfo) []Check {
	var out []Check
	for _, constraint := range s.State.Constraints(table.Key()) {
		if constraint.Kind == "c" && constraint.Validated && constraint.Enforced && constraint.Expr != nil {
			out = append(out, Check{Name: constraint.Name, Expr: constraint.Expr})
		}
	}
	return out
}

// CheckNamesOn lists the names of every CHECK a table carries at this point of the migration, validated or not.
func (s Scope) CheckNamesOn(table pgcatalog.RelationInfo) map[string]bool {
	names := map[string]bool{}
	for _, constraint := range s.State.Constraints(table.Key()) {
		if constraint.Kind == "c" {
			names[constraint.Name] = true
		}
	}
	return names
}

// NeverNull reports whether a column is known to hold no NULL at this point of the migration.
func (s Scope) NeverNull(table pgcatalog.RelationInfo, column string) bool {
	proof := s.State.NotNullProof(table.Key(), column)
	return proof == pgcatalog.NotNullAttribute || proof == pgcatalog.NotNullConstraint
}

// NotNull reports whether every column is already NOT NULL on the named table, a SET NOT NULL earlier in the
// migration included.
func (s Scope) NotNull(columns []string) bool {
	table := s.Relation()
	if !table.Exists() {
		return false
	}
	for _, name := range columns {
		if !s.NeverNull(table, name) {
			return false
		}
	}
	return true
}

// reached is the table a constraint or column clause names, and every table below it the clause recurses to,
// unless ONLY stops it.
func (s Scope) reached(table pgcatalog.RelationInfo) []pgcatalog.RelationInfo {
	out := []pgcatalog.RelationInfo{table}
	if s.Only() {
		return out
	}
	for _, key := range s.State.Descendants(table.Key()) {
		if info, ok := s.State.RelationByKey(key); ok {
			out = append(out, info)
		}
	}
	return out
}

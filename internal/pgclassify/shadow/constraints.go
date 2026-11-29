package shadow

import (
	"slices"
	"strings"

	"apercu-cli/internal/pgcatalog"
	"apercu-cli/internal/pgclassify/stmt"
	"apercu-cli/internal/pgparse/ir"
)

// held is one constraint a table holds, under the name it goes by.
type held = pgcatalog.ConstraintInfo

func (sh *Shadow) hold(key pgcatalog.RelationKey, constraint held) {
	sh.recorder.SetConstraint(key, constraint.Name, constraint.ConstraintState)
}

// claimColumn claims the names of a column definition's inline constraints.
func (sh *Shadow) claimColumn(s Scope, table pgcatalog.RelationInfo, column *ir.ColumnDef) {
	if column == nil {
		return
	}
	for i := range column.Constraints {
		sh.claim(s, table, &column.Constraints[i], column.Name)
	}
	if column.Generated == ir.GeneratedIdentityAlways || column.Generated == ir.GeneratedIdentityByDefault || isSerial(column.Type) {
		sh.claimNotNull(s, table, column.Name, "", false, true, true)
	}
}

// claim records a constraint the statement adds and returns its name: the one written, or the one the server
// generates. column is the column an inline constraint sits on, empty for a table constraint.
func (sh *Shadow) claim(s Scope, table pgcatalog.RelationInfo, def *ir.ConstraintDef, column string) string {
	if def == nil || sh.merged[def] {
		return ""
	}
	columns := def.Columns
	if len(columns) == 0 && column != "" {
		columns = []string{column}
	}

	added := held{Name: def.Name, ConstraintState: pgcatalog.ConstraintState{
		Columns:   columns,
		NoInherit: def.NoInherit,
		Validated: !def.NotValid,
		Enforced:  !def.NotEnforced,
	}}
	var label, addition string
	switch def.Type {
	case ir.ConstraintCheck:
		added.Kind, label = "c", "check"
		added.Expr = pgcatalog.Unqualified(def.Expr)
		added.Columns = nil
		if added.Expr != nil {
			added.Columns = added.Expr.Columns()
		}
		if len(added.Columns) == 1 {
			addition = added.Columns[0]
		}
	case ir.ConstraintForeignKey:
		added.Kind, label = "f", "fkey"
		addition = nameAddition(columns)
		target := s.Resolve(def.References)
		added.References, added.ReferencedColumns = target.Key(), def.ReferencedColumns
		if len(added.ReferencedColumns) == 0 {
			added.ReferencedColumns = sh.primaryKeyOf(s, target)
		}
	case ir.ConstraintPrimaryKey:
		added.Kind, label = "p", "pkey"
	case ir.ConstraintUnique:
		added.Kind, label = "u", "key"
		addition = nameAddition(append(slices.Clone(columns), def.Including...))
	case ir.ConstraintExclusion:
		added.Kind, label = "x", "excl"
		addition = nameAddition(ir.DistinctNames(def.KeyNames))
	case ir.ConstraintNotNull:
		name := ""
		for _, target := range columns {
			name = sh.claimNotNull(s, table, target, def.Name, def.NoInherit, !def.NotValid, !def.NotEnforced)
		}
		return name
	default:
		return ""
	}

	if added.Name == "" {
		added.Name = sh.mergedNames[def]
	}
	if added.Name == "" {
		added.Name = def.UsingIndex
	}
	if added.Name == "" {
		added.Name = sh.choose(s, table.Name, addition, label, added.BackedByIndex())
		if added.Kind == "c" {
			added.GeneratedPrefix = objectName(table.Name.Table, addition, "check")
		}
	}
	sh.hold(table.Key(), added)
	if added.BackedByIndex() {
		sh.declareConstraintIndex(s, table, def, added.Name, columns)
	}
	sh.clone(s, table, added, addition, label)
	if added.Kind == "f" {
		sh.cloneReferenced(s, table, added, addition)
	}

	if added.Kind == "p" {
		// From 18 on a primary key's columns carry a NOT NULL constraint of their own.
		for _, target := range columns {
			sh.claimNotNull(s, table, target, "", false, true, true)
		}
	}
	return added.Name
}

// mergeRedundantIndexes finds the PRIMARY KEY and UNIQUE clauses of one statement the server folds into an identical
// one, the primary key first, which also hands the kept clause a name it lacks.
func (sh *Shadow) mergeRedundantIndexes(subs []ir.Subcommand) {
	type clause struct {
		def     *ir.ConstraintDef
		columns []string
	}
	var keys, uniques []clause
	add := func(def *ir.ConstraintDef, column string) {
		columns := def.Columns
		if len(columns) == 0 && column != "" {
			columns = []string{column}
		}
		switch {
		case def.UsingIndex != "":
		case def.Type == ir.ConstraintPrimaryKey:
			keys = append(keys, clause{def, columns})
		case def.Type == ir.ConstraintUnique:
			uniques = append(uniques, clause{def, columns})
		}
	}
	for _, sub := range subs {
		if sub.Constraint != nil {
			add(sub.Constraint, "")
		}
		if sub.Column != nil {
			for i := range sub.Column.Constraints {
				add(&sub.Column.Constraints[i], sub.Column.Name)
			}
		}
	}

	sh.merged, sh.mergedNames = map[*ir.ConstraintDef]bool{}, map[*ir.ConstraintDef]string{}
	var kept []clause
	for _, candidate := range append(keys, uniques...) {
		prior := slices.IndexFunc(kept, func(k clause) bool {
			return slices.Equal(k.columns, candidate.columns) && slices.Equal(k.def.Including, candidate.def.Including) &&
				k.def.Deferrable == candidate.def.Deferrable && k.def.InitiallyDef == candidate.def.InitiallyDef
		})
		if prior < 0 {
			kept = append(kept, candidate)
			continue
		}
		sh.merged[candidate.def] = true
		if kept[prior].def.Name == "" && sh.mergedNames[kept[prior].def] == "" {
			sh.mergedNames[kept[prior].def] = candidate.def.Name
		}
	}
}

// claimNotNull records the NOT NULL constraint PG 18 keeps in pg_constraint, unless the column already carries one.
// Only ADD CONSTRAINT … NOT NULL can leave it NOT VALID or NOT ENFORCED.
func (sh *Shadow) claimNotNull(s Scope, table pgcatalog.RelationInfo, column, name string, noInherit, validated, enforced bool) string {
	if !s.AtLeast18() || sh.holdsNotNull(s, table, column) {
		return ""
	}
	if name == "" {
		name = sh.choose(s, table.Name, column, "not_null", false)
	}
	added := held{Name: name, ConstraintState: pgcatalog.ConstraintState{
		Kind: "n", Columns: []string{column}, NoInherit: noInherit, Validated: validated, Enforced: enforced,
	}}
	sh.hold(table.Key(), added)
	sh.clone(s, table, added, column, "not_null")
	return name
}

func (sh *Shadow) holdsNotNull(s Scope, table pgcatalog.RelationInfo, column string) bool {
	for _, constraint := range s.State.Constraints(table.Key()) {
		if constraint.Kind == "n" && slices.Contains(constraint.Columns, column) {
			return true
		}
	}
	return false
}

func (sh *Shadow) primaryKeyOf(s Scope, table pgcatalog.RelationInfo) []string {
	for _, constraint := range s.State.Constraints(table.Key()) {
		if constraint.Kind == "p" {
			return constraint.Columns
		}
	}
	return nil
}

// addConstraint records what a new constraint proves about its columns. claim already recorded the constraint.
func (sh *Shadow) addConstraint(s Scope, table pgcatalog.RelationInfo, constraint *ir.ConstraintDef) {
	if constraint == nil || constraint.NotEnforced || constraint.NotValid {
		return
	}
	switch constraint.Type {
	case ir.ConstraintNotNull, ir.ConstraintPrimaryKey:
		for _, column := range constraint.Columns {
			sh.markNotNull(s, table.Key(), column, true)
		}
	}
}

// dropConstraint forgets a constraint the migration drops by name.
func (sh *Shadow) dropConstraint(s Scope, table pgcatalog.RelationInfo, name string) {
	key := table.Key()
	constraint, known := s.State.ConstraintByName(key, name)
	if !known {
		if s.State.Blind() {
			// DDL this file cannot read can have taken a name in the schema and moved the server's suffix: no unnamed
			// CHECK the dropped name could be proves anything any more, though its name stays taken.
			for _, held := range s.State.Constraints(key) {
				if held.GeneratedPrefix != "" && strings.HasPrefix(name, held.GeneratedPrefix) {
					held.Expr = nil
					sh.hold(key, held)
				}
			}
		}
		sh.recorder.DeleteConstraint(key, name)
		return
	}
	if constraint.Kind == "n" {
		// A PG 18 NOT NULL constraint: the column goes back to nullable.
		for _, column := range constraint.Columns {
			sh.markNotNull(s, key, column, false)
		}
	}
	sh.deleteConstraint(s, key, constraint)
}

func (sh *Shadow) isCheck(s Scope, table pgcatalog.RelationInfo, name string) bool {
	constraint, ok := s.State.ConstraintByName(table.Key(), name)
	return ok && constraint.Kind == "c"
}

// builtOn reports whether a constraint depends on a column: the server drops it with the column.
func builtOn(constraint held, column string) bool {
	if slices.Contains(constraint.Columns, column) {
		return true
	}
	return constraint.Kind == "c" && constraint.Expr != nil && stmt.Mentions(constraint.Expr, column)
}

// freeNotNull releases the name of the NOT NULL constraint a DROP NOT NULL removes on PG 18.
func (sh *Shadow) freeNotNull(s Scope, table pgcatalog.RelationInfo, column string) {
	key := table.Key()
	for _, constraint := range s.State.Constraints(key) {
		if constraint.Kind == "n" && slices.Contains(constraint.Columns, column) {
			sh.recorder.DeleteConstraint(key, constraint.Name)
		}
	}
}

// renameIndex follows a rename of an index that backs a constraint: the constraint takes the index's new name.
func (sh *Shadow) renameIndex(s Scope, to string) {
	index := s.Relation()
	if !index.Exists() {
		return
	}
	table, ok := s.State.TableOfIndex(index.Key())
	if !ok {
		return
	}
	if constraint, ok := s.State.ConstraintByName(table.Key(), index.Name.Table); ok && constraint.BackedByIndex() {
		sh.recorder.RenameConstraint(table.Key(), constraint.Name, to)
	}
}

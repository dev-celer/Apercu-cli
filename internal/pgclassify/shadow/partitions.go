package shadow

import (
	"apercu-cli/internal/pgcatalog"
	"apercu-cli/internal/pgcontract"
	"apercu-cli/internal/pgparse/ir"
)

// A partition or an inheritance child gets things from its parent when the edge is drawn, and gives some back when it
// is broken. This file says what each statement drawing or breaking one does, and in which order. How each thing is
// copied or taken off lives with its subject: indexes.go, triggers.go, columns.go and constraint_copies.go.
//
//   - ALTER TABLE … ATTACH PARTITION draws the edge, then puts the partition's indexes in the parent's index trees,
//     clones the parent's row triggers, and copies the parent's constraints, adopting the equivalent ones it has.
//   - ALTER INDEX … ATTACH PARTITION draws the one edge of an index tree.
//   - DETACH PARTITION takes the clones of the parent's row triggers off, breaks the edge, then takes the partition's
//     indexes out of the parent's trees. The partition keeps its columns, constraints and indexes.
//   - ALTER TABLE … INHERIT and NO INHERIT draw and break the edge alone: the child must already have the columns and
//     constraints.
//   - CREATE TABLE … PARTITION OF draws the edge, puts the new table's indexes in the parent's trees and clones the
//     parent's row triggers, like ATTACH. CREATE TABLE … INHERITS draws the edge. For both, the parents' columns and
//     constraints have to wrap around the table's own (see createParents), so recordCreate copies them.
//
// The server never combines ATTACH or DETACH with another clause, so the statement's own expansion is the tree before
// it, and the next one's is the tree after it.

// tree records the edges a statement draws or breaks, with what follows them. named is the relation the statement
// names first, resolved as the state stands now.
func (sh *Shadow) tree(s Scope, named pgcatalog.RelationInfo) {
	statement := s.Statement
	for _, sub := range statement.Subcommands {
		if len(sub.Relations) == 0 {
			continue
		}
		other, ok := resolve(s, sub.Relations[0])
		if !ok {
			continue
		}
		switch {
		case sub.Kind == ir.SubAttachPartition && statement.Command == "CREATE TABLE":
			// CREATE TABLE … PARTITION OF names the new table first and its parent in the clause.
			sh.recorder.Link(pgcatalog.Link{Parent: other.Key(), Child: named.Key(),
				ParentIsPartitioned: true, IsDefaultPartition: sub.Value == "DEFAULT"})
			sh.cloneIndexes(other, named)
			sh.cloneTriggers(other, named)
		case sub.Kind == ir.SubAttachPartition:
			// ALTER TABLE … ATTACH PARTITION, and ALTER INDEX … ATTACH PARTITION for an index tree, which draws its
			// one edge.
			sh.recorder.Link(pgcatalog.Link{Parent: named.Key(), Child: other.Key(),
				ParentIsPartitioned: true, IsDefaultPartition: sub.Value == "DEFAULT"})
			if !pgcontract.RelationKindFromRelkind(named.Relation.Kind).IsIndex() {
				sh.cloneIndexes(named, other)
				sh.cloneTriggers(named, other)
			}
			if statement.Command == "ALTER TABLE" {
				sh.inherit(s, named, other, true)
			}
		case sub.Kind == ir.SubDetachPartition:
			sh.detachTriggers(named, other)
			sh.recorder.Unlink(named.Key(), other.Key())
			sh.detachIndexes(named, other)
		case sub.Kind == ir.SubAddInherit:
			// INHERITS and ALTER TABLE … INHERIT both name the child first.
			sh.recorder.Link(pgcatalog.Link{Parent: other.Key(), Child: named.Key()})
		case sub.Kind == ir.SubDropInherit:
			sh.recorder.Unlink(other.Key(), named.Key())
		}
	}
}

// parentTable is a table a CREATE TABLE takes as its parent.
type parentTable struct {
	table     pgcatalog.RelationInfo
	partition bool
}

// createParents lists the parents a CREATE TABLE names, PARTITION OF or INHERITS, in the order it names them. The
// table's own columns merge into the parents' columns, so those come first; the parents' constraints are copied once
// the table's own constraints have their names, as the parser lists the parents after every other clause.
func createParents(s Scope) []parentTable {
	var out []parentTable
	for _, sub := range s.Statement.Subcommands {
		if (sub.Kind == ir.SubAttachPartition || sub.Kind == ir.SubAddInherit) && len(sub.Relations) > 0 {
			out = append(out, parentTable{table: s.Resolve(sub.Relations[0]), partition: sub.Kind == ir.SubAttachPartition})
		}
	}
	return out
}

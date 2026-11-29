package shadow

import (
	"apercu-cli/internal/pgparse/ir"
)

// recordCreate records the columns of a CREATE TABLE and claims the names of every constraint it brings with it: the
// parents' columns, the table's own and the ones LIKE copies, then the table's own constraints and LIKE's, then the
// parents' constraints.
func (sh *Shadow) recordCreate(s Scope) {
	if len(s.Statement.Relations) == 0 || s.Relation().Exists() || s.Statement.Flags.Persistence == ir.PersistenceTemporary {
		return
	}
	table := s.Resolve(s.Statement.Relations[0])
	if !table.Exists() {
		return
	}
	parents := createParents(s)
	for _, parent := range parents {
		sh.inheritColumns(s, parent.table, table)
	}
	for _, sub := range s.Statement.Subcommands {
		switch sub.Kind {
		case ir.SubAddColumn:
			sh.addColumn(s, table, sub.Column)
		case ir.SubLike:
			if len(sub.Relations) > 0 {
				sh.copyColumns(s, s.Resolve(sub.Relations[0]), table, sub.Flags.LikeGenerated)
			}
		}
	}
	for _, sub := range s.Statement.Subcommands {
		switch sub.Kind {
		case ir.SubAddColumn:
			sh.claimColumn(s, table, sub.Column)
			sh.addSequence(s, table, sub.Column)
		case ir.SubAddConstraint:
			sh.claim(s, table, sub.Constraint, "")
			sh.addConstraint(s, table, sub.Constraint)
		case ir.SubLike:
			if len(sub.Relations) > 0 && sub.Flags.LikeIdentity {
				sh.likeIdentities(s, table, s.Resolve(sub.Relations[0]))
			}
			if len(sub.Relations) > 0 {
				sh.like(s, table, s.Resolve(sub.Relations[0]), sub.Flags)
			}
		}
	}
	for _, parent := range parents {
		sh.inherit(s, parent.table, table, parent.partition)
	}
}

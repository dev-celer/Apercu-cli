package shadow

import (
	"apercu-cli/helper"
	"apercu-cli/internal/pgcatalog"
	"apercu-cli/internal/pgcontract"
	"apercu-cli/internal/pgparse/ir"
)

// record applies a statement the server ran to the columns, constraints and owned sequences of the table it creates
// or alters.
func (sh *Shadow) record(s Scope) {
	if blindCommands[string(s.Statement.Command)] {
		sh.recorder.MarkBlind()
	}
	sh.mergeRedundantIndexes(s.Statement.Subcommands)
	switch s.Statement.Command {
	case "CREATE TABLE":
		sh.recordCreate(s)
		return
	case "ALTER INDEX RENAME":
		if len(s.Statement.Subcommands) == 1 {
			sh.renameIndex(s, s.Statement.Subcommands[0].NewName)
		}
		return
	case "CREATE SEQUENCE", "ALTER SEQUENCE":
		sh.ownedBy(s)
		return
	case "ALTER TABLE", "ALTER TABLE RENAME":
	default:
		return
	}
	table := s.Relation()
	if len(s.Statement.Subcommands) == 1 && s.Statement.Subcommands[0].Kind == ir.SubRenameRelation &&
		(!table.Exists() || pgcontract.RelationKindFromRelkind(table.Relation.Kind).IsIndex()) {
		sh.renameIndex(s, s.Statement.Subcommands[0].NewName)
		return
	}
	if !table.Exists() {
		return
	}
	key := table.Key()

	for _, sub := range s.Statement.Subcommands {
		switch sub.Kind {
		case ir.SubAddConstraint:
			sh.claim(s, table, sub.Constraint, "")
			sh.addConstraint(s, table, sub.Constraint)
		case ir.SubAddColumn:
			for _, reached := range s.reached(table) {
				sh.addColumn(s, reached, sub.Column)
			}
			sh.claimColumn(s, table, sub.Column)
			sh.addSequence(s, table, sub.Column)
		case ir.SubAddIdentity:
			name, _ := optionValue(sub.Options, "sequence_name")
			sh.ownSequence(s, table, sub.Name, name, true)
		case ir.SubDropIdentity:
			sh.dropSequences(s, table, sub.Name, true)
		case ir.SubAlterColumnType:
			sh.retype(s, table, sub.Column)
		case ir.SubDropExpression:
			sh.dropExpression(s, table, sub.Name)
		case ir.SubValidateConstraint:
			if constraint, ok := s.State.ConstraintByName(key, sub.Name); ok {
				constraint.Validated = true
				sh.hold(key, constraint)
			}
		case ir.SubDropConstraint:
			sh.dropClones(s, table, sub.Name)
			for _, reached := range s.reached(table) {
				sh.dropConstraint(s, reached, sub.Name)
			}
		case ir.SubRenameConstraint:
			// The index behind a PRIMARY KEY, UNIQUE or EXCLUDE takes the new name too.
			if constraint, ok := s.State.ConstraintByName(key, sub.Name); ok {
				if index, ok := indexBehind(s, key, constraint); ok {
					sh.recorder.Rename(index, helper.FullRelationName{Schema: table.Name.Schema, Table: sub.NewName})
				}
			}
			// Only a CHECK has copies on the children under the same name for the rename to reach.
			targets := []pgcatalog.RelationInfo{table}
			if sh.isCheck(s, table, sub.Name) {
				targets = s.reached(table)
			}
			for _, reached := range targets {
				sh.recorder.RenameConstraint(reached.Key(), sub.Name, sub.NewName)
			}
		case ir.SubDropColumn:
			for _, reached := range s.reached(table) {
				sh.dropColumn(s, reached, sub.Name, sub.Flags.Cascade)
			}
		case ir.SubRenameColumn:
			for _, reached := range s.reached(table) {
				// Its constraints stay, under the same names, and now read the new one.
				sh.recorder.RenameColumn(reached.Key(), sub.Name, sub.NewName)
			}
		case ir.SubSetNotNull:
			sh.markNotNull(s, key, sub.Name, true)
			sh.claimNotNull(s, table, sub.Name, "", false, true, true)
		case ir.SubDropNotNull:
			sh.markNotNull(s, key, sub.Name, false)
			for _, reached := range s.reached(table) {
				sh.freeNotNull(s, reached, sub.Name)
			}
		}
	}
}

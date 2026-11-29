package shadow

import (
	"strings"

	"apercu-cli/helper"
	"apercu-cli/internal/pgcatalog"
	"apercu-cli/internal/pgcontract"
	"apercu-cli/internal/pgparse/ir"
)

// creations maps a command that brings a relation into existence to the position of that relation in the statement's relation list.
// CREATE INDEX names its table first and the index second, everything else names only what it creates.
var creations = map[pgcontract.Command]int{
	"CREATE TABLE":             0,
	"CREATE TABLE AS":          0,
	"CREATE MATERIALIZED VIEW": 0,
	"CREATE VIEW":              0,
	"CREATE SEQUENCE":          0,
	"CREATE INDEX":             1,
}

// declare update the shadow overlay on object creation.
func (sh *Shadow) declare(s Scope) {
	statement := s.Statement
	if !statement.Parsed() {
		return
	}

	position, creates := creations[statement.Command]
	if !creates {
		return
	}
	if statement.Command == "CREATE INDEX" && len(statement.Relations) > 0 && len(statement.Subcommands) > 0 {
		// An index lands in its table's schema, not in the first schema of the search path.
		if table := s.Resolve(statement.Relations[0]); table.Exists() {
			sh.declareIndex(statement, table)
			return
		}
	}
	if position >= len(statement.Relations) {
		return
	}

	created := statement.Relations[position]
	name := created.Name
	if name.Schema == "" {
		// An unqualified CREATE lands in the first schema of the search path.
		name.Schema = s.Context.CreationSchema()
		if name.Schema == "" {
			return
		}
	}
	relkind := created.Kind.Relkind()
	if relkind == "" {
		return
	}
	sh.recorder.Declare(helper.FullRelationName{Schema: name.Schema, Table: name.Table}, relkind)
}

// link records the edges a statement draws or breaks and what follows them (see partitions.go), so the statements
// after it expand through the tree the migration has built so far. It also records the triggers a statement creates,
// renames or drops, and what the views it defines read.
func (sh *Shadow) link(s Scope) {
	statement := s.Statement
	if !statement.Parsed() || len(statement.Relations) == 0 {
		return
	}
	named, ok := resolve(s, statement.Relations[0])
	if !ok {
		return
	}
	sh.triggers(statement, named)
	sh.viewSources(s, named)
	sh.tree(s, named)
}

// relationCommands are the commands whose RENAME and SET SCHEMA act on a relation, not on a type or a function.
var relationCommands = map[string]bool{
	"TABLE": true, "INDEX": true, "VIEW": true, "MATERIALIZED VIEW": true, "SEQUENCE": true, "FOREIGN TABLE": true,
}

// retire updates the shadow overlay for the relations a statement drops, renames or moves to another schema. A
// renamed relation keeps its key, so nothing keyed by it has to follow.
func (sh *Shadow) retire(s Scope) {
	statement := s.Statement
	if !statement.Parsed() || len(statement.Relations) == 0 {
		return
	}

	command := string(statement.Command)
	if object, ok := strings.CutPrefix(command, "DROP "); ok && relationCommands[object] {
		for _, ref := range statement.Relations {
			if info, ok := resolve(s, ref); ok {
				sh.drop(info.Key(), statement.Flags.Cascade)
			}
		}
		return
	}

	object, _ := strings.CutPrefix(command, "ALTER ")
	object, renames := strings.CutSuffix(object, " RENAME")
	object, moves := strings.CutSuffix(object, " SET SCHEMA")
	if !relationCommands[object] || len(statement.Subcommands) != 1 {
		return
	}
	sub := statement.Subcommands[0]
	info, ok := resolve(s, statement.Relations[0])
	if !ok {
		return
	}
	switch {
	case renames && sub.Kind == ir.SubRenameRelation:
		sh.recorder.Rename(info.Key(), helper.FullRelationName{Schema: info.Name.Schema, Table: sub.NewName})
	case moves && sub.Kind == ir.SubSetSchema:
		sh.recorder.Rename(info.Key(), helper.FullRelationName{Schema: sub.Value, Table: info.Name.Table})
		// A table's indexes and the sequences it owns follow it into the new schema.
		state := sh.recorder.State()
		followers := state.SequencesOwnedBy(info.Key())
		for _, index := range state.IndexesOf(info.Key()) {
			followers = append(followers, index.Key)
		}
		for _, key := range followers {
			if follower, ok := state.RelationByKey(key); ok {
				sh.recorder.Rename(key, helper.FullRelationName{Schema: sub.Value, Table: follower.Name.Table})
			}
		}
	}
}

// resolve finds the relation a statement names as the state stands now, false when nothing holds it.
func resolve(s Scope, ref ir.RelationRef) (pgcatalog.RelationInfo, bool) {
	info := s.Resolve(ref)
	return info, info.Exists()
}

// drop removes a relation from the shadow overlay with what goes with it: its partitions, which the server
// always drops along, its indexes and the sequences its columns own, and with CASCADE its inheritance children and
// the views built on any of them, through other views too.
func (sh *Shadow) drop(key pgcatalog.RelationKey, cascade bool) {
	for _, dropped := range sh.recorder.State().DroppedWith(cascade, key) {
		sh.recorder.Drop(dropped)
	}
}

package shadow

import (
	"apercu-cli/internal/pgcatalog"
	"apercu-cli/internal/pgparse/ir"
)

// Shadow records in the shadow overlay what each statement the server ran did to the database: the relations it
// creates, links, drops, renames or moves, and their columns, constraints, indexes, triggers, owned sequences and
// view sources. It holds nothing between statements: the overlay does.
type Shadow struct {
	// recorder writes to the State the scopes handed to the phases read.
	recorder *pgcatalog.Recorder

	// merged and mergedNames are, for the statement being recorded, what mergeRedundantIndexes found.
	merged      map[*ir.ConstraintDef]bool
	mergedNames map[*ir.ConstraintDef]string
}

// New records into recorder, whose State the scopes handed to it read.
func New(recorder *pgcatalog.Recorder) *Shadow {
	return &Shadow{recorder: recorder}
}

// Declare records the relation the statement creates. It runs once the rules read the statement, whether the server
// would accept it or not, so the checks that come after the rules see the relation.
func (sh *Shadow) Declare(s Scope) {
	sh.declare(s)
}

// Apply records what a statement the server ran did, apart from the drops, renames and moves Retire records: first
// the partition and inheritance edges it draws or breaks, with the index trees and trigger clones that follow them,
// the triggers it creates, renames or drops and what the views it defines read, then the columns, constraints and
// owned sequences it adds, changes or drops.
func (sh *Shadow) Apply(s Scope) {
	sh.link(s)
	sh.record(s)
}

// Retire records the relations a statement the server ran drops, renames or moves. It comes last, as everything
// before it reads the relations under the names the statement used.
func (sh *Shadow) Retire(s Scope) {
	sh.retire(s)
}

// blindCommands run DDL the statement does not spell, so a constraint can take a name nothing here sees.
var blindCommands = map[string]bool{"DO": true, "CALL": true, "CREATE EXTENSION": true}

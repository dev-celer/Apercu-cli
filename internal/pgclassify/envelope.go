package pgclassify

import (
	"apercu-cli/internal/pgcontract"
)

// envelopeTracker builds the LockEnvelope of the migration one statement at a time.
// An envelope extends a lock taken inside a transaction until the end of the transaction, and pinpoints which statement took the lock.
type envelopeTracker struct {
	previous pgcontract.StatementAnalysis
	// start is the position of the first statement of the open transaction group.
	start int
	// held holds every mode the open group took on each relation.
	held    map[pgcontract.Relation]pgcontract.LockSet
	pending []pgcontract.LockEnvelope
	out     []pgcontract.LockEnvelope
}

// begin closes the open group when the statement starts another transaction. It runs before the statement's locks are
// added, so held is what the earlier statements of its transaction hold.
func (t *envelopeTracker) begin(index int, statement pgcontract.StatementAnalysis) {
	if index > 0 && sameTransaction(t.previous, statement) {
		return
	}
	t.close(index)
	t.start = index
	if t.held == nil {
		t.held = map[pgcontract.Relation]pgcontract.LockSet{}
	}
	clear(t.held)
}

// add opens an envelope for every lock the statement takes. Its window is known once the group closes.
func (t *envelopeTracker) add(index int, statement pgcontract.StatementAnalysis) {
	for _, locked := range statement.LockedRelations() {
		already := t.held[locked.Relation]
		t.held[locked.Relation] = already.With(locked.Lock)
		t.pending = append(t.pending, pgcontract.LockEnvelope{
			Relation: locked.Relation,
			Lock:     locked.Lock,
			TxnGroup: statement.TxnGroup,
			OpenedBy: index,
			Covered:  already.Covers(locked.Lock),
		})
	}
	t.previous = statement
}

// close ends the open group before the statement at end. The envelopes run to the end of the group, since that is
// where the locks are released. A statement alone in its transaction gets no envelope.
func (t *envelopeTracker) close(end int) {
	if end-t.start > 1 {
		for _, envelope := range t.pending {
			envelope.StatementsWindow = end - envelope.OpenedBy
			t.out = append(t.out, envelope)
		}
	}
	t.pending = t.pending[:0]
}

// finish closes the last group and returns every envelope of the migration.
func (t *envelopeTracker) finish(end int) []pgcontract.LockEnvelope {
	t.close(end)
	return t.out
}

// sameTransaction reports whether two statements are in the same transaction explicit or implicit.
func sameTransaction(previous, next pgcontract.StatementAnalysis) bool {
	if previous.InTransaction {
		// Handle explicit transaction block, BEGIN ... COMMIT.
		return previous.TxnGroup == next.TxnGroup
	}
	if endsTransaction[previous.Command] {
		// A COMMIT or ROLLBACK part-way through a message ends its implicit transaction, the statements after it start another one.
		return false
	}
	// Handle the implicit transaction: one simple Query message or one extended protocol pipeline.
	return previous.Cycle == next.Cycle
}

// endsTransaction are the commands that close the transaction they run in, as applyTransaction treats them.
var endsTransaction = map[pgcontract.Command]bool{
	"COMMIT":              true,
	"ROLLBACK":            true,
	"PREPARE TRANSACTION": true,
}

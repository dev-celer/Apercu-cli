package pgclassify

import (
	"apercu-cli/internal/pgcontract"
	"apercu-cli/internal/pgparse/ir"
)

// eventRows is the rows each statement parsed from an event touched on the preview, -1 when unknown.
//
// The server answers every statement it completes, in order, and stops at the first error. A statement holding no
// command, only a comment, gets no answer. When the results don't line up with the statements, none of them is trusted.
func eventRows(statements []ir.Statement, event pgcontract.QueryEvent) []int64 {
	rows := make([]int64, len(statements))
	for i := range rows {
		rows[i] = -1
	}

	var answered []int
	for i, statement := range statements {
		if statement.Command != "EMPTY" {
			answered = append(answered, i)
		}
	}
	// Without an error every statement completed, with one the failing statement has no result.
	if event.Error == "" && len(event.Results) != len(answered) || event.Error != "" && len(event.Results) >= len(answered) {
		return rows
	}

	matched := make([]int64, len(event.Results))
	for k, result := range event.Results {
		count, ok := resultRows(statements[answered[k]], result)
		if !ok {
			return rows
		}
		matched[k] = count
	}
	for k, count := range matched {
		rows[answered[k]] = count
	}
	return rows
}

// resultRows checks the result answers the statement, and reads the rows it touched, -1 when it reports none.
func resultRows(statement ir.Statement, result pgcontract.StatementResult) (int64, bool) {
	counted := result.RowsAffected >= 0
	if statement.Unparsed != "" {
		// Nothing to check it against.
		return -1, true
	}

	var verb string
	switch statement.Command {
	case "INSERT", "UPDATE", "DELETE", "MERGE":
		verb = string(statement.Command)
	case "SELECT", "SELECT FOR":
		verb = "SELECT"
	case "COPY FROM", "COPY TO":
		verb = "COPY"
	case "CREATE TABLE AS", "CREATE MATERIALIZED VIEW":
		if !counted {
			// WITH NO DATA answers with the command itself.
			return -1, true
		}
		verb = "SELECT"
	case "EXECUTE", "FETCH":
		// Answered with the tag of what they run, which the statement does not tell.
		return -1, true
	default:
		return -1, !counted
	}
	return result.RowsAffected, counted && result.Verb() == verb
}

package pgcontract

import (
	"strconv"
	"strings"
	"time"
)

type QueryEvent struct {
	SQL       string    `json:"sql"`
	StartedAt time.Time `json:"started_at"`
	Cycle     int       `json:"cycle"`
	// Results is one entry per statement the server completed, in execution order.
	// The server stops a multi-statement event at its first error, so the statement that failed has no entry.
	Results []StatementResult `json:"results,omitempty"`
	Error   string            `json:"error,omitempty"`
}

// StatementResult is what the server answered one completed statement.
type StatementResult struct {
	CommandTag string `json:"command_tag"`
	// RowsAffected is the rows the statement touched, -1 when its tag carries none.
	RowsAffected int64 `json:"rows_affected"`
}

// ResultOf reads a CommandComplete tag, whose last word is the rows touched when the command reports any.
func ResultOf(tag string) StatementResult {
	result := StatementResult{CommandTag: tag, RowsAffected: -1}
	parts := strings.Fields(tag)
	if len(parts) == 0 {
		return result
	}
	if n, err := strconv.ParseInt(parts[len(parts)-1], 10, 64); err == nil {
		result.RowsAffected = n
	}
	return result
}

// Verb is the tag's first word: "INSERT" for "INSERT 0 5".
func (r StatementResult) Verb() string {
	verb, _, _ := strings.Cut(r.CommandTag, " ")
	return verb
}

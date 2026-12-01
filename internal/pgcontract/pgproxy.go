package pgcontract

import (
	"time"
)

type QueryEvent struct {
	SQL          string    `json:"sql"`
	StartedAt    time.Time `json:"started_at"`
	Cycle        int       `json:"cycle"`
	CommandTag   string    `json:"command_tag"`
	RowsAffected int64     `json:"rows_affected"`
	Error        string    `json:"error,omitempty"`
}

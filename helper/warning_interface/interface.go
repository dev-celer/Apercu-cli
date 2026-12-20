package warning_interface

import (
	databasehelper "apercu-cli/helper"
	"encoding/json"
)

type Warning interface {
	GetText() string
	GetTextLong() string
	GetLevel() Level
	GetCode() Code
	GetFullCode() string
	GetIsIdempotent() bool
	GetStateValues() (json.RawMessage, error)
	GetQuery() *databasehelper.QueryWithAffectedTables
}

// ExplainLinked is implemented by warnings raised by an explained query, which GetQuery leaves to migration statements;
// the source is the query file path or pg_stat_statements.
type ExplainLinked interface {
	GetExplainQuery() (source, query string)
}

// RelationLinked is implemented by warnings reported on a single relation; the zero name when there is none.
type RelationLinked interface {
	GetRelation() databasehelper.FullRelationName
}

// Recommended is implemented by warnings that can carry a safer way to write what raised them; empty when there is none.
type Recommended interface {
	GetRecommendation() string
}

type Code string

type Level uint8

func (l Level) String() string {
	switch l {
	case WarningLevelLow:
		return "low"
	case WarningLevelMedium:
		return "medium"
	case WarningLevelHigh:
		return "high"
	}
	return "unknown"
}

const (
	WarningLevelLow    Level = 1
	WarningLevelMedium Level = 2
	WarningLevelHigh   Level = 3
)

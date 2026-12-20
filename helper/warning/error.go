package warning

import (
	"apercu-cli/helper"
	"apercu-cli/helper/metrics"
	"apercu-cli/internal/pgcontract"
	"encoding/json"
	"log/slog"
)

// ErrorWarning is a statement production refuses, reported on a single relation the statement names.
type ErrorWarning struct {
	err      pgcontract.Error
	relation helper.FullRelationName
	query    *helper.QueryWithAffectedTables
}

func (w *ErrorWarning) GetText() string {
	return w.err.Message
}

func (w *ErrorWarning) GetTextLong() string {
	return w.GetText()
}

// GetLevel is always High: production cannot run the migration.
func (w *ErrorWarning) GetLevel() Level {
	return WarningLevelHigh
}

func (w *ErrorWarning) GetCode() Code {
	return Code(w.err.Code)
}

func (w *ErrorWarning) GetFullCode() string {
	return relationFullCode(w.GetCode(), w.relation)
}

// GetIsIdempotent is false: the migration runs once on the preview, so the warning is carried over.
func (w *ErrorWarning) GetIsIdempotent() bool {
	return false
}

type ErrorWarningState struct {
	Error    pgcontract.Error                `json:"error"`
	Relation helper.FullRelationName         `json:"relation"`
	Query    *helper.QueryWithAffectedTables `json:"query"`
}

func (w *ErrorWarning) GetStateValues() (json.RawMessage, error) {
	return json.Marshal(ErrorWarningState{
		Error:    w.err,
		Relation: w.relation,
		Query:    w.query,
	})
}

func (w *ErrorWarning) GetQuery() *helper.QueryWithAffectedTables {
	return w.query
}

func (w *ErrorWarning) GetRelation() helper.FullRelationName {
	return w.relation
}

// NewErrorWarnings converts an error into one warning per relation it names, so each relation can be ignored on its own.
// Only errors whose code was registered with RegisterErrorCodes are converted; the others are only reported.
func NewErrorWarnings(e pgcontract.Error, sql string) []Warning {
	if _, ok := errorCodes[Code(e.Code)]; !ok {
		return nil
	}

	relations := make([]helper.FullRelationName, 0, len(e.Relations))
	for _, r := range e.Relations {
		relations = append(relations, r.Name)
	}
	q := helper.QueryWithAffectedTables{
		Query:          sql,
		AffectedTables: relations,
	}

	if len(relations) == 0 {
		return []Warning{&ErrorWarning{err: e, query: &q}}
	}

	warnings := make([]Warning, 0, len(relations))
	for _, relation := range relations {
		warnings = append(warnings, &ErrorWarning{
			err:      e,
			relation: relation,
			query:    &q,
		})
	}
	return warnings
}

func errorWarningConverter(state json.RawMessage, _ *metrics.DatabaseMetrics) Warning {
	v := ErrorWarningState{}
	if err := json.Unmarshal(state, &v); err != nil {
		slog.Debug("Failed to unmarshal state", "error", err)
		return nil
	}

	return &ErrorWarning{
		err:      v.Error,
		relation: v.Relation,
		query:    v.Query,
	}
}

// errorCodes are the error codes that become warnings.
var errorCodes = map[Code]struct{}{}

// RegisterErrorCodes makes the errors of these codes warnings, rebuildable from the state file.
func RegisterErrorCodes(codes ...pgcontract.Code) {
	registerConverter(errorWarningConverter, codes...)
	for _, c := range codes {
		errorCodes[Code(c)] = struct{}{}
	}
}

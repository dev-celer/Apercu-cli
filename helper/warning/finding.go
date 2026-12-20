package warning

import (
	"apercu-cli/helper"
	"apercu-cli/helper/metrics"
	"apercu-cli/internal/pgcontract"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
)

// FindingWarning is a finding of the statement classifier, reported on a single relation.
type FindingWarning struct {
	finding  pgcontract.Finding
	relation helper.FullRelationName
	query    *helper.QueryWithAffectedTables
}

func (w *FindingWarning) GetText() string {
	return w.finding.Message
}

func (w *FindingWarning) GetTextLong() string {
	return w.GetText()
}

func (w *FindingWarning) GetLevel() Level {
	switch w.finding.Level {
	case pgcontract.LevelMedium:
		return WarningLevelMedium
	case pgcontract.LevelHigh:
		return WarningLevelHigh
	}
	return WarningLevelLow
}

func (w *FindingWarning) GetCode() Code {
	return Code(w.finding.Code)
}

func (w *FindingWarning) GetFullCode() string {
	return relationFullCode(w.GetCode(), w.relation)
}

func (w *FindingWarning) GetIsIdempotent() bool {
	return false
}

type FindingWarningState struct {
	Finding  pgcontract.Finding              `json:"finding"`
	Relation helper.FullRelationName         `json:"relation"`
	Query    *helper.QueryWithAffectedTables `json:"query"`
}

func (w *FindingWarning) GetStateValues() (json.RawMessage, error) {
	v := FindingWarningState{
		Finding:  w.finding,
		Relation: w.relation,
		Query:    w.query,
	}
	return json.Marshal(v)
}

func (w *FindingWarning) GetQuery() *helper.QueryWithAffectedTables {
	return w.query
}

func (w *FindingWarning) GetRelation() helper.FullRelationName {
	return w.relation
}

func (w *FindingWarning) GetRecommendation() string {
	return w.finding.Recommendation
}

// relationFullCode keys a warning on the relation it is reported on, the bare code when there is none.
func relationFullCode(code Code, relation helper.FullRelationName) string {
	if relation == (helper.FullRelationName{}) {
		return string(code)
	}
	return fmt.Sprintf("%s.%s", code, FormatKey(relation.String()))
}

// NewFindingWarnings converts a finding into one warning per distinct target relation, so each relation
// can be ignored on its own. Only graded WARN findings are converted for now.
func NewFindingWarnings(f pgcontract.Finding, sql string) []Warning {
	if f.Severity != pgcontract.SeverityWarn || !f.Level.Decided() {
		return nil
	}

	// The same relation can be targeted under several roles
	relations := make([]helper.FullRelationName, 0, len(f.Targets))
	for _, t := range f.Targets {
		if !slices.Contains(relations, t.Relation.Name) {
			relations = append(relations, t.Relation.Name)
		}
	}

	q := helper.QueryWithAffectedTables{
		Query:          sql,
		AffectedTables: relations,
	}

	if len(relations) == 0 {
		return []Warning{&FindingWarning{finding: f, query: &q}}
	}

	warnings := make([]Warning, 0, len(relations))
	for _, relation := range relations {
		warnings = append(warnings, &FindingWarning{
			finding:  f,
			relation: relation,
			query:    &q,
		})
	}
	return warnings
}

func findingWarningConverter(state json.RawMessage, _ *metrics.DatabaseMetrics) Warning {
	v := FindingWarningState{}
	err := json.Unmarshal(state, &v)
	if err != nil {
		slog.Debug("Failed to unmarshal state", "error", err)
		return nil
	}

	return &FindingWarning{
		finding:  v.Finding,
		relation: v.Relation,
		query:    v.Query,
	}
}

// RegisterFindingCodes makes the warnings of these finding codes rebuildable from the state file.
func RegisterFindingCodes(codes ...pgcontract.Code) {
	registerConverter(findingWarningConverter, codes...)
}

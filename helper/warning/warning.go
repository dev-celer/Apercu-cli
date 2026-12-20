package warning

import (
	"apercu-cli/config"
	"apercu-cli/helper"
	"apercu-cli/helper/metrics"
	"apercu-cli/helper/warning_interface"
	"apercu-cli/internal/pgcontract"
	"encoding/json"
	"fmt"
	"log"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"strings"
)

type Warning = warning_interface.Warning

type ExplainLinked = warning_interface.ExplainLinked

type Recommended = warning_interface.Recommended

type RelationLinked = warning_interface.RelationLinked

type Code = warning_interface.Code

type Level = warning_interface.Level

const (
	WarningLevelLow    = warning_interface.WarningLevelLow
	WarningLevelMedium = warning_interface.WarningLevelMedium
	WarningLevelHigh   = warning_interface.WarningLevelHigh
)

// isNilWarning reports whether a warning is nil, either as a nil interface or as a
// typed-nil pointer wrapped in a non-nil interface
func isNilWarning(w Warning) bool {
	if w == nil {
		return true
	}
	v := reflect.ValueOf(w)
	return v.Kind() == reflect.Ptr && v.IsNil()
}

func PrintWarning(w Warning) {
	if isNilWarning(w) {
		return
	}
	_, _ = fmt.Fprintln(log.Writer(), fmt.Sprintf("WARNING: %s", w.GetTextLong()))
}

func FormatKey(key string) string {
	key = strings.ReplaceAll(key, " ", "_")
	key = strings.ReplaceAll(key, "/", "_")
	key = strings.ReplaceAll(key, "\"", "")
	return key
}

// rebuildWarning rebuilds a warning from its state payload, nil when its code has no converter or the payload is unusable.
func rebuildWarning(fullCode string, state json.RawMessage, prodMetrics *metrics.DatabaseMetrics) Warning {
	f, ok := warningConverter[codeOf(fullCode)]
	if !ok {
		slog.Debug("unknown code", "fullCode", fullCode)
		return nil
	}

	w := f(state, prodMetrics)
	if isNilWarning(w) {
		slog.Debug("warning could not be rebuilt from state", "fullCode", fullCode)
		return nil
	}
	return w
}

// registerConverter gives each code the converter, keeping the one a code already has.
func registerConverter(converter func(state json.RawMessage, prodMetrics *metrics.DatabaseMetrics) Warning, codes ...pgcontract.Code) {
	for _, c := range codes {
		if _, exists := warningConverter[Code(c)]; exists {
			slog.Debug("code already has a converter, skipping", "code", c)
			continue
		}
		warningConverter[Code(c)] = converter
	}
}

// codeOf is the code of a full code, CODE.key.
func codeOf(fullCode string) Code {
	code, _, _ := strings.Cut(fullCode, ".")
	return Code(code)
}

var warningConverter map[Code]func(state json.RawMessage, prodMetrics *metrics.DatabaseMetrics) Warning = make(map[Code]func(state json.RawMessage, prodMetrics *metrics.DatabaseMetrics) Warning)

type WarningStore struct {
	Warnings []Warning `json:"warnings" yaml:"warnings"`
}

func NewWarningStore() *WarningStore {
	return &WarningStore{Warnings: make([]Warning, 0)}
}

// AddWarning adds a warning, merged with any entry of the same full code: the higher level is kept, the first one on a tie.
func (s *WarningStore) AddWarning(w Warning) {
	if isNilWarning(w) {
		return
	}
	fullCode := w.GetFullCode()
	i := slices.IndexFunc(s.Warnings, func(e Warning) bool { return e.GetFullCode() == fullCode })
	switch {
	case i == -1:
		s.Warnings = append(s.Warnings, w)
	case w.GetLevel() > s.Warnings[i].GetLevel():
		s.Warnings[i] = w
	}
}

func (s *WarningStore) AddWarnings(w []Warning) {
	for _, w := range w {
		s.AddWarning(w)
	}
}

func (s *WarningStore) AddWarningAndPrint(w Warning) {
	PrintWarning(w)
	s.AddWarning(w)
}

func (s *WarningStore) AddWarningsAndPrint(w []Warning) {
	for _, w := range w {
		s.AddWarningAndPrint(w)
	}
}

type WarningPerQuery struct {
	Query          string
	AffectedTables []helper.FullRelationName
	Warnings       []Warning
}

func (s *WarningStore) GetWarningsPerQuery() []WarningPerQuery {
	out := make([]WarningPerQuery, 0)
	for _, w := range s.Warnings {
		// Ignore all warning that aren't linked to a query
		if w.GetQuery() == nil {
			continue
		}

		idx := slices.IndexFunc(out, func(q WarningPerQuery) bool { return q.Query == w.GetQuery().Query })
		if idx == -1 {
			out = append(out, WarningPerQuery{
				Query:          w.GetQuery().Query,
				AffectedTables: w.GetQuery().AffectedTables,
				Warnings:       []Warning{w},
			})
			continue
		}

		out[idx].Warnings = append(out[idx].Warnings, w)
	}

	return out
}

func (s *WarningStore) GetWarningsRaw() []Warning {
	return s.Warnings
}

func (s *WarningStore) GetWarnings() []Warning {
	return s.Warnings
}

// ReconcileWarningsWithState sorts this run's warnings into the New, Open, Fixed and Ignored buckets against the last
// run's state (rules in docs/warning.md), then updates the state. Parked warnings count as reported last run, so one no
// longer ignored is open again. The store is left with the reported warnings: this run's, then the carried-over ones.
func (s *WarningStore) ReconcileWarningsWithState(state *config.DatabaseState, ignore IgnoreList, prodMetrics *metrics.DatabaseMetrics) Buckets {
	b, persisted, parked := s.reconcile(state, ignore, prodMetrics, true)
	state.LastWarnings = stateOf(persisted)
	state.IgnoredLastWarnings = stateOf(parked)
	return b
}

// ReconcileFailedRun sorts the warnings of a run that stopped early like ReconcileWarningsWithState, but leaves the
// state untouched and keeps an idempotent warning that wasn't reproduced open: the step reproducing it may not have run.
func (s *WarningStore) ReconcileFailedRun(state *config.DatabaseState, ignore IgnoreList, prodMetrics *metrics.DatabaseMetrics) Buckets {
	b, _, _ := s.reconcile(state, ignore, prodMetrics, false)
	return b
}

// reconcile buckets the warnings and returns those to persist in last_warnings and to park in ignored_last_warnings.
// An incomplete run fixes nothing.
func (s *WarningStore) reconcile(state *config.DatabaseState, ignore IgnoreList, prodMetrics *metrics.DatabaseMetrics, complete bool) (b Buckets, persisted, parked []Warning) {
	last := make(map[string]json.RawMessage, len(state.LastWarnings)+len(state.IgnoredLastWarnings))
	maps.Copy(last, state.IgnoredLastWarnings)
	maps.Copy(last, state.LastWarnings)

	var reported, kept []Warning
	ignored := make(map[string]Warning)
	classify := func(w Warning, reproduced, wasReported bool) {
		fullCode := w.GetFullCode()
		switch {
		case isIgnoredOnPR(state, fullCode):
			ignored[fullCode] = w
			if !w.GetIsIdempotent() {
				parked = append(parked, w)
			}
		case !reproduced && w.GetIsIdempotent() && complete:
			b.Fixed = append(b.Fixed, w)
		case ignore.Matches(fullCode):
			ignored[fullCode] = w
			kept = append(kept, w)
		case wasReported:
			b.Open = append(b.Open, w)
			reported = append(reported, w)
		default:
			b.New = append(b.New, w)
			reported = append(reported, w)
		}
	}

	// Warnings reported this run, then those reported last run that this run didn't reproduce
	for _, w := range s.Warnings {
		_, wasReported := last[w.GetFullCode()]
		delete(last, w.GetFullCode())
		classify(w, true, wasReported)
	}
	for _, fullCode := range slices.Sorted(maps.Keys(last)) {
		if w := rebuildWarning(fullCode, last[fullCode], prodMetrics); w != nil {
			classify(w, false, true)
		}
	}

	// Other ignored warnings are rebuilt from the payload stored with the ignore
	for fullCode, payload := range state.IgnoredWarnings {
		if _, ok := ignored[fullCode]; ok {
			continue
		}
		if w := rebuildWarning(fullCode, payload, prodMetrics); w != nil {
			ignored[fullCode] = w
		}
	}
	for _, fullCode := range slices.Sorted(maps.Keys(ignored)) {
		source := IgnoredOnPR
		if ignore.Matches(fullCode) {
			source = IgnoredInConfig
		}
		b.Ignored = append(b.Ignored, IgnoredWarning{Warning: ignored[fullCode], Source: source})
	}

	s.Warnings = reported
	return b, slices.Concat(reported, kept), parked
}

func isIgnoredOnPR(state *config.DatabaseState, fullCode string) bool {
	_, ok := state.IgnoredWarnings[fullCode]
	return ok
}

// stateOf maps warnings' full codes to their state payloads, skipping the ones that fail to serialise.
func stateOf(ws []Warning) map[string]json.RawMessage {
	state := make(map[string]json.RawMessage, len(ws))
	for _, w := range ws {
		v, err := w.GetStateValues()
		if err != nil {
			slog.Error("Failed to store warning to state", "code", w.GetFullCode(), "error", err)
			continue
		}
		state[w.GetFullCode()] = v
	}
	return state
}

func (s *WarningStore) MarshalJSON() (data []byte, err error) {
	return Warnings(s.Warnings).MarshalJSON()
}

func (s *WarningStore) MarshalYAML() (any, error) {
	return Warnings(s.Warnings).MarshalYAML()
}

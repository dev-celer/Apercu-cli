package warning

import (
	"apercu-cli/config"
	"apercu-cli/helper"
	"apercu-cli/helper/metrics"
	"apercu-cli/helper/warning_interface"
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

func (s *WarningStore) PopulateRawStateWarnings(prodMetrics *metrics.DatabaseMetrics) []Warning {
	warnings := make([]Warning, 0)
	slog.Debug("Converting state to warnings")

	for _, fullCode := range slices.Sorted(maps.Keys(s.rawStateWarnings)) {
		if w := rebuildWarning(fullCode, s.rawStateWarnings[fullCode], prodMetrics); w != nil {
			warnings = append(warnings, w)
		}
	}

	s.rawStateWarnings = make(map[string]json.RawMessage)
	return warnings
}

// rebuildWarning rebuilds a warning from its state payload, nil when its code has no converter or the payload is unusable.
func rebuildWarning(fullCode string, state json.RawMessage, prodMetrics *metrics.DatabaseMetrics) Warning {
	code, key, _ := strings.Cut(fullCode, ".")
	slog.Debug("handling warning", "code", code, "key", key)

	f, ok := warningConverter[Code(code)]
	if !ok {
		slog.Debug("unknown code", "code", code)
		return nil
	}

	w := f(state, prodMetrics)
	if isNilWarning(w) {
		slog.Debug("warning could not be rebuilt from state", "code", code, "key", key)
		return nil
	}
	return w
}

var warningConverter map[Code]func(state json.RawMessage, prodMetrics *metrics.DatabaseMetrics) Warning = make(map[Code]func(state json.RawMessage, prodMetrics *metrics.DatabaseMetrics) Warning)

type WarningStore struct {
	Warnings         []Warning `json:"warnings" yaml:"warnings"`
	rawStateWarnings map[string]json.RawMessage
}

func NewWarningStore() *WarningStore {
	return &WarningStore{Warnings: make([]Warning, 0), rawStateWarnings: make(map[string]json.RawMessage)}
}

// AddWarning adds a warning, merged with any entry of the same full code: the higher level is kept, the first one on a tie.
func (s *WarningStore) AddWarning(w Warning) {
	if isNilWarning(w) {
		return
	}
	i := slices.IndexFunc(s.Warnings, func(e Warning) bool { return e.GetFullCode() == w.GetFullCode() })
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

// ReconcileWarningsWithState sorts this run's warnings into buckets against the last run's state, then updates the state:
//   - New: reported this run, not last run.
//   - Open: reported this run and last run, or carried over: reported last run, not reproduced, not idempotent.
//   - Fixed: reported last run, not reproduced, idempotent.
//   - Ignored: every warning of ignored_warnings. It is neither reported nor written to last_warnings.
//
// An idempotent warning comes back on every run while its cause is there, so one missing from this run is fixed.
// A non-idempotent warning comes from a migration that ran once on the preview, so it is kept until the preview is reset.
// Being never reproduced, an ignored non-idempotent warning is parked in ignored_last_warnings, and moved back to
// last_warnings once it is no longer ignored, which makes it open again.
// The store is left with the reported warnings: New, then Open.
func (s *WarningStore) ReconcileWarningsWithState(state *config.DatabaseState, prodMetrics *metrics.DatabaseMetrics) Buckets {
	if state == nil {
		return Buckets{New: slices.Clone(s.Warnings)}
	}

	var b Buckets
	isIgnored := func(fullCode string) bool {
		_, ok := state.IgnoredWarnings[fullCode]
		return ok
	}
	last := maps.Clone(state.LastWarnings)
	if last == nil {
		last = make(map[string]json.RawMessage)
	}
	parked := make(map[string]json.RawMessage)
	ignored := make(map[string]Warning)

	// Parked warnings no longer ignored are restored as reported last run
	for fullCode, payload := range state.IgnoredLastWarnings {
		if _, ok := last[fullCode]; !ok && !isIgnored(fullCode) {
			last[fullCode] = payload
		}
	}

	// Warnings reported this run
	reported := make([]Warning, 0, len(s.Warnings))
	for _, w := range s.Warnings {
		fullCode := w.GetFullCode()
		_, wasReported := last[fullCode]
		delete(last, fullCode)

		switch {
		case isIgnored(fullCode):
			ignored[fullCode] = w
			if !w.GetIsIdempotent() {
				if v, err := w.GetStateValues(); err != nil {
					slog.Error("Failed to park ignored warning in state", "code", fullCode, "error", err)
				} else {
					parked[fullCode] = v
				}
			}
		case wasReported:
			b.Open = append(b.Open, w)
			reported = append(reported, w)
		default:
			b.New = append(b.New, w)
			reported = append(reported, w)
		}
	}

	// Warnings reported last run that this run didn't reproduce
	for _, fullCode := range slices.Sorted(maps.Keys(last)) {
		w := rebuildWarning(fullCode, last[fullCode], prodMetrics)
		if w == nil {
			continue
		}

		switch {
		case isIgnored(fullCode):
			ignored[fullCode] = w
			if !w.GetIsIdempotent() {
				parked[fullCode] = last[fullCode]
			}
		case w.GetIsIdempotent():
			b.Fixed = append(b.Fixed, w)
		default:
			b.Open = append(b.Open, w)
			reported = append(reported, w)
		}
	}

	// Parked warnings still ignored stay parked
	for fullCode, payload := range state.IgnoredLastWarnings {
		if !isIgnored(fullCode) {
			continue
		}
		if _, ok := parked[fullCode]; !ok {
			parked[fullCode] = payload
		}
		if _, ok := ignored[fullCode]; !ok {
			if w := rebuildWarning(fullCode, payload, prodMetrics); w != nil {
				ignored[fullCode] = w
			}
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
		b.Ignored = append(b.Ignored, IgnoredWarning{Warning: ignored[fullCode], Source: IgnoredOnPR})
	}

	// Update the store and the state
	s.Warnings = reported
	state.LastWarnings = make(map[string]json.RawMessage, len(reported))
	for _, w := range reported {
		v, err := w.GetStateValues()
		if err != nil {
			slog.Error("Failed to store warnings to state", "code", w.GetFullCode(), "error", err)
			continue
		}
		state.LastWarnings[w.GetFullCode()] = v
	}
	state.IgnoredLastWarnings = parked
	return b
}

func (s *WarningStore) MarshalJSON() (data []byte, err error) {
	return Warnings(s.Warnings).MarshalJSON()
}

func (s *WarningStore) UnmarshalJSON(data []byte) error {
	var state map[string]json.RawMessage
	if err := json.Unmarshal(data, &state); err != nil {
		return err
	}
	s.rawStateWarnings = state
	return nil
}

func (s *WarningStore) MarshalYAML() (any, error) {
	return Warnings(s.Warnings).MarshalYAML()
}

func (s *WarningStore) UnmarshalYAML(unmarshal func(any) error) error {
	var decoded map[string]any
	if err := unmarshal(&decoded); err != nil {
		return err
	}
	state := make(map[string]json.RawMessage, len(decoded))
	for fullCode, v := range decoded {
		raw, err := json.Marshal(v)
		if err != nil {
			return fmt.Errorf("failed to deserialize warning %s: %w", fullCode, err)
		}
		state[fullCode] = raw
	}
	s.rawStateWarnings = state
	return nil
}

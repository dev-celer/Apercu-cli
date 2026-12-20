package warning

import (
	"encoding/json"
	"fmt"
)

// WarningStatus tells a reported warning first reported this run from one reported before.
type WarningStatus string

const (
	WarningStatusNew  WarningStatus = "new"
	WarningStatusOpen WarningStatus = "open"
)

// IgnoreSource is where a warning was ignored.
type IgnoreSource string

const (
	IgnoredOnPR IgnoreSource = "pr"
)

type IgnoredWarning struct {
	Warning Warning
	Source  IgnoreSource
}

// Buckets are the warnings of a run sorted against the last run's state by ReconcileWarningsWithState.
type Buckets struct {
	New     Warnings
	Open    Warnings
	Fixed   Warnings
	Ignored IgnoredWarnings
}

// Status maps each reported warning's full code to its status.
func (b Buckets) Status() map[string]WarningStatus {
	status := make(map[string]WarningStatus, len(b.New)+len(b.Open))
	for _, w := range b.New {
		status[w.GetFullCode()] = WarningStatusNew
	}
	for _, w := range b.Open {
		status[w.GetFullCode()] = WarningStatusOpen
	}
	return status
}

// Warnings serialises as full code to state payload, the format of the state file.
type Warnings []Warning

func (ws Warnings) toState() (map[string]json.RawMessage, error) {
	state := make(map[string]json.RawMessage, len(ws))
	for _, w := range ws {
		v, err := w.GetStateValues()
		if err != nil {
			return nil, fmt.Errorf("failed to serialize warning %s: %w", w.GetFullCode(), err)
		}
		state[w.GetFullCode()] = v
	}
	return state, nil
}

func (ws Warnings) MarshalJSON() ([]byte, error) {
	state, err := ws.toState()
	if err != nil {
		return nil, err
	}
	return json.Marshal(state)
}

func (ws Warnings) MarshalYAML() (any, error) {
	state, err := ws.toState()
	if err != nil {
		return nil, err
	}
	out := make(map[string]any, len(state))
	for fullCode, raw := range state {
		if out[fullCode], err = payloadToAny(fullCode, raw); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// IgnoredWarnings serialises as full code to where it was ignored and its state payload.
type IgnoredWarnings []IgnoredWarning

type ignoredWarningState struct {
	Source  IgnoreSource `json:"source" yaml:"source"`
	Payload any          `json:"payload" yaml:"payload"`
}

func (ws IgnoredWarnings) toState(decodePayload bool) (map[string]ignoredWarningState, error) {
	state := make(map[string]ignoredWarningState, len(ws))
	for _, iw := range ws {
		fullCode := iw.Warning.GetFullCode()
		raw, err := iw.Warning.GetStateValues()
		if err != nil {
			return nil, fmt.Errorf("failed to serialize warning %s: %w", fullCode, err)
		}
		var payload any = raw
		if decodePayload {
			if payload, err = payloadToAny(fullCode, raw); err != nil {
				return nil, err
			}
		}
		state[fullCode] = ignoredWarningState{Source: iw.Source, Payload: payload}
	}
	return state, nil
}

func (ws IgnoredWarnings) MarshalJSON() ([]byte, error) {
	state, err := ws.toState(false)
	if err != nil {
		return nil, err
	}
	return json.Marshal(state)
}

func (ws IgnoredWarnings) MarshalYAML() (any, error) {
	return ws.toState(true)
}

// payloadToAny decodes a state payload into plain values, for YAML output.
func payloadToAny(fullCode string, raw json.RawMessage) (any, error) {
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return nil, fmt.Errorf("failed to serialize warning %s: %w", fullCode, err)
	}
	return v, nil
}

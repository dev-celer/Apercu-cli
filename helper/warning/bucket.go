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
	IgnoredOnPR     IgnoreSource = "pr"
	IgnoredInConfig IgnoreSource = "config"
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
	// Carried is the full codes of the Open warnings this run didn't reproduce, restored ones included
	Carried map[string]bool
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

// statePayload is a warning's state payload: raw JSON, decoded into plain values for YAML.
type statePayload json.RawMessage

func (p statePayload) MarshalJSON() ([]byte, error) {
	return json.RawMessage(p).MarshalJSON()
}

func (p statePayload) MarshalYAML() (any, error) {
	var v any
	err := json.Unmarshal(p, &v)
	return v, err
}

func payloadOf(w Warning) (statePayload, error) {
	v, err := w.GetStateValues()
	if err != nil {
		return nil, fmt.Errorf("failed to serialize warning %s: %w", w.GetFullCode(), err)
	}
	return statePayload(v), nil
}

// Warnings serialises as full code to state payload, the format of the state file.
type Warnings []Warning

func (ws Warnings) toState() (map[string]statePayload, error) {
	state := make(map[string]statePayload, len(ws))
	for _, w := range ws {
		p, err := payloadOf(w)
		if err != nil {
			return nil, err
		}
		state[w.GetFullCode()] = p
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
	return ws.toState()
}

// IgnoredWarnings serialises as full code to where it was ignored and its state payload.
type IgnoredWarnings []IgnoredWarning

type ignoredWarningState struct {
	Source  IgnoreSource `json:"source" yaml:"source"`
	Payload statePayload `json:"payload" yaml:"payload"`
}

func (ws IgnoredWarnings) toState() (map[string]ignoredWarningState, error) {
	state := make(map[string]ignoredWarningState, len(ws))
	for _, iw := range ws {
		p, err := payloadOf(iw.Warning)
		if err != nil {
			return nil, err
		}
		state[iw.Warning.GetFullCode()] = ignoredWarningState{Source: iw.Source, Payload: p}
	}
	return state, nil
}

func (ws IgnoredWarnings) MarshalJSON() ([]byte, error) {
	state, err := ws.toState()
	if err != nil {
		return nil, err
	}
	return json.Marshal(state)
}

func (ws IgnoredWarnings) MarshalYAML() (any, error) {
	return ws.toState()
}

package output

import (
	"apercu-cli/helper"
	"apercu-cli/helper/warning"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type mockedWarning struct {
	desc         string
	isIdempotent bool
}

const (
	MockedCode warning.Code = "MOCK_WARN"
)

func (w *mockedWarning) GetText() string {
	return w.desc
}

func (w *mockedWarning) GetTextLong() string { return w.GetText() }

func (w *mockedWarning) GetLevel() warning.Level {
	return warning.WarningLevelMedium
}

func (w *mockedWarning) GetCode() warning.Code {
	return MockedCode
}

func (w *mockedWarning) GetFullCode() string { return string(w.GetCode()) }

func (w *mockedWarning) GetIsIdempotent() bool { return w.isIdempotent }

func (w *mockedWarning) GetStateValues() (json.RawMessage, error) { return json.RawMessage{}, nil }

func (w *mockedWarning) GetQuery() *helper.QueryWithAffectedTables { return nil }

func (w *mockedWarning) PrintWarning() {}

func TestSetWarningBuckets_JSON(t *testing.T) {
	t.Parallel()

	newWarning := warning.NewStateFileWarning("new.json")
	openWarning := warning.NewStateFileWarning("open.json")
	fixedWarning := warning.NewStateFileWarning("fixed.json")
	ignoredWarning := warning.NewStateFileWarning("ignored.json")

	o := NewPreviewOutput()
	o.Warnings.AddWarnings([]warning.Warning{newWarning, openWarning})
	o.SetWarningBuckets(warning.Buckets{
		New:     warning.Warnings{newWarning},
		Open:    warning.Warnings{openWarning},
		Fixed:   warning.Warnings{fixedWarning},
		Ignored: warning.IgnoredWarnings{{Warning: ignoredWarning, Source: warning.IgnoredOnPR}},
	})

	data, err := json.Marshal(o)
	require.NoError(t, err)

	var got struct {
		Warnings        map[string]json.RawMessage `json:"warnings"`
		WarningStatus   map[string]string          `json:"warning_status"`
		FixedWarnings   map[string]json.RawMessage `json:"fixed_warnings"`
		IgnoredWarnings map[string]struct {
			Source  string          `json:"source"`
			Payload json.RawMessage `json:"payload"`
		} `json:"ignored_warnings"`
	}
	require.NoError(t, json.Unmarshal(data, &got))

	assert.Len(t, got.Warnings, 2)
	assert.Equal(t, map[string]string{
		newWarning.GetFullCode():  "new",
		openWarning.GetFullCode(): "open",
	}, got.WarningStatus)
	assert.JSONEq(t, `{"path":"fixed.json"}`, string(got.FixedWarnings[fixedWarning.GetFullCode()]))
	require.Contains(t, got.IgnoredWarnings, ignoredWarning.GetFullCode())
	assert.Equal(t, "pr", got.IgnoredWarnings[ignoredWarning.GetFullCode()].Source)
	assert.JSONEq(t, `{"path":"ignored.json"}`, string(got.IgnoredWarnings[ignoredWarning.GetFullCode()].Payload))
}

func TestSetWarningBuckets_EmptyOmitted(t *testing.T) {
	t.Parallel()

	o := NewPreviewOutput()
	o.SetWarningBuckets(warning.Buckets{})
	data, err := json.Marshal(o)
	require.NoError(t, err)
	assert.NotContains(t, string(data), "warning_status")
	assert.NotContains(t, string(data), "fixed_warnings")
	assert.NotContains(t, string(data), "ignored_warnings")
}

// recommendedWarning is a mocked warning that carries a recommendation.
type recommendedWarning struct{ mockedWarning }

func (w *recommendedWarning) GetRecommendation() string { return "do it the safe way" }

func (w *recommendedWarning) GetFullCode() string { return "MOCK_WARN.recommended" }

func TestDecide(t *testing.T) {
	t.Parallel()

	failedSeed := &OutputDatabaseSeeding{FailedCount: 1}
	cases := []struct {
		name    string
		step    FailedStep
		prod    bool
		seeding *OutputDatabaseSeeding
		want    warning.Decision
	}{
		// Mapping only: the rules themselves are tested in helper/warning
		{name: "failed seed leaves it to the warnings", prod: true, seeding: failedSeed, want: warning.DecisionSafe},
		{name: "production unread", want: warning.DecisionReview},
		{name: "migration failed", step: StepMigration, prod: true, want: warning.DecisionUnsafe},
		{name: "metrics capture failed", step: StepMetricsCapture, prod: true, want: warning.DecisionFailed},
		{name: "preview branch failed", step: StepPreviewBranch, want: warning.DecisionFailed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			o := NewPreviewOutput()
			o.Production.StatsRead = tc.prod
			o.Seeding = tc.seeding
			if tc.step != "" {
				o.SetFailure(tc.step, errors.New("boom"))
			}
			o.Decide()
			assert.Equal(t, tc.want, o.Decision)
		})
	}
}

func TestDecide_ImprovementAvailable(t *testing.T) {
	t.Parallel()

	o := NewPreviewOutput()
	o.Warnings.AddWarning(&mockedWarning{desc: "w", isIdempotent: true})
	o.Decide()
	assert.False(t, o.ImprovementAvailable)

	o.Warnings.AddWarning(&recommendedWarning{mockedWarning{desc: "r"}})
	o.Decide()
	assert.True(t, o.ImprovementAvailable)
}

func TestFailureAndProduction_JSON(t *testing.T) {
	t.Parallel()

	o := NewPreviewOutput()
	o.Production = OutputProduction{StatsRead: true, ServerVersion: "16.4"}
	o.Decide()
	data, err := json.Marshal(o)
	require.NoError(t, err)
	assert.NotContains(t, string(data), "failed_step")
	assert.NotContains(t, string(data), `"error"`)
	assert.Contains(t, string(data), `"production":{"stats_read":true,"server_version":"16.4"}`)
	assert.Contains(t, string(data), `"decision":"safe"`)

	o.SetFailure(StepMigration, errors.New("migration failed: exit status 1"))
	o.Decide()
	data, err = json.Marshal(o)
	require.NoError(t, err)
	assert.Contains(t, string(data), `"failed_step":"migration"`)
	assert.Contains(t, string(data), `"error":"migration failed: exit status 1"`)
	assert.Contains(t, string(data), `"decision":"unsafe"`)
}

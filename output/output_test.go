package output

import (
	"apercu-cli/helper"
	metricshelper "apercu-cli/helper/metrics"
	"apercu-cli/helper/warning"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type mockedWarning struct {
	desc         string
	isIdempotent bool
	keys         []string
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

func newMockedWarning(desc string, isIdempotent bool, keys []string) *mockedWarning {
	return &mockedWarning{
		desc:         desc,
		isIdempotent: isIdempotent,
		keys:         keys,
	}
}

func strPtr(s string) *string { return &s }

func TestRenderMarkdown_Empty(t *testing.T) {
	t.Parallel()
	o := NewPreviewOutput()
	md, err := o.RenderMarkdown()
	require.NoError(t, err)
	assert.Contains(t, md, "## Apercu migration report")
}

func TestRenderMarkdown_MigrationAndSeeding(t *testing.T) {
	t.Parallel()
	warningStore := warning.NewWarningStore()
	warningStore.AddWarning(newMockedWarning("top-level warn", false, nil))
	o := PreviewOutput{
		Migration: &OutputDatabaseMigration{
			Count:    3,
			Duration: "2s",
			Logs:     strPtr("running migration 1\nrunning migration 2"),
			Metrics: &OutputDatabaseMetrics{
				Prod:       metricshelper.DatabaseMetrics{},
				SchemaDiff: make(map[string]*metricshelper.SchemaDiff),
				Explains:   make(map[string][]OutputDatabaseExplainQuery),
				Storage: OutputDatabaseStorageMetrics{
					InitialSize: 10,
					FinalSize:   20,
					WALDelta:    5,
				},
			},
		},
		Seeding: &OutputDatabaseSeeding{
			Logs:         new("seeding..."),
			SuccessCount: 4,
			FailedCount:  1,
			Duration:     "500ms",
		},
		Warnings: warningStore,
	}

	md, err := o.RenderMarkdown()
	require.NoError(t, err)

	assert.Contains(t, md, "Migration took 2s")
	assert.Contains(t, md, "1 warning(s) generated across 3 migration(s)")

	assert.Contains(t, md, "4 succeeded - 1 failed")

	assert.Contains(t, md, "top-level warn")
}

func TestRenderMarkdown_SkipsEmptyLogs(t *testing.T) {
	t.Parallel()
	o := NewPreviewOutput()
	o.Migration = NewMigrationOutput()
	md, err := o.RenderMarkdown()
	require.NoError(t, err)
	assert.NotContains(t, md, "<details>")
}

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

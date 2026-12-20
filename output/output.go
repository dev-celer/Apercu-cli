package output

import (
	"apercu-cli/helper"
	formathelper "apercu-cli/helper/format"
	metricshelper "apercu-cli/helper/metrics"
	"apercu-cli/helper/warning"
	"apercu-cli/internal/pgclassify/grade"
	"apercu-cli/internal/pgcontract"
	"bytes"
	"fmt"
	"strconv"
	"strings"
	"text/template"
)

type PreviewOutput struct {
	Decision warning.Decision `yaml:"decision" json:"decision"`
	// The step that stopped a failed run and its error, absent otherwise
	FailedStep FailedStep `yaml:"failed_step,omitempty" json:"failed_step,omitempty"`
	Error      string     `yaml:"error,omitempty" json:"error,omitempty"`
	// A reported warning carries a recommendation
	ImprovementAvailable bool                     `yaml:"improvement_available" json:"improvement_available"`
	Production           OutputProduction         `yaml:"production" json:"production"`
	Migration            *OutputDatabaseMigration `yaml:"migration" json:"migration"`
	Seeding              *OutputDatabaseSeeding   `yaml:"seeding" json:"seeding"`
	// Reported warnings: new and still open
	Warnings        *warning.WarningStore            `yaml:"warnings,omitempty" json:"warnings,omitempty"`
	WarningStatus   map[string]warning.WarningStatus `yaml:"warning_status,omitempty" json:"warning_status,omitempty"`
	FixedWarnings   warning.Warnings                 `yaml:"fixed_warnings,omitempty" json:"fixed_warnings,omitempty"`
	IgnoredWarnings warning.IgnoredWarnings          `yaml:"ignored_warnings,omitempty" json:"ignored_warnings,omitempty"`
}

func NewPreviewOutput() *PreviewOutput {
	return &PreviewOutput{
		Warnings: warning.NewWarningStore(),
	}
}

// SetWarningBuckets stores the reconciliation's buckets next to the reported warnings.
func (o *PreviewOutput) SetWarningBuckets(b warning.Buckets) {
	o.WarningStatus = b.Status()
	o.FixedWarnings = b.Fixed
	o.IgnoredWarnings = b.Ignored
}

// SetFailure records the step that stopped the run and its error.
func (o *PreviewOutput) SetFailure(step FailedStep, err error) {
	o.FailedStep, o.Error = step, err.Error()
}

// Decide sets the decision and the improvement flag from the reported warnings, so it runs after reconciliation.
func (o *PreviewOutput) Decide() {
	reported := o.Warnings.GetWarnings()
	o.Decision = warning.Decide(reported, warning.RunOutcome{
		StepFailed:      o.FailedStep != "" && o.FailedStep != StepMigration,
		MigrationFailed: o.FailedStep == StepMigration,
		ProductionRead:  o.Production.StatsRead,
	})
	o.ImprovementAvailable = warning.ImprovementAvailable(reported)
}

// FailedStep is the step that stopped a failed run.
type FailedStep string

const (
	StepPreviewBranch  FailedStep = "preview_branch"
	StepMigrationSetup FailedStep = "migration_setup"
	// Production statistics included
	StepMetricsSetup   FailedStep = "metrics_setup"
	StepMetricsCapture FailedStep = "metrics_capture"
	StepMigration      FailedStep = "migration"
	StepSeedingSetup   FailedStep = "seeding_setup"
	StepStateSave      FailedStep = "state_save"
)

// OutputProduction is what the run read from production.
type OutputProduction struct {
	// False when production statistics could not be read, or the run stopped before reading them
	StatsRead bool `yaml:"stats_read" json:"stats_read"`
	// Production's server_version, such as 16.4
	ServerVersion string `yaml:"server_version,omitempty" json:"server_version,omitempty"`
}

type OutputDatabaseMigration struct {
	Logs     *string                `yaml:"logs,omitempty" json:"logs,omitempty"`
	Count    int                    `yaml:"count" json:"count"`
	Duration string                 `yaml:"duration" json:"duration"`
	Metrics  *OutputDatabaseMetrics `yaml:"metrics" json:"metrics"`
	// Temporary storage of the pg proxy logs, not produce in any output objects
	PgProxyLogs string `json:"-" yaml:"-"`
}

func NewMigrationOutput() *OutputDatabaseMigration {
	return &OutputDatabaseMigration{
		Logs:     nil,
		Count:    0,
		Duration: "",
	}
}

type OutputDatabaseMetrics struct {
	Prod           metricshelper.DatabaseMetrics           `yaml:"prod" json:"prod"`
	SchemaDiff     map[string]*metricshelper.SchemaDiff    `yaml:"schema_diff,omitempty" json:"schema_diff,omitempty"`
	RewrittenTable []helper.FullRelationName               `yaml:"rewritten_table,omitempty" json:"rewritten_table,omitempty"`
	Explains       map[string][]OutputDatabaseExplainQuery `yaml:"explains,omitempty" json:"explains,omitempty"`
	Storage        OutputDatabaseStorageMetrics            `yaml:"storage" json:"storage"`
	Analysis       *pgcontract.MigrationAnalysis           `yaml:"analysis,omitempty" json:"analysis,omitempty"`
	// Grading is the thresholds the analysis was graded on, nil for the defaults
	Grading *grade.Thresholds `yaml:"-" json:"-"`
}

func NewOutputDatabaseMetrics() *OutputDatabaseMetrics {
	return &OutputDatabaseMetrics{
		SchemaDiff:     make(map[string]*metricshelper.SchemaDiff),
		RewrittenTable: make([]helper.FullRelationName, 0),
		Explains:       make(map[string][]OutputDatabaseExplainQuery),
	}
}

type OutputDatabaseStorageMetrics struct {
	InitialSize int64 `yaml:"initial_size" json:"initial_size"`
	FinalSize   int64 `yaml:"final_size" json:"final_size"`
	WALDelta    int64 `yaml:"wal_delta" json:"wal_delta"`
	// Production estimates: the preview deltas scaled by production/preview size, absent without one
	EstimatedProdSizeDelta *int64 `yaml:"estimated_prod_size_delta,omitempty" json:"estimated_prod_size_delta,omitempty"`
	EstimatedProdWALDelta  *int64 `yaml:"estimated_prod_wal_delta,omitempty" json:"estimated_prod_wal_delta,omitempty"`
}

type OutputDatabaseExplainQuery struct {
	Query            string                                  `yaml:"query" json:"query"`
	PreMigrationRun  *OutputDatabaseMigrationExplainQueryRun `yaml:"pre_migration_run,omitempty" json:"pre_migration_run,omitempty"`
	PostMigrationRun *OutputDatabaseMigrationExplainQueryRun `yaml:"post_migration_run,omitempty" json:"post_migration_run,omitempty"`
	// Absent when the post-migration EXPLAIN didn't run
	Change     ExplainChange `yaml:"change,omitempty" json:"change,omitempty"`
	Regression bool          `yaml:"regression" json:"regression"`
}

// ExplainChange is how the migration changed an explained query.
type ExplainChange string

const (
	ExplainChangeImprovement ExplainChange = "improvement"
	ExplainChangeSame        ExplainChange = "same"
	ExplainChangeRegression  ExplainChange = "regression"
	// Pre-migration EXPLAIN succeeds, post-migration fails
	ExplainChangeBricked ExplainChange = "bricked"
	// Pre-migration EXPLAIN fails, post-migration succeeds
	ExplainChangeNew ExplainChange = "new"
	// Both EXPLAINs fail
	ExplainChangeError ExplainChange = "error"
)

type OutputDatabaseMigrationExplainQueryRun struct {
	ExplainedQuery *metricshelper.ExplainResult `yaml:"explained_query,omitempty" json:"explained_query,omitempty"`
	Error          string                       `yaml:"error,omitempty" json:"error,omitempty"`
}

type OutputDatabaseSeeding struct {
	Logs         *string `yaml:"logs,omitempty" json:"logs,omitempty"`
	SuccessCount int     `yaml:"success_count" json:"success_count"`
	FailedCount  int     `yaml:"failed_count" json:"failed_count"`
	Duration     string  `yaml:"duration" json:"duration"`
}

func NewSeedingOutput() *OutputDatabaseSeeding {
	return &OutputDatabaseSeeding{
		Logs:         nil,
		SuccessCount: 0,
		FailedCount:  0,
		Duration:     "",
	}
}

type OutputDatabaseAnonymization struct {
	Logs     *string `yaml:"logs,omitempty" json:"logs,omitempty"`
	Duration string  `yaml:"duration" json:"duration"`
}

func NewAnonymizationOutput() *OutputDatabaseAnonymization {
	return &OutputDatabaseAnonymization{
		Logs:     nil,
		Duration: "",
	}
}

var templateFuncs = template.FuncMap{
	"deref": func(s *string) string {
		if s == nil {
			return ""
		}
		return *s
	},
	"get_decision_badge": func(decision warning.Decision) string {
		switch decision {
		case warning.DecisionSafe:
			return "safe_to_merge-green?style=for-the-badge"
		case warning.DecisionReview:
			return "review_recommended-orange?style=for-the-badge"
		case warning.DecisionUnsafe:
			return "do_not_merge-red?style=for-the-badge"
		case warning.DecisionFailed:
			return "failed-lightgrey?style=for-the-badge"
		}
		return ""
	},
	"get_migration_summary": func(migration OutputDatabaseMigration, warnings *warning.WarningStore) string {
		var s string
		if warnings != nil && len(warnings.GetWarnings()) > 0 {
			s = fmt.Sprintf("%d warning(s) generated", len(warnings.GetWarnings()))
			if migration.Count != 0 {
				s += fmt.Sprintf(" across %d migration(s)", migration.Count)
			}
		} else if migration.Count != 0 {
			s = fmt.Sprintf("%d migration(s) applied", migration.Count)
		}
		return s
	},
	"has_warnings": func(warnings *warning.WarningStore) bool {
		if warnings == nil {
			return false
		}
		return len(warnings.GetWarnings()) > 0
	},
	"get_warnings": func(warnings *warning.WarningStore) []warning.Warning {
		if warnings == nil {
			return nil
		}
		return warnings.GetWarnings()
	},
	"get_warnings_per_query": func(warnings *warning.WarningStore) []warning.WarningPerQuery {
		if warnings == nil {
			return nil
		}
		return warnings.GetWarningsPerQuery()
	},
	"get_prod_table_row_count": func(table helper.FullRelationName, prodMetrics metricshelper.DatabaseMetrics) string {
		m, ok := prodMetrics.TablesMetrics[table]
		if !ok {
			return "N/A"
		}
		return strconv.Itoa(int(m.RowCount))
	},
	"get_prod_table_size": func(table helper.FullRelationName, prodMetrics metricshelper.DatabaseMetrics) string {
		m, ok := prodMetrics.TablesMetrics[table]
		if !ok {
			return "N/A"
		}
		return formathelper.BytesSizePretty(m.TableSize)
	},
	"get_warning_severity": func(w warning.Warning) string {
		switch w.GetLevel() {
		case warning.WarningLevelLow:
			return "🔵 Low"
		case warning.WarningLevelMedium:
			return "🟠 Medium"
		case warning.WarningLevelHigh:
			return "🔴 High"
		}
		return ""
	},
	"get_warning_code": func(w warning.Warning) string {
		return string(w.GetCode())
	},
	"get_warning_full_code": func(w warning.Warning) string {
		return w.GetFullCode()
	},
	"get_warning_description": func(w warning.Warning) string {
		return w.GetText()
	},
	"size_pretty": func(i int64) string {
		return formathelper.BytesSizePretty(i)
	},
	"sub": func(a, b int64) int64 {
		return a - b
	},
	"usize_pretty": func(i uint64) string {
		return formathelper.UBytesSizePretty(i)
	},
	"get_schema_diff_resume": func(diff map[string]*metricshelper.SchemaDiff) string {
		var created, deleted, updated int
		for _, i := range diff {
			if i == nil {
				continue
			}
			created += len(i.CreatedTables)
			deleted += len(i.DeletedTables)
			updated += len(i.UpdatedTables)
		}
		var s []string
		if created != 0 {
			s = append(s, fmt.Sprintf("%d created", created))
		}
		if deleted != 0 {
			s = append(s, fmt.Sprintf("%d deleted", deleted))
		}
		if updated != 0 {
			s = append(s, fmt.Sprintf("%d updated", updated))
		}
		return strings.Join(s, ", ")
	},
	"print_schema_diff": func(schemasDiff map[string]*metricshelper.SchemaDiff) string {
		text := metricshelper.GetSchemasDiffText(schemasDiff)
		if text == nil {
			return ""
		}
		return *text
	},
	"get_explain_resume": func(e map[string][]OutputDatabaseExplainQuery) string {
		var regression int
		for _, i := range e {
			for _, j := range i {
				if j.Regression {
					regression++
				}
			}
		}

		return fmt.Sprintf("%d total - %d regression", len(e), regression)
	},
	"explain_count_regression": func(e []OutputDatabaseExplainQuery) int {
		var regression int
		for _, i := range e {
			if i.Regression {
				regression++
			}
		}
		return regression
	},
	"analysis_errors":   analysisErrors,
	"analysis_notes":    analysisNotes,
	"analysis_locks":    analysisLocks,
	"analysis_versions": analysisVersions,
	"get_seeding_resume": func(s OutputDatabaseSeeding) string {
		return fmt.Sprintf("%d succeeded - %d failed", s.SuccessCount, s.FailedCount)
	},
}

var markdownTmpl = template.Must(template.New("markdown").Funcs(templateFuncs).Parse(
	`## Apercu migration report ![status](https://img.shields.io/badge/{{get_decision_badge $.Decision}})

{{- if $.Migration }}
> **Migration took {{$.Migration.Duration}}**
>
{{- if get_migration_summary $.Migration $.Warnings}}
> **{{get_migration_summary $.Migration $.Warnings}}**
>
{{- end }}
{{- if $.Migration.Metrics }}
> **{{size_pretty $.Migration.Metrics.Storage.WALDelta}} WAL generated**
>
> **{{size_pretty (sub $.Migration.Metrics.Storage.FinalSize $.Migration.Metrics.Storage.InitialSize)}} database size increase**
{{- with analysis_versions $.Migration.Metrics.Analysis }}
>
> **Runs on {{.}}**
{{- end }}
{{- end }}
{{- end }}
{{- if and $.Migration $.Migration.Metrics }}
{{- with analysis_errors $.Migration.Metrics.Analysis }}

**❌ Statement errors**

|Code|Description|Statement|
|---|---|---|
{{- range .}}
|{{.Code}}|{{.Message}}|` + "`{{.SQL}}`" + `|
{{- end}}
{{- end}}
{{- end}}
{{- if has_warnings .Warnings}}

|Severity|Code|Description|
|---|---|---|
{{- range $i, $warning := get_warnings $.Warnings}}
|{{get_warning_severity $warning}}|{{get_warning_code $warning}}|{{get_warning_description $warning}}|
{{- end}}

<details>
<summary><b>⚠ Warning details</b></summary>
{{range $i, $warning := get_warnings_per_query $.Warnings}}
` + "```sql" + `
{{$warning.Query}}
` + "```" + `
{{- if and $.Migration $.Migration.Metrics }}

|Affected tables|Row count|Size|
|---|--:|--:|
{{- range $i, $table := $warning.AffectedTables}}
|{{$table}}|{{get_prod_table_row_count $table $.Migration.Metrics.Prod}}|{{get_prod_table_size $table $.Migration.Metrics.Prod}}|
{{- end}}
{{- end}}

{{range $i, $w := $warning.Warnings}}

{{get_warning_severity $w}} - {{get_warning_full_code $w}} - {{get_warning_description $w}}
{{end}}

---

{{- end}}

</details>
{{- end}}
{{- if and $.Migration $.Migration.Metrics }}
{{- with analysis_notes $.Migration.Metrics.Analysis }}

<details>
<summary><b>ℹ️ Notes</b><sub>{{len .}} finding(s) not graded as warnings</sub></summary>

|Code|Description|Relations|
|---|---|---|
{{- range .}}
|{{.Code}}|{{.Message}}|{{.Targets}}|
{{- end}}

</details>
{{- end}}
{{- with analysis_locks $.Migration.Metrics.Analysis }}

<details>
<summary><b>🔒 Locks</b><sub>{{len .}} lock(s) taken</sub></summary>

|#|Command|Relation|Lock|Held for|
|--:|---|---|---|---|
{{- range .}}
|{{.Statement}}|{{.Command}}|{{.Relation}}|{{.Lock}}|{{.HeldFor}}|
{{- end}}

</details>
{{- end}}
{{- if gt (len $.Migration.Metrics.SchemaDiff) 0}}

<details>
<summary><b>🗄️ Schema diff</b><sub>{{get_schema_diff_resume $.Migration.Metrics.SchemaDiff}}</sub></summary>

` + "```diff" + `
{{- print_schema_diff $.Migration.Metrics.SchemaDiff}}
` + "```" + `

</details>
{{- end}}
{{- if gt (len $.Migration.Metrics.Explains) 0}}

<details>
<summary><b>🔎 Explained Queries</b><sub>{{get_explain_resume $.Migration.Metrics.Explains}}</sub></summary>

{{- range $source, $explains := $.Migration.Metrics.Explains}}

<details>
{{- if gt (explain_count_regression $explains) 0 }}
<summary><span style="color:orange"><b>{{$source}}</b><sub>{{explain_count_regression $explains}}</sub></span></summary>
{{- else}}
<summary><b>{{$source}}</b></summary>
{{- end }}

{{- range $i, $explain := $explains}}

` + "```sql" + `
{{$explain.Query}}
` + "```" + `

{{- if $explain.PreMigrationRun.ExplainedQuery}}

**Pre migration:**
` + "```" + `
{{$explain.PreMigrationRun.ExplainedQuery}}
` + "```" + `
{{- end}}
{{- if $explain.PostMigrationRun.ExplainedQuery}}

**Post migration:**
` + "```" + `
{{$explain.PostMigrationRun.ExplainedQuery}}
` + "```" + `
{{- end }}

---

{{- end}}
</details>
{{- end}}
</details>
{{- end}}
{{- end }}

{{- if and $.Migration $.Migration.Logs}}

<details>
<summary><b>🗃️ Migration logs</b></summary>

` + "```" + `
{{$.Migration.Logs}}
` + "```" + `

</details>
{{- end}}
{{- if and $.Seeding $.Seeding.Logs}}

<details>
<summary><b>🌱 Seeding logs</b><sub>{{get_seeding_resume $.Seeding}}</sub></summary>

` + "```" + `
{{$.Seeding.Logs}}
` + "```" + `

</details>
{{- end}}
`))

func (o *PreviewOutput) RenderMarkdown() (string, error) {
	var buf bytes.Buffer
	if err := markdownTmpl.Execute(&buf, o); err != nil {
		return "", fmt.Errorf("failed to render markdown: %w", err)
	}
	return buf.String(), nil
}

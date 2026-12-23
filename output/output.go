package output

import (
	metricshelper "apercu-cli/helper/metrics"
	"apercu-cli/helper/warning"
	"apercu-cli/internal/pgclassify/grade"
	"apercu-cli/internal/pgcontract"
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
	// buckets and rule are what reconciliation and the decision found, kept whole for the report
	buckets warning.Buckets
	rule    warning.Rule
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
	o.buckets = b
}

// SetFailure records the step that stopped the run and its error.
func (o *PreviewOutput) SetFailure(step FailedStep, err error) {
	o.FailedStep, o.Error = step, err.Error()
}

// Decide sets the decision and the improvement flag from the reported warnings, so it runs after reconciliation.
func (o *PreviewOutput) Decide() {
	reported := o.Warnings.GetWarnings()
	o.Decision, o.rule = warning.Decide(reported, warning.RunOutcome{
		StepFailed:      o.FailedStep != "" && o.FailedStep != StepMigration,
		MigrationFailed: o.FailedStep == StepMigration,
		ProductionRead:  o.Production.StatsRead,
	})
	o.ImprovementAvailable = warning.ImprovementAvailable(reported)
}

// metrics is the migration's metrics, nil before the post-migration capture.
func (o *PreviewOutput) metrics() *OutputDatabaseMetrics {
	if o.Migration == nil {
		return nil
	}
	return o.Migration.Metrics
}

// analysis is the classifier's analysis of the migration, nil without one.
func (o *PreviewOutput) analysis() *pgcontract.MigrationAnalysis {
	if m := o.metrics(); m != nil {
		return m.Analysis
	}
	return nil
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
	// Error is why production statistics could not be read
	Error string `yaml:"error,omitempty" json:"error,omitempty"`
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
	Prod       metricshelper.DatabaseMetrics           `yaml:"prod" json:"prod"`
	SchemaDiff map[string]*metricshelper.SchemaDiff    `yaml:"schema_diff,omitempty" json:"schema_diff,omitempty"`
	Explains   map[string][]OutputDatabaseExplainQuery `yaml:"explains,omitempty" json:"explains,omitempty"`
	Storage    OutputDatabaseStorageMetrics            `yaml:"storage" json:"storage"`
	Analysis   *pgcontract.MigrationAnalysis           `yaml:"analysis,omitempty" json:"analysis,omitempty"`
	// Grading is the thresholds the analysis was graded on, nil for the defaults
	Grading *grade.Thresholds `yaml:"-" json:"-"`
}

// thresholds is the thresholds the analysis was graded on.
func (m *OutputDatabaseMetrics) thresholds() grade.Thresholds {
	if m.Grading != nil {
		return *m.Grading
	}
	return grade.Default()
}

func NewOutputDatabaseMetrics() *OutputDatabaseMetrics {
	return &OutputDatabaseMetrics{
		SchemaDiff: make(map[string]*metricshelper.SchemaDiff),
		Explains:   make(map[string][]OutputDatabaseExplainQuery),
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

// ExplainSourcePgStatStatements is the Explains key of the queries fetched from production; the others are file paths.
const ExplainSourcePgStatStatements = "pg_stat_statements"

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

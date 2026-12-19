package engines

import (
	"apercu-cli/config"
	"apercu-cli/helper/warning"
	"apercu-cli/internal/pgcatalog"
	"apercu-cli/internal/pgcatalog/snapshot"
	"apercu-cli/internal/pgclassify"
	"apercu-cli/internal/pgclassify/grade"
	"apercu-cli/internal/pgcontract"
	"apercu-cli/output"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
)

// ClassifierEngine runs the statement classifier over the migration the proxy recorded.
type ClassifierEngine struct {
	prodDb       *sql.DB
	previewDb    *sql.DB
	thresholds   grade.Thresholds
	WarningStore *warning.WarningStore

	pre      *snapshot.Snapshot
	prod     *snapshot.Snapshot
	events   []pgcontract.QueryEvent
	Analysis pgcontract.MigrationAnalysis
}

func NewClassifierEngine(prodDb, previewDb *sql.DB, dbConfig *config.Database, warningStore *warning.WarningStore) (*ClassifierEngine, error) {
	var grading *config.DatabaseGrading
	if dbConfig != nil {
		grading = dbConfig.Grading
	}
	thresholds, err := grading.Thresholds()
	if err != nil {
		return nil, err
	}

	return &ClassifierEngine{
		prodDb:       prodDb,
		previewDb:    previewDb,
		thresholds:   thresholds,
		WarningStore: warningStore,
		events:       make([]pgcontract.QueryEvent, 0),
	}, nil
}

func (e *ClassifierEngine) CollectPreMigrationMetrics() error {
	ctx := context.Background()

	pre, err := snapshot.Collect(ctx, e.previewDb, snapshot.CollectOptions{Source: snapshot.SourcePreview, PIT: snapshot.PITPre})
	if err != nil {
		return fmt.Errorf("Failed to capture the preview database before the migration: %w", err)
	}
	e.pre = pre

	// Without production the classifier still runs, grading sizes and activity on the pins and defaults
	prod, err := snapshot.Collect(ctx, e.prodDb, snapshot.CollectOptions{Source: snapshot.SourceProd, PIT: snapshot.PITPre, ProdAvailable: true})
	if err != nil {
		slog.Warn("Failed to capture the production database, findings will be graded on the default values", "error", err)
		return nil
	}
	e.prod = prod
	return nil
}

func (e *ClassifierEngine) SendPgProxyLogs(logs string) {
	e.events = make([]pgcontract.QueryEvent, 0)
	for line := range strings.Lines(logs) {
		query := pgcontract.QueryEvent{}
		err := json.Unmarshal([]byte(line), &query)
		if err != nil {
			slog.Debug("Error parsing query line", "line", line, "error", err)
			continue
		}
		e.events = append(e.events, query)
	}
}

func (e *ClassifierEngine) CollectPostMigrationMetrics() error {
	if e.pre == nil {
		return fmt.Errorf("Failed to classify the migration: the preview database wasn't captured before the migration")
	}

	catalog, err := pgcatalog.NewCatalog(pgcatalog.CatalogOptions{Pre: e.pre, Prod: e.prod})
	if err != nil {
		return err
	}

	e.Analysis = pgclassify.AnalyzeWith(catalog, e.thresholds, e.events)
	for i := range e.Analysis.Statements {
		statement := &e.Analysis.Statements[i]
		for _, finding := range statement.Findings {
			for _, w := range warning.NewFindingWarnings(finding, statement.RawSQL) {
				e.WarningStore.AddWarning(w)
				statement.Warnings = append(statement.Warnings, w)
			}
		}
	}
	slog.Debug("Migration classification complete", "statements", len(e.Analysis.Statements))
	return nil
}

func (e *ClassifierEngine) StoreMetricsToOutput(metrics *output.OutputDatabaseMetrics) error {
	metrics.Analysis = &e.Analysis
	return nil
}

package metrics

import (
	"apercu-cli/config"
	metricshelper "apercu-cli/helper/metrics"
	"apercu-cli/helper/warning"
	"apercu-cli/internal/metrics/engines"
	"apercu-cli/output"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"

	_ "github.com/lib/pq"
)

type MetricsHandler struct {
	engines    []engines.MetricEngine
	output     *output.OutputDatabaseMetrics
	production output.OutputProduction
	// prodDb is nil when production statistics could not be read
	prodDb    *sql.DB
	previewDb *sql.DB
}

func NewMetricsHandler(prodDbUrl, previewDbUrl string, dbConfig *config.Database, store *warning.WarningStore) (*MetricsHandler, error) {
	prodDb, err := sql.Open("postgres", prodDbUrl)
	if err != nil {
		return nil, errors.New(fmt.Sprintf("Failed to connect to prod database: %v", err))
	}

	// Without production statistics the run goes on without production: the engines fall back on pins and defaults,
	// and the report says production was unreachable
	prodMetrics, err := GetDatabaseStats(prodDb)
	production := output.OutputProduction{StatsRead: err == nil, ServerVersion: prodMetrics.ServerVersionText}
	if err != nil {
		slog.Warn("Failed to read the production statistics, the preview goes on without production", "error", err)
		_ = prodDb.Close()
		prodDb, production.Error = nil, err.Error()
	}
	metricsOutput := output.NewOutputDatabaseMetrics()
	metricsOutput.Prod = prodMetrics

	h := &MetricsHandler{output: metricsOutput, production: production, prodDb: prodDb}
	h.previewDb, err = sql.Open("postgres", previewDbUrl)
	if err != nil {
		h.Close()
		return nil, errors.New(fmt.Sprintf("Failed to connect to preview database: %v", err))
	}
	h.engines, err = initializeEngines(prodDb, h.previewDb, prodMetrics, dbConfig, store)
	if err != nil {
		h.Close()
		return nil, err
	}
	return h, nil
}

func (h *MetricsHandler) Close() {
	if h.prodDb != nil {
		_ = h.prodDb.Close()
	}
	if h.previewDb != nil {
		_ = h.previewDb.Close()
	}
}

// initializeEngines is used to call all constructor for every metrics engines
// any new metrics engines should be added to this function
func initializeEngines(prodDb, previewDb *sql.DB, prodStats metricshelper.DatabaseMetrics, dbConfig *config.Database, warningStore *warning.WarningStore) ([]engines.MetricEngine, error) {
	enginesList := make([]engines.MetricEngine, 0)

	classifierEngine, err := engines.NewClassifierEngine(prodDb, previewDb, dbConfig, warningStore)
	if err != nil {
		return nil, err
	}
	enginesList = append(enginesList, classifierEngine)

	queryEngine, err := engines.NewExplainQueryEngine(previewDb, dbConfig, prodDb, prodStats, warningStore)
	if err != nil {
		return nil, err
	}
	enginesList = append(enginesList, queryEngine)

	enginesList = append(enginesList, engines.NewSchemaDiffEngine(previewDb))

	enginesList = append(enginesList, engines.NewSizeEngine(previewDb, prodStats, warningStore))

	return enginesList, nil
}

func (h *MetricsHandler) CollectPreMigrationMetrics() error {
	for _, engine := range h.engines {
		err := engine.CollectPreMigrationMetrics()
		if err != nil {
			return err
		}
	}
	return nil
}

func (h *MetricsHandler) CollectPostMigrationMetrics(pgProxyLogs string) error {
	for _, engine := range h.engines {
		engine.SendPgProxyLogs(pgProxyLogs)
		err := engine.CollectPostMigrationMetrics()
		if err != nil {
			return err
		}
	}
	return nil
}

// GetProduction reports what was read from production: its statistics, read when the handler was created, and version.
func (h *MetricsHandler) GetProduction() output.OutputProduction {
	return h.production
}

func (h *MetricsHandler) GetOutput() (*output.OutputDatabaseMetrics, error) {
	for _, engine := range h.engines {
		err := engine.StoreMetricsToOutput(h.output)
		if err != nil {
			return nil, err
		}
	}
	return h.output, nil
}

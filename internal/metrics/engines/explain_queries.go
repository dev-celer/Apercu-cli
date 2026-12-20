package engines

import (
	"apercu-cli/config"
	metricshelper "apercu-cli/helper/metrics"
	"apercu-cli/helper/warning"
	"apercu-cli/output"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/lib/pq"
)

const (
	prodFetchMinCalls = 10
	prodFetchLimit    = 50
	// Source of the queries fetched from production
	pgStatStatementsSource = "pg_stat_statements"
)

// fetchProdQueriesSQL pulls top-N most expensive normalized queries from
// pg_stat_statements on the prod database. The /* apercu */ marker lets the
// regex filter exclude our own probe queries from subsequent runs.
const fetchProdQueriesSQL = `/* apercu */
SELECT s.query
FROM pg_stat_statements s
JOIN pg_database d ON d.oid = s.dbid
WHERE d.datname = current_database()
  AND s.toplevel = true
  AND s.calls >= $1
  AND s.query ~* '^\s*(SELECT|WITH|UPDATE|DELETE|MERGE|INSERT)\M'
  AND s.query !~* '\m(pg_catalog\.|information_schema\.|pg_stat_statements|pg_stat_activity|pg_locks)\M'
  AND s.query !~* '/\*\s*apercu\s*\*/'
GROUP BY s.query
ORDER BY SUM(s.total_exec_time) DESC
LIMIT $2`

type ExplainQueryEngine struct {
	db             *sql.DB
	queries        map[string][]string
	fetchedQueries []string
	prodStats      metricshelper.DatabaseMetrics
	output         map[string][]output.OutputDatabaseExplainQuery
	warningStore   *warning.WarningStore
}

func extractQueriesFromFile(path string) ([]string, error) {
	slog.Debug("Extracting queries from file", "file_path", path)

	content, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read file %s: %w", path, err)
	}

	queries := strings.Split(string(content), ";")

	result := make([]string, 0)
	for _, query := range queries {
		if strings.TrimSpace(query) == "" {
			continue
		}
		result = append(result, strings.TrimSpace(query))
	}

	slog.Debug("Extracted queries from file", "file_path", path, "queries_found", len(result))
	return result, nil
}

func extractAllQueriesToExplain(paths []string, store *warning.WarningStore) (map[string][]string, error) {
	outputData := make(map[string][]string)

	for _, path := range paths {
		info, err := os.Stat(path)
		if err != nil {
			var code warning.Code
			if os.IsNotExist(err) {
				code = warning.CodeExplainQueryPathNotFound
			} else {
				code = warning.CodeExplainQueryFailedToReadFile
			}
			w := warning.NewExplainQueryFileWarning(code, path)
			store.AddWarningAndPrint(w)
			continue
		}

		if info.IsDir() {
			slog.Debug("Explain query path is a directory, finding all .sql files", "path", path)
			if err := filepath.WalkDir(path, func(p string, d os.DirEntry, err error) error {
				if err != nil {
					return err
				}

				if !d.IsDir() && filepath.Ext(p) == ".sql" {
					slog.Debug("Found explain query file", "file_path", p)
					queries, err := extractQueriesFromFile(p)
					if err != nil {
						w := warning.NewExplainQueryFileWarning(warning.CodeExplainQueryFailedToReadFile, p)
						store.AddWarningAndPrint(w)
						return nil
					}
					if len(queries) == 0 {
						w := warning.NewExplainQueryFileWarning(warning.CodeExplainQueryNoQueries, p)
						store.AddWarningAndPrint(w)
						return nil
					}

					outputData[p] = queries
				}

				return nil
			}); err != nil {
				w := warning.NewExplainQueryFileWarning(warning.CodeExplainQueryFailedToReadFile, path)
				store.AddWarningAndPrint(w)
				continue
			}
		} else {
			slog.Debug("Explain query file found", "file", path)
			queries, err := extractQueriesFromFile(path)
			if err != nil {
				w := warning.NewExplainQueryFileWarning(warning.CodeExplainQueryFailedToReadFile, path)
				store.AddWarningAndPrint(w)
				continue
			}
			if len(queries) == 0 {
				w := warning.NewExplainQueryFileWarning(warning.CodeExplainQueryNoQueries, path)
				store.AddWarningAndPrint(w)
				continue
			}

			outputData[path] = queries
		}
	}

	return outputData, nil
}

func fetchQueriesFromProdDb(db *sql.DB, store *warning.WarningStore) ([]string, error) {
	if db == nil {
		return nil, nil
	}

	var installed bool
	err := db.QueryRow("/* apercu */ SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_stat_statements')").Scan(&installed)
	if err != nil {
		w := warning.NewExplainQueryProdFetchWarning(warning.CodeExplainQueryProdFetchFailed, err.Error())
		store.AddWarningAndPrint(w)
		return nil, nil
	}
	if !installed {
		w := warning.NewExplainQueryProdFetchWarning(warning.CodeExplainQueryStatStatementsMissing, "")
		store.AddWarningAndPrint(w)
		return nil, nil
	}

	slog.Debug("Fetching queries from prod pg_stat_statements", "min_calls", prodFetchMinCalls, "limit", prodFetchLimit)

	rows, err := db.Query(fetchProdQueriesSQL, prodFetchMinCalls, prodFetchLimit)
	if err != nil {
		w := warning.NewExplainQueryProdFetchWarning(warning.CodeExplainQueryProdFetchFailed, err.Error())
		store.AddWarningAndPrint(w)
		return nil, nil
	}
	defer func() { _ = rows.Close() }()

	queries := make([]string, 0)
	for rows.Next() {
		var q string
		if err := rows.Scan(&q); err != nil {
			w := warning.NewExplainQueryProdFetchWarning(warning.CodeExplainQueryProdFetchFailed, err.Error())
			store.AddWarningAndPrint(w)
			return nil, nil
		}
		queries = append(queries, q)
	}
	if err := rows.Err(); err != nil {
		w := warning.NewExplainQueryProdFetchWarning(warning.CodeExplainQueryProdFetchFailed, err.Error())
		store.AddWarningAndPrint(w)
		return nil, nil
	}

	slog.Debug("Fetched queries from prod pg_stat_statements", "count", len(queries))

	return queries, nil
}

func NewExplainQueryEngine(previewDb *sql.DB, dbConfig *config.Database, prodDb *sql.DB, prodStats metricshelper.DatabaseMetrics, store *warning.WarningStore) (*ExplainQueryEngine, error) {
	queries, err := extractAllQueriesToExplain(dbConfig.ExplainQuery.Queries, store)
	if err != nil {
		return nil, err
	}

	var fetchedQueries []string
	if !dbConfig.ExplainQuery.DisableAutoQueriesFetch {
		fetchedQueries, err = fetchQueriesFromProdDb(prodDb, store)
		if err != nil {
			return nil, err
		}
	}

	return &ExplainQueryEngine{
		db:             previewDb,
		queries:        queries,
		fetchedQueries: fetchedQueries,
		prodStats:      prodStats,
		output:         make(map[string][]output.OutputDatabaseExplainQuery),
		warningStore:   store,
	}, nil
}

func (e *ExplainQueryEngine) CollectPreMigrationMetrics() error {
	c := 0
	for _, query := range e.queries {
		c += len(query)
	}
	slog.Debug("Collecting pre-migration explain queries results", "queries", c, "files", len(e.queries))

	// Collect metrics for user provided queries
	for file, queries := range e.queries {
		o := make([]output.OutputDatabaseExplainQuery, 0)
		for _, query := range queries {
			o = append(o, output.OutputDatabaseExplainQuery{
				Query:           query,
				PreMigrationRun: e.explainRun(query),
			})
		}
		e.output[file] = o
	}

	// Collect metrics for fetched queries
	o := make([]output.OutputDatabaseExplainQuery, 0)
	for _, query := range e.fetchedQueries {
		o = append(o, output.OutputDatabaseExplainQuery{
			Query:           query,
			PreMigrationRun: e.explainRun(query),
		})
	}
	if len(o) > 0 {
		e.output[pgStatStatementsSource] = o
	}
	return nil
}

func (e *ExplainQueryEngine) SendPgProxyLogs(s string) {}

func (e *ExplainQueryEngine) CollectPostMigrationMetrics() error {
	c := 0
	for _, query := range e.queries {
		c += len(query)
	}
	slog.Debug("Collecting post-migration explain queries results", "queries", c, "files", len(e.queries))

	// Collect metrics for user provided queries, files in path order so a warning raised by several queries keeps the
	// same one from run to run
	for _, file := range slices.Sorted(maps.Keys(e.queries)) {
		x, ok := e.output[file]
		if !ok {
			continue
		}
		for _, query := range e.queries[file] {
			idx := slices.IndexFunc(x, func(s output.OutputDatabaseExplainQuery) bool {
				return s.Query == query
			})
			if idx == -1 {
				continue
			}

			x[idx].PostMigrationRun = e.explainRun(query)
			e.analyzeAndAttach(file, &x[idx])
		}
	}

	// Collect metrics for fetched queries
	pgStats, ok := e.output[pgStatStatementsSource]
	if !ok {
		return nil
	}
	for _, query := range e.fetchedQueries {
		idx := slices.IndexFunc(pgStats, func(s output.OutputDatabaseExplainQuery) bool {
			return s.Query == query
		})
		if idx == -1 {
			continue
		}

		pgStats[idx].PostMigrationRun = e.explainRun(query)
		e.analyzeAndAttach(pgStatStatementsSource, &pgStats[idx])
	}
	return nil
}

// analyzeAndAttach sets how the migration changed an explained query from source, and adds the warnings of a regression
// or a bricked query, linked to that query.
func (e *ExplainQueryEngine) analyzeAndAttach(source string, out *output.OutputDatabaseExplainQuery) {
	change, regressions := planChange(out.PreMigrationRun, out.PostMigrationRun, e.prodStats)
	out.Change = change
	out.Regression = change == output.ExplainChangeRegression || change == output.ExplainChangeBricked

	for _, r := range regressions {
		e.warningStore.AddWarning(r.toWarning(source, out.Query))
	}
	if change == output.ExplainChangeBricked {
		e.warningStore.AddWarning(warning.NewExplainQueryBrickedWarning(source, out.Query, out.PostMigrationRun.Error))
	}
}

func (e *ExplainQueryEngine) StoreMetricsToOutput(metrics *output.OutputDatabaseMetrics) error {
	if metrics.Explains != nil {
		for source, o := range e.output {
			if x, ok := metrics.Explains[source]; ok {
				metrics.Explains[source] = append(x, o...)
			} else {
				metrics.Explains[source] = o
			}
		}
	} else {
		metrics.Explains = e.output
	}

	return nil
}

type QueryRunResult struct {
	MedianFullResult *metricshelper.ExplainResult
	ExecutionTimes   []float64
}

// explainRun explains the query on the preview, keeping the plan or the failure.
func (e *ExplainQueryEngine) explainRun(query string) *output.OutputDatabaseMigrationExplainQueryRun {
	res, err := e.explainQuery(query)
	if err != nil {
		return &output.OutputDatabaseMigrationExplainQueryRun{Error: explainError(err)}
	}
	return &output.OutputDatabaseMigrationExplainQueryRun{ExplainedQuery: res}
}

// explainError is the server's message for an EXPLAIN the server refused, the error's text otherwise.
func explainError(err error) string {
	if pqErr, ok := errors.AsType[*pq.Error](err); ok {
		return pqErr.Message
	}
	return err.Error()
}

func (e *ExplainQueryEngine) explainQuery(query string) (*metricshelper.ExplainResult, error) {
	var raw []byte
	stmt := "EXPLAIN (FORMAT JSON, GENERIC_PLAN) " + query
	if err := e.db.QueryRow(stmt).Scan(&raw); err != nil {
		return nil, fmt.Errorf("explain query failed: %w", err)
	}

	out, err := metricshelper.ParseExplainJSON(raw)
	if err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("explain returned no results")
	}

	return &out[0], nil
}

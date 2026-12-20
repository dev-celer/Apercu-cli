package warning

import (
	databasehelper "apercu-cli/helper"
	"apercu-cli/helper/metrics"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strings"
)

const (
	CodeExplainQueryPathNotFound           Code = "EXPL_QUERY_PATH_NOT_FOUND"
	CodeExplainQueryNoQueries              Code = "EXPL_QUERY_NO_QUERIES"
	CodeExplainQueryFailedToReadFile       Code = "EXPL_QUERY_ERR_READING_FILE"
	CodeExplainQueryStatStatementsMissing  Code = "EXPL_QUERY_PG_STAT_STATEMENTS_MISSING"
	CodeExplainQueryProdFetchFailed        Code = "EXPL_QUERY_PROD_FETCH_FAILED"
	CodeExplainQueryPlanScanRegression     Code = "EXPL_QUERY_PLAN_SCAN_REGR"
	CodeExplainQueryPlanOrderingRegression Code = "EXPL_QUERY_PLAN_ORDER_REGR"
	CodeExplainQueryBricked                Code = "EXPL_QUERY_BRICKED"
)

type ExplainQueryFile struct {
	path string
	code Code
}

func NewExplainQueryFileWarning(code Code, path string) *ExplainQueryFile {
	if !slices.Contains([]Code{CodeExplainQueryPathNotFound, CodeExplainQueryNoQueries, CodeExplainQueryFailedToReadFile}, code) {
		return nil
	}
	return &ExplainQueryFile{
		path: path,
		code: code,
	}
}

func (w *ExplainQueryFile) GetText() string {
	switch w.code {
	case CodeExplainQueryPathNotFound:
		return fmt.Sprintf("Explain query path not found: %s", w.path)
	case CodeExplainQueryNoQueries:
		return fmt.Sprintf("No queries to explain found in file: %s", w.path)
	case CodeExplainQueryFailedToReadFile:
		return fmt.Sprintf("Failed to read for explain queries file: %s", w.path)
	}
	return ""
}

func (w *ExplainQueryFile) GetTextLong() string {
	return w.GetText()
}

func (w *ExplainQueryFile) GetLevel() Level {
	return WarningLevelLow
}

func (w *ExplainQueryFile) GetCode() Code {
	return w.code
}

func (w *ExplainQueryFile) GetFullCode() string {
	return fmt.Sprintf("%s.%s", w.code, FormatKey(w.path))
}

func (w *ExplainQueryFile) GetIsIdempotent() bool {
	return true
}

func (w *ExplainQueryFile) GetQuery() *databasehelper.QueryWithAffectedTables {
	return nil
}

type ExplainQueryState struct {
	Path string `json:"path"`
}

func (w *ExplainQueryFile) GetStateValues() (json.RawMessage, error) {
	v := ExplainQueryState{
		Path: w.path,
	}
	return json.Marshal(v)
}

func init() {
	extractState := func(state json.RawMessage) (*ExplainQueryState, error) {
		v := ExplainQueryState{}
		err := json.Unmarshal(state, &v)
		if err != nil {
			slog.Debug("Failed to unmarshal state", "error", err)
			return nil, err
		}
		return &v, nil
	}

	warningConverter[CodeExplainQueryPathNotFound] = func(state json.RawMessage, _ *metrics.DatabaseMetrics) Warning {
		s, err := extractState(state)
		if err != nil {
			return nil
		}
		return NewExplainQueryFileWarning(CodeExplainQueryPathNotFound, s.Path)
	}
	warningConverter[CodeExplainQueryNoQueries] = func(state json.RawMessage, _ *metrics.DatabaseMetrics) Warning {
		s, err := extractState(state)
		if err != nil {
			return nil
		}
		return NewExplainQueryFileWarning(CodeExplainQueryNoQueries, s.Path)
	}
	warningConverter[CodeExplainQueryFailedToReadFile] = func(state json.RawMessage, _ *metrics.DatabaseMetrics) Warning {
		s, err := extractState(state)
		if err != nil {
			return nil
		}
		return NewExplainQueryFileWarning(CodeExplainQueryFailedToReadFile, s.Path)
	}
}

type ExplainQueryProdFetch struct {
	detail string
	code   Code
}

func NewExplainQueryProdFetchWarning(code Code, detail string) *ExplainQueryProdFetch {
	if !slices.Contains([]Code{CodeExplainQueryStatStatementsMissing, CodeExplainQueryProdFetchFailed}, code) {
		return nil
	}
	return &ExplainQueryProdFetch{
		detail: detail,
		code:   code,
	}
}

func (w *ExplainQueryProdFetch) GetText() string {
	switch w.code {
	case CodeExplainQueryStatStatementsMissing:
		return "pg_stat_statements extension is not installed on the prod database; auto-fetch skipped"
	case CodeExplainQueryProdFetchFailed:
		return "Failed to fetch queries from prod database"
	}
	return ""
}

func (w *ExplainQueryProdFetch) GetTextLong() string {
	switch w.code {
	case CodeExplainQueryProdFetchFailed:
		if len(w.detail) > 0 {
			return fmt.Sprintf("Failed to fetch queries from prod database: %s", w.detail)
		}
		return "Failed to fetch queries from prod database"
	}
	return w.GetText()
}

func (w *ExplainQueryProdFetch) GetLevel() Level {
	return WarningLevelLow
}

func (w *ExplainQueryProdFetch) GetCode() Code {
	return w.code
}

func (w *ExplainQueryProdFetch) GetFullCode() string {
	return string(w.code)
}

func (w *ExplainQueryProdFetch) GetIsIdempotent() bool {
	return true
}

func (w *ExplainQueryProdFetch) GetStateValues() (json.RawMessage, error) {
	// detail is intentionally not persisted across runs.
	return json.RawMessage("{}"), nil
}

func (w *ExplainQueryProdFetch) GetQuery() *databasehelper.QueryWithAffectedTables {
	return nil
}

func init() {
	warningConverter[CodeExplainQueryStatStatementsMissing] = func(state json.RawMessage, _ *metrics.DatabaseMetrics) Warning {
		return NewExplainQueryProdFetchWarning(CodeExplainQueryStatStatementsMissing, "")
	}
	warningConverter[CodeExplainQueryProdFetchFailed] = func(state json.RawMessage, _ *metrics.DatabaseMetrics) Warning {
		return NewExplainQueryProdFetchWarning(CodeExplainQueryProdFetchFailed, "")
	}
}

// explainQueryLink is the explained query a plan warning comes from, empty in payloads stored before the link existed.
type explainQueryLink struct {
	Source string `json:"source,omitempty"`
	Query  string `json:"query,omitempty"`
}

func (l explainQueryLink) GetExplainQuery() (source, query string) {
	return l.Source, l.Query
}

// GetQuery is nil: it is the migration statement behind a warning, and plan warnings come from explained queries.
func (l explainQueryLink) GetQuery() *databasehelper.QueryWithAffectedTables {
	return nil
}

type ExplainPlanOrderingRegression struct {
	explainQueryLink
	level Level
	key   string
}

func NewExplainPlanOrderingRegressionWarning(level Level, key, source, query string) *ExplainPlanOrderingRegression {
	return &ExplainPlanOrderingRegression{
		explainQueryLink: explainQueryLink{Source: source, Query: query},
		level:            level,
		key:              key,
	}
}

func (w *ExplainPlanOrderingRegression) GetText() string {
	return fmt.Sprintf("Plan ordering regression: new sort on %s", w.key)
}

func (w *ExplainPlanOrderingRegression) GetTextLong() string {
	return fmt.Sprintf("Query plan regression: the post-migration plan introduces a new sort on %s that was not present before, suggesting an index that previously provided ordering was dropped.", w.key)
}

func (w *ExplainPlanOrderingRegression) GetLevel() Level {
	return w.level
}

func (w *ExplainPlanOrderingRegression) GetCode() Code {
	return CodeExplainQueryPlanOrderingRegression
}

func (w *ExplainPlanOrderingRegression) GetFullCode() string {
	return fmt.Sprintf("%s.%s", w.GetCode(), FormatKey(w.key))
}

func (w *ExplainPlanOrderingRegression) GetIsIdempotent() bool {
	return true
}

type ExplainPlanOrderingRegressionState struct {
	explainQueryLink
	Level Level  `json:"level"`
	Key   string `json:"key"`
}

func (w *ExplainPlanOrderingRegression) GetStateValues() (json.RawMessage, error) {
	v := ExplainPlanOrderingRegressionState{
		explainQueryLink: w.explainQueryLink,
		Level:            w.level,
		Key:              w.key,
	}
	return json.Marshal(v)
}

func init() {
	warningConverter[CodeExplainQueryPlanOrderingRegression] = func(state json.RawMessage, _ *metrics.DatabaseMetrics) Warning {
		v := ExplainPlanOrderingRegressionState{}
		err := json.Unmarshal(state, &v)
		if err != nil {
			slog.Debug("Failed to unmarshal state", "error", err)
			return nil
		}

		return NewExplainPlanOrderingRegressionWarning(v.Level, v.Key, v.Source, v.Query)
	}
}

type ExplainPlanScanRegression struct {
	explainQueryLink
	level  Level
	key    string
	before string
	after  string
}

func NewExplainPlanScanRegressionWarning(level Level, rel, before, after, source, query string) *ExplainPlanScanRegression {
	return &ExplainPlanScanRegression{
		explainQueryLink: explainQueryLink{Source: source, Query: query},
		level:            level,
		key:              rel,
		before:           before,
		after:            after,
	}
}

func (w *ExplainPlanScanRegression) GetText() string {
	return fmt.Sprintf("Plan scan regression on %s: %s -> %s", w.key, w.before, w.after)
}

func (w *ExplainPlanScanRegression) GetTextLong() string {
	return fmt.Sprintf("Query plan regression on relation %s: access method changed from %s to %s after the migration. This usually means an index the query relied on is no longer usable.", w.key, w.before, w.after)
}

func (w *ExplainPlanScanRegression) GetLevel() Level {
	return w.level
}

func (w *ExplainPlanScanRegression) GetCode() Code {
	return CodeExplainQueryPlanScanRegression
}

func (w *ExplainPlanScanRegression) GetFullCode() string {
	return fmt.Sprintf("%s.%s", w.GetCode(), FormatKey(w.key))
}

func (w *ExplainPlanScanRegression) GetIsIdempotent() bool {
	return true
}

type ExplainPlanScanRegressionState struct {
	explainQueryLink
	Level  Level  `json:"level"`
	Key    string `json:"key"`
	Before string `json:"before"`
	After  string `json:"after"`
}

func (w *ExplainPlanScanRegression) GetStateValues() (json.RawMessage, error) {
	v := ExplainPlanScanRegressionState{
		explainQueryLink: w.explainQueryLink,
		Level:            w.level,
		Before:           w.before,
		After:            w.after,
		Key:              w.key,
	}
	return json.Marshal(v)
}

func init() {
	warningConverter[CodeExplainQueryPlanScanRegression] = func(state json.RawMessage, _ *metrics.DatabaseMetrics) Warning {
		v := ExplainPlanScanRegressionState{}
		err := json.Unmarshal(state, &v)
		if err != nil {
			slog.Debug("Failed to unmarshal state", "error", err)
			return nil
		}

		return NewExplainPlanScanRegressionWarning(v.Level, v.Key, v.Before, v.After, v.Source, v.Query)
	}
}

// ExplainQueryBricked is a query whose EXPLAIN succeeds before the migration and fails after it.
type ExplainQueryBricked struct {
	explainQueryLink
	serverError string
	queryHash   string
}

func NewExplainQueryBrickedWarning(source, query, serverError string) *ExplainQueryBricked {
	return &ExplainQueryBricked{
		explainQueryLink: explainQueryLink{Source: source, Query: query},
		serverError:      serverError,
		queryHash:        queryHash(query),
	}
}

func (w *ExplainQueryBricked) GetText() string {
	return fmt.Sprintf("Query fails after the migration: %s", w.serverError)
}

func (w *ExplainQueryBricked) GetTextLong() string {
	return fmt.Sprintf("Query from %s fails after the migration: %s", w.Source, w.serverError)
}

func (w *ExplainQueryBricked) GetLevel() Level {
	return WarningLevelMedium
}

func (w *ExplainQueryBricked) GetCode() Code {
	return CodeExplainQueryBricked
}

// GetFullCode keys the warning by source and query text, so two queries of one file get two codes and an ignore holds
// while the query is unchanged.
func (w *ExplainQueryBricked) GetFullCode() string {
	return fmt.Sprintf("%s.%s.%s", w.GetCode(), FormatKey(w.Source), w.queryHash)
}

func (w *ExplainQueryBricked) GetIsIdempotent() bool {
	return true
}

type ExplainQueryBrickedState struct {
	explainQueryLink
	Error string `json:"error"`
}

func (w *ExplainQueryBricked) GetStateValues() (json.RawMessage, error) {
	return json.Marshal(ExplainQueryBrickedState{
		explainQueryLink: w.explainQueryLink,
		Error:            w.serverError,
	})
}

func init() {
	warningConverter[CodeExplainQueryBricked] = func(state json.RawMessage, _ *metrics.DatabaseMetrics) Warning {
		v := ExplainQueryBrickedState{}
		if err := json.Unmarshal(state, &v); err != nil {
			slog.Debug("Failed to unmarshal state", "error", err)
			return nil
		}
		return NewExplainQueryBrickedWarning(v.Source, v.Query, v.Error)
	}
}

// queryHash is the first 8 hex characters of the SHA-256 of the query with its whitespace collapsed.
func queryHash(query string) string {
	sum := sha256.Sum256([]byte(strings.Join(strings.Fields(query), " ")))
	return hex.EncodeToString(sum[:4])
}

# metrics

Folder: `internal/metrics` (and `internal/metrics/engines`)

## Purpose
Measures the effect of a migration. It brackets the migration with a "before" and an "after" capture and lets independent engines turn the difference into output and warnings.

## Boundaries
- Owns the before/after timing and the production statistics (row counts, sizes, read/write rates from `pg_stat_user_tables`, averaged since the last stats reset, else server start). `GetProduction` reports whether they were read, production's version, or the error that kept them out. Failing to read them doesn't stop the run: the engines get no production connection and empty statistics, and fall back on pins, defaults and the preview.
- Doesn't analyse SQL itself. The `ClassifierEngine` is the bridge to the analysis core ([pgcatalog](pgcatalog.md) + [pgclassify](pgclassify.md)), and it turns findings into warnings.

## Key ideas
- Every engine follows the same lifecycle: `CollectPre` → (migration runs) → `SendPgProxyLogs` → `CollectPost` → `StoreMetricsToOutput`. A new engine is added in `initializeEngines`.
- Engines, each answering one question:
  - **Classifier**: which locks the statements take, and how much that matters on production. Snapshots the preview before the migration, plus production.
  - **ExplainQuery**: does the migration change the plan of important queries, or break them? Queries come from user files and the top-N of production `pg_stat_statements`. A probe marker keeps Aperçu's own queries out. Each query gets a change status: `regression`, `improvement` or `same` from the plans, and `bricked`, `new` or `error` from which EXPLAIN failed. A bricked query raises `EXPL_QUERY_BRICKED`.
  - **SchemaDiff**: the before/after schema, for the report.
  - **Size**: the database size increase and WAL generated on the preview, each with a production estimate scaled by production size over the preview's initial size (never below 1, none without both sizes). The scaled WAL grades `HIGH_WAL_VOLUME`.
- Without production, the classifier still runs and grades findings on the configured pins and defaults.

## Decisions and traps
- Engines report in different ways. Classifier, WAL and plan regressions add warnings to the shared store. Schema diff only fills the output.
- Neon drops the statistics when a compute suspends or restarts, so the rates can cover minutes. They stay in the JSON with their window, and grading and the report ignore them below `grading.traffic.min_window`.
- Only the classifier reports table rewrites, as findings graded on production. No engine compares `relfilenode` before and after the migration.
- Plan-regression severity still uses its own row-count thresholds (`plan_regression.go`). It is meant to move to the `grading` thresholds and config.
- An improvement is the regression test run with pre and post swapped, so the two are symmetric: Seq → Bitmap is `same`, since Bitmap → Seq is no regression.
- `EXPL_QUERY_BRICKED` is keyed by source and a hash of the whitespace-collapsed query, so an edit beyond whitespace gives a new code and loses its ignore.
- Plan warnings carry the query that raised them through `ExplainLinked`, not `GetQuery`, which stays the migration statement. Regression warnings are keyed by relation or sort key, so one raised by several queries keeps the first at its highest level, files in path order then `pg_stat_statements`.

## Where to start reading
- `handler.go`
- `engines/classifier.go`
- `engines/engine.go`

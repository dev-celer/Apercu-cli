# metrics

Folder: `internal/metrics` (and `internal/metrics/engines`)

## Purpose
Measures the effect of a migration. It brackets the migration with a "before" and an "after" capture and lets independent engines turn the difference into output and warnings.

## Boundaries
- Owns the before/after timing and the production statistics (row counts, sizes, read/write rates from `pg_stat_user_tables`).
- Doesn't analyse SQL itself. The `ClassifierEngine` is the bridge to the analysis core ([pgcatalog](pgcatalog.md) + [pgclassify](pgclassify.md)), and it turns findings into warnings.

## Key ideas
- Every engine follows the same lifecycle: `CollectPre` → (migration runs) → `SendPgProxyLogs` → `CollectPost` → `StoreMetricsToOutput`. A new engine is added in `initializeEngines`.
- Engines, each answering one question:
  - **Classifier**: which locks the statements take, and how much that matters on production. Snapshots the preview before the migration, plus production.
  - **ExplainQuery**: do important queries get a worse plan after the migration? Queries come from user files and the top-N of production `pg_stat_statements`. A probe marker keeps Aperçu's own queries out.
  - **SchemaDiff**: the before/after schema, for the report.
  - **Size**: the WAL generated on the preview, scaled up by the production/preview size ratio.
  - **Rewrite**: which tables got a new `relfilenode`, meaning they were physically rewritten.
- Without production, the classifier still runs and grades findings on the configured pins and defaults.

## Decisions and traps
- Engines report in different ways. Classifier, rewrite, WAL and plan regressions add warnings to the shared store. Schema diff only fills the output.
- Plan-regression severity still uses its own row-count thresholds (`plan_regression.go`). It is meant to move to the `grading` thresholds and config.

## Where to start reading
- `handler.go`
- `engines/classifier.go`
- `engines/engine.go`

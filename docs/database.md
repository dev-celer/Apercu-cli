# database

Folder: `internal/database`

## Purpose
Manages the lifecycle of preview databases: create, check existence, reset, delete, and prune the ones whose pull request is closed. It also hands out the connection to production (the "source"), which the metrics step reads from.

## Boundaries
- Only Neon branches can be previews. A `generic` source is only accepted as the production connection, and only when anonymization is set up. A generic source without anonymization is rejected: the CLI has no plain dump-to-Neon path, and Greenmask's dump → mask → restore is the only way its data reaches Neon.
- Knows nothing about migrations or content. A preview is an empty branch, a copy of the schema, or a copy of the data, depending on configuration.

## Key ideas
- Where the preview branches from:
  - with anonymization: the anonymized storage branch, always copying its data;
  - without: the production parent branch, with `branching_type` (`schema_only` or `parent_data`; an invalid value falls back to `parent_data`).
- Even when the preview comes from the anonymized copy, production remains the reference for metrics. That's why `GetPreviewDatabaseHandler` returns both.
- Prune turns the `preview_branch` pattern into a regex (`preview-${{ PR_NUMBER }}` → `^preview-.*$`) and deletes matching children of the parent branch that no open PR claims.

## Decisions and traps
- `Create` and `Reset` reset the branch role's password, so connection URLs handed out before them stop working. A leaked preview URL then only works until the next create or reset.

## Where to start reading
- `database_handler.go`
- `neon.go`

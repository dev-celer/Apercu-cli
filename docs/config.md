# config

Folder: `config`

## Purpose
Two documents: `apercu.yaml`, the user's declarative intent, and the state file, the memory carried from one CI run to the next (seeds already applied, last run's warnings, ignored warnings and the payloads of ignored carried-over warnings).

## Boundaries
- Parses, substitutes variables, and validates the grading thresholds. It does not check the rest of the config: a missing piece is found later, by the module that needs it.
- The state file warning payloads are opaque JSON and are interpreted by [warning](warning.md).

## Key ideas
- `${{ VAR }}` is substituted late, by each consumer, through `ReplaceVariables`. The consumer can supply internal variables first (for example `PREVIEW_DATABASE_URL` in [migration](migration.md)), with the environment as fallback. A variable that resolves to nothing becomes a `MISSING_ENV_VAR` warning, not an error.
- `grading` overrides the defaults in `pgclassify/grade` one field at a time. `relations` pins the workload and/or traffic of a named relation and overrides production statistics. `defaults` is the workload and traffic used when production lacks them.
- The state is keyed by database name, like the config.

## Decisions and traps
- Thresholds must be ordered (`small < large`, `warm < hot`). A partial override that breaks this ordering against a default is rejected.
- Relation pins must be written `schema.table`.
- `ignored_warnings` is never written by the CLI, only read.

## Where to start reading
- `config.go`
- `grading.go`

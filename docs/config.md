# config

Folder: `config`

## Purpose
Two documents: `apercu.yaml`, the user's declarative intent, and the state file, the memory carried from one CI run to the next (seeds already applied, last run's warnings, ignored warnings and the payloads of ignored carried-over warnings).

## Boundaries
- Parses, substitutes variables, and validates the grading thresholds. It does not check the rest of the config: a missing piece is found later, by the module that needs it.
- `ignore_warnings` codes are checked by [warning](warning.md) when `preview` and `reset` start: only it knows the registered codes, and it imports `config`, not the reverse.
- The state file warning payloads are opaque JSON and are interpreted by [warning](warning.md).

## Key ideas
- `${{ VAR }}` is substituted late, by each consumer, through `ReplaceVariables`. The consumer can supply internal variables first (for example `PREVIEW_DATABASE_URL` in [migration](migration.md)), with the environment as fallback. A variable that resolves to nothing becomes a `MISSING_ENV_VAR` warning, not an error.
- `grading` overrides the defaults in `pgclassify/grade` one field at a time. `relations` pins the workload and/or traffic of a named relation and overrides production statistics. `defaults` is the workload and traffic used when production lacks them. `traffic.min_window` (a Go duration, default 1h) is the shortest production statistics window traffic is graded on.
- `ignore_warnings` is the warnings a repository always ignores: a code ignores it on every relation, a full code one warning. An unregistered code stops the run before any report is written, so a typo can't silently ignore nothing.
- The state is keyed by database name, like the config.

## Decisions and traps
- Thresholds must be ordered (`small < large`, `warm < hot`). A partial override that breaks this ordering against a default is rejected.
- Relation pins must be written `schema.table`.
- `ignored_warnings` is never written by the CLI, only read.

## Where to start reading
- `config.go`
- `grading.go`

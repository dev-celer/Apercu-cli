# commands

Folder: `internal/commands`

## Purpose
The CLI surface. Each command loads `apercu.yaml` and the state file, and wires the other modules together into one run: `preview`, `reset`, `cleanup`, `prune`, `anonymize`.

## Boundaries
- Orchestrates only: it decides the order of the steps and where the output goes (stdout, `--json`, `--output-file`, `--markdown-file`).
- Owns no domain logic. Each step is delegated to a module that returns a handler.

## Key ideas
- A step that isn't configured returns a nil handler, and the command skips it. A config without `migration` still previews, and a config without `seed` still migrates.
- On failure the command still writes the JSON and markdown reports (`ErrorAndExit`), so CI gets a partial report. Each failure names the step that stopped the run. `preview` and `reset` reconcile the warnings read-only, decide, and save no state.
- `ApplyMigration` returns the failing step, because a failed migration (`unsafe`) must be told apart from a failed metrics capture (`failed`).
- The last line on stdout (`DATABASE_URL: …` or `DATABASE_CONNECTIONS=…`) is the interface for whatever runs the CLI next.

## Decisions and traps
- **Only one database is handled.** `Config.Databases` is a map, and every command takes the first entry it iterates over. A configuration should not set more than one database.
- The state file is only read and written when `--state-path` is given. Without it, warnings can't be compared across runs and seeds can't be tracked.
- `preview` runs migrations before seeding, so seeds run against the migrated schema.

## Where to start reading
- `preview.go`
- `common.go` (`ApplyMigration`: how metric collection wraps the migration)

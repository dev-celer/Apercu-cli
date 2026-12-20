# pgcontract

Folder: `internal/pgcontract`

## Purpose
The shared vocabulary of the migration analysis: lock modes, operation kinds, findings, levels, versions, and the proxy event format. Every stage, from pgproxy to the report, speaks these types, so none of them depends on another stage's internals.

## Boundaries
- Pure types and small pure functions: no I/O, no catalog, no SQL.
- `MigrationAnalysis` is the classifier's output, and it is serialised as-is into the report.

## Key ideas
- **Ordinals carry meaning.** `Lock` follows PostgreSQL's lock strength, so `max()` gives the stronger lock. `OpKind` runs from cheapest to costliest: `METADATA < DML < CONCURRENT < SCAN < REWRITE`. Conflicts between locks use PostgreSQL's own conflict table (`LockSet`), not the ordinal.
- **A finding has two independent axes:**
  - `Severity` (`INFO`/`WARN`/`ERROR`) says what kind of statement it is.
  - `Level` (`LOW`/`MEDIUM`/`HIGH`) says how much it matters on *this* production.
  - `LevelUnset` means "not graded yet". It is the normal state of most findings until production statistics are applied.
- **Grading = Workload × Traffic.** Workload is how much data the operation touches. Traffic is how busy the relation is for the activity the lock blocks. The matrix in `grade.go` maps the pair to a level, and its unset cells mean "information, not a warning".
- A finding can carry a `Recommendation`, the safer way to write the statement. It travels with the finding into the state file, so a carried-over warning keeps it.
- `GradingSource` says where a level's data points came from. Its ordinals run `PROD < DEFAULT < PIN`, so `max()` over the data points gives the finding's source.
- `Error` is a statement the server would refuse, or syntax that doesn't exist on the production version. It can carry the relations its statement names. When production's version is unknown, `VersionRange` says on which versions the error would go away.
- `Target.Created` marks a relation the migration created by the time the statement ran, as the validators tell it. The report skips such relations.
- A `LockEnvelope` stretches a lock from the statement that takes it to the end of its transaction. `Covered` means the transaction already blocked everything this lock blocks.

## Decisions and traps
- Enum parsing accepts any spelling (`ACCESS_EXCLUSIVE`, `access exclusive`, `AccessExclusiveLock`), so values from config, `pg_locks` and tests all parse the same way.
- `Version` zero means "unknown", the state when production can't be reached. Version-sensitive code must treat it as its own case.

## Where to start reading
- `finding.go`
- `grade.go`
- `analysis.go`

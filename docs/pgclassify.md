# pgclassify

Folder: `internal/pgclassify` (with `grade`, `stmt`, `prove`, `classifytest`; `rules`, `session`, `shadow` and `validate` have their own pages)

## Purpose
Turns the statements a migration actually ran into what production would suffer: for each statement, the locks it takes on each relation, the work it does under them, and how much that matters given production's size and traffic.

## Boundaries
- Reasons over the recorded statement sequence and the catalog. It never connects to a database.
- Doesn't decide how warnings are presented or reconciled across runs.

## Key ideas
- **Walk in order, one statement at a time** (`AnalyzeWith`). For each statement:
  1. [session](pgclassify-session.md) gives the context it ran under (transaction, search path, timeouts);
  2. `stmt.View` resolves the names it uses;
  3. [rules](pgclassify-rules.md) produce findings;
  4. [shadow](pgclassify-shadow.md) records its effect;
  5. [validate](pgclassify-validate.md) adds checks across findings.

  Every statement sees the database as the earlier ones left it.
- **Grade late: pin, then production, then default.** Rules leave levels unset. `levelGrading` maps each target to Workload × Traffic (see [pgcontract](pgcontract.md)) and keeps the highest level. Each data point falls back on its own: a config pin, else production, else the configured default (Large rows, Huge bytes, Warm traffic). An unknown relation or an unreachable production therefore still grades a scan Medium and a rewrite High. Production traffic only counts over a statistics window of at least `MinStatsWindow`: a restart, a Neon scale to zero or a stats reset starts the counters over. `GradingSource` records which sources were used: any pin makes it `PIN`, else any default makes it `DEFAULT`. Created relations count as empty and cold. Only DML and `OpKindNone` targets leave a finding ungraded.
- **Traffic depends on the lock.** A lock that only blocks writers is graded on write traffic, one that blocks readers on read traffic.
- **Locks last until the transaction ends.** Envelopes follow each lock to the end of its transaction group. V-08 (`held_locks.go`) flags relations held under a blocking lock while a later statement in the same transaction does heavy work.
- **DML is projected.** Rows affected on the preview are scaled to production through the relation they come from (`dml_workload.go`). Only V-08 uses this. Without production rows they are taken as they are and recorded as `DEFAULT`.
- `prove`: small self-contained proofs a rule can ask for. Do the existing CHECKs already imply a partition bound? How volatile is a DEFAULT?
- `classifytest`: the oracle tests run the same SQL on real PostgreSQL 15–18 containers and compare the classifier's locks with what the server reports.

## Decisions and traps
- A statement the version gate refuses loses its findings, and the shadow doesn't apply it.
- The shadow decides whether a statement "ran" from the classifier's own errors. The `Error` field of the proxy event is never read.
- Rows affected are matched to the statements of an event in order (`event_rows.go`). A statement reporting rows (DML, SELECT, COPY, CREATE TABLE AS) must get a tag with its verb, any other one a tag without a count. When the results don't line up (count, order or verb), every statement of the event loses its rows instead of being graded on another one's.
- V-01 (no `lock_timeout`) is dropped on relations the transaction already holds covered.
- A default or pinned workload under a lock blocking neither reads nor writes (SHARE UPDATE EXCLUSIVE) makes the finding information. Only a workload measured on production is still graded there, on Cold. V-08 still counts that workload: the statement keeps the held relation blocked.

## Where to start reading
- `analyze.go`
- `classifier.go`
- `held_locks.go`

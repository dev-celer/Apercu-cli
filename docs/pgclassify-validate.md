# pgclassify/validate

Folder: `internal/pgclassify/validate`

## Purpose
Checks that only make sense across a statement's findings or its context, run after the rules: V-01 to V-08. Rules say what a clause does. Validators say what's risky about the whole statement in its session.

## Key ideas
- V-01 **unbounded queue**: a write-blocking lock on an existing relation with no usable `lock_timeout` (and no `NOWAIT`). Raised at `HIGH` directly, without production grading.
- V-02 **version gate**: syntax the production version refuses. It's an error, and it clears the statement's findings, so the relations it carries are resolved from the IR. Registered with `RegisterErrorCodes`, it becomes a High warning per relation, the only error that does. Also narrows the migration's version range when production's version is unknown.
- V-03: an `ATTACH PARTITION` whose CHECK on a nullable key can't prove the bound, so the partition gets scanned.
- V-04: `VACUUM FULL` or `CLUSTER` inside a migration.
- V-05: `ALTER TABLE … RENAME` on an index. `ALTER INDEX` takes a weaker lock.
- V-06: `CREATE TABLE … PARTITION OF`. `ATTACH PARTITION` takes a weaker lock on the parent.
- V-07: an extension install or update script, which the statement doesn't show.
- V-01 and V-04 to V-07 skip relations the migration itself created.
- V-01, V-05, V-06 and V-08 put their fix in `Recommendation`, not in the message.
- V-08 **held-lock exposure**: the code is declared here, but the check runs in [pgclassify](pgclassify.md), which knows what the transaction holds.
- Validators read other rules' findings by code (`R-AT-RENAME`, `R-TB-CREATE-PARTOF`, `R-OB-EXTENSION`), so renaming a rule code breaks a validator silently.

## Where to start reading
- `validate.go`

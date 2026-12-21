# warning

Folder: `helper/warning` (and `helper/warning_interface`)

## Purpose
The channel for events the user should look at, from a missing env var to a lock graded HIGH. It also gives warnings a memory across runs: what is new, what got solved, what the user chose to ignore.

## Boundaries
- Defines warning kinds and the store, and reconciles them with the state file.
- Doesn't decide severity for classifier findings. `FindingWarning` is an adapter over a graded `pgcontract.Finding`, and only `WARN` findings with a decided level get through. `ErrorWarning` adapts a `pgcontract.Error` whose code was registered with `RegisterErrorCodes` (only V-02), always High.

## Key ideas
- **Full code** = `CODE.key` (for example `V-01.public.users`) is a warning's identity across runs. It is what `last_warnings` and `ignored_warnings` are keyed by, so a classifier finding becomes one warning per relation it targets. That lets each relation be ignored separately.
- A warning must be rebuildable from its state payload. Each code registers a converter, through `init`, `RegisterFindingCodes` or `RegisterErrorCodes`, and an unregistered code is dropped silently when the state is read back.
- **Idempotent** means the warning comes back on every run for as long as its cause is there.
  - Config, seeding and explain warnings are idempotent. Missing from this run means fixed.
  - Findings, V-02 errors, rewrite and WAL warnings are not. They come from migrations that run once on the preview branch, so they are carried over across later runs until the preview is reset (`reset` starts from an empty state).
- The store holds one warning per full code: a second one with the same full code replaces the first only if its level is higher.
- Reconciliation sorts warnings into four buckets, which the report shows:
  - **New**: not reported last run.
  - **Still open**: reported last run too, or carried over.
  - **Fixed**: reported last run, idempotent, not reproduced.
  - **Ignored**: every entry of `ignored_warnings` (source `pr`), and the warnings reported or carried over that match `apercu.yaml`'s `ignore_warnings` (source `config`).
- `ignored_warnings` is written by the GitHub Action. The CLI only reads it. An ignored warning is neither reported nor written to `last_warnings`, whatever its idempotency. It shows as ignored, not fixed.
- A non-idempotent warning is never reproduced, so un-ignoring it alone would lose it. While ignored, its payload is parked in `ignored_last_warnings` (CLI-owned). Once it leaves `ignored_warnings`, it moves back to `last_warnings` and shows as still open. An idempotent warning is not parked: the next run reproduces it as new.
- A warning ignored in the config is not reported but stays in `last_warnings`, so a carried-over one shows as still open once its entry is removed. Only an ignore on the PR keeps a gone idempotent warning out of Fixed. Ignored on both, it follows the PR path (parked) and is listed as `config`.
- A warning with a safer form implements the optional `Recommended` interface. Only `FindingWarning` does, from its finding.
- A warning reported on one relation implements the optional `RelationLinked` interface (finding, V-02 and rewrite warnings), which the report uses to place it on its relation.
- A failed run reconciles with `ReconcileFailedRun`: the same buckets, but the state is untouched and an idempotent warning that wasn't reproduced stays open, since the step that raises it may not have run.
- `Decide` turns a run into its merge decision, first match wins: `failed` (a step other than the migration stopped the run), `unsafe` (the migration failed, or a reported High), `review` (a reported Medium, or production statistics unread), else `safe`. A failed seed doesn't count. It also returns the rule that matched, which the report's reason line reads.
- `warning_interface` exists only so `pgcontract` can reference `Warning` without importing this package.

## Decisions and traps
- The analysis core imports this package to register its codes (`validate`, `rules/engine`), so the dependency points from the core to the reporting layer.

## Where to start reading
- `warning.go` (`ReconcileWarningsWithState`)
- `finding.go`

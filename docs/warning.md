# warning

Folder: `helper/warning` (and `helper/warning_interface`)

## Purpose
The channel for events the user should look at, from a missing env var to a lock graded HIGH. It also gives warnings a memory across runs: what is new, what got solved, what the user chose to ignore.

## Boundaries
- Defines warning kinds and the store, and reconciles them with the state file.
- Doesn't decide severity for classifier findings. `FindingWarning` is an adapter over a graded `pgcontract.Finding`, and only `WARN` findings with a decided level get through.

## Key ideas
- **Full code** = `CODE.key` (for example `V-01.public_users`) is a warning's identity across runs. It is what `last_warnings` and `ignored_warnings` are keyed by, so a classifier finding becomes one warning per relation it targets. That lets each relation be ignored separately.
- A warning must be rebuildable from its state payload. Each code registers a converter, through `init` or `RegisterFindingCodes`, and an unregistered code is dropped silently when the state is read back.
- **Idempotent** means the warning comes back on every run for as long as its cause is there.
  - Config, seeding and explain warnings are idempotent. Missing from this run means solved.
  - Findings, rewrite and WAL warnings are not. They come from migrations that run once on the preview branch, so they are kept across later runs until the preview is reset.
- `ignored_warnings` is written by GitHub Action. The CLI only reads it.
- `warning_interface` exists only so `pgcontract` can reference `Warning` without importing this package.

## Decisions and traps
- `ReconcileWarningsWithState` currently does the opposite of the idempotency rule above, and its tests (`TestReconcile_*`) lock that in. Missing non-idempotent warnings are counted solved and dropped. Missing idempotent ones are carried over. Ignored non-idempotent warnings are kept.
- The analysis core imports this package to register its codes (`validate`, `rules/engine`), so the dependency points from the core to the reporting layer.
- The `solved` and `added` counts returned by reconciliation are thrown away by `preview`.

## Where to start reading
- `warning.go` (`ReconcileWarningsWithState`)
- `finding.go`

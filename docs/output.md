# output

Folder: `output`

## Purpose
The shape of a run's result, serialised as JSON (`--output-file`) or rendered as markdown (`--markdown-file`) for a PR comment.

## Boundaries
- Data model and presentation only. Every module fills in its own section (migration, seeding, metrics, warnings).
- Computes no verdicts. `analysis.go` only regroups the classifier's analysis and production statistics for display: the Full analysis rows, the Impact on database rows, statement numbers per warning, the bucket counts.

## Key ideas
- Warnings serialise as their state payload, keyed by full code, the same format as the state file. Downstream tooling can then match report entries against `ignored_warnings`.
- Findings appear twice on purpose. Graded `WARN` findings show as warnings. Everything else (info, ungraded) shows as "notes", so nothing the classifier saw disappears.

## Decisions and traps
- Statement numbers are 1-based positions in this run's statement list, derived at render time and never stored: a carried-over warning comes from a run whose numbering no longer applies.
- What a lock blocks goes through `LockSet` conflicts (reads: ACCESS SHARE, writes: ROW EXCLUSIVE), never ordinals. A statement counts for its own lock plus what its transaction holds on the relation (the lock envelopes), so the closing COMMIT counts in Impact. It is left out of Full analysis, where it shows as "Held until".
- Relations the migration created are skipped through `Target.Created`. Index relations stay out of Impact, since the rules lock their table along with them.
- The Impact traffic category uses the classifier's rule (`grade.Thresholds.Traffic`) on the thresholds and pins it graded with, handed over in `OutputDatabaseMetrics.Grading` (nil means the defaults). Its rates come from the production table stats, not the classifier's snapshot, and are looked up by the relation's name in the migration: a renamed table shows as unknown, and a partitioned parent can differ from its warning's grade.
- `Decision` is computed by `warning.Decide`. `PreviewOutput.Decide` only feeds it the reported warnings, the failed step and whether production statistics were read, so call it after reconciliation.
- A failed run carries `failed_step` and `error`. A failed `migration` step gives `unsafe` and any other step gives `failed`.

## Where to start reading
- `output.go` (the model and markdown template)
- `analysis.go`

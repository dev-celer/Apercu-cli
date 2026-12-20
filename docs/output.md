# output

Folder: `output`

## Purpose
The shape of a run's result, serialised as JSON (`--output-file`) or rendered as markdown (`--markdown-file`) for a PR comment.

## Boundaries
- Data model and presentation only. Every module fills in its own section (migration, seeding, metrics, warnings).
- Computes no verdicts. `analysis.go` only regroups the classifier's analysis for display: errors, notes for findings that didn't become warnings, locks with how long they're held, versions.

## Key ideas
- Warnings serialise as their state payload, keyed by full code, the same format as the state file. Downstream tooling can then match report entries against `ignored_warnings`.
- Findings appear twice on purpose. Graded `WARN` findings show as warnings. Everything else (info, ungraded) shows as "notes", so nothing the classifier saw disappears.

## Decisions and traps
- `Decision` is computed by `warning.Decide`. `PreviewOutput.Decide` only feeds it the reported warnings, the failed step and whether production statistics were read, so call it after reconciliation.
- A failed run carries `failed_step` and `error`. A failed `migration` step gives `unsafe` and any other step gives `failed`.

## Where to start reading
- `output.go` (the model and markdown template)
- `analysis.go`

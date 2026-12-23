# output

Folder: `output`

## Purpose
The shape of a run's result. It is serialised as JSON (`--output-file`) or rendered as the markdown PR comment (`--markdown-file`).

## Boundaries
- Data model and presentation only. Every module fills in its own section (migration, seeding, metrics, warnings).
- Computes no verdicts. `analysis.go` only regroups the classifier's analysis and production statistics for display: the Full analysis rows, the Impact on database rows, statement numbers per warning, the bucket counts.

## Key ideas
- Warnings serialise as their state payload, keyed by full code, the same format as the state file. Downstream tooling can then match report entries against `ignored_warnings`.
- `report.go` derives and formats every value once per render. `report.md.tmpl` only prints them.
- The GitHub Action reads the comment, so these markers are an interface:
  - the first line is `<!-- apercu:report -->`;
  - each warning's line ends with `<!-- apercu:w=<full code> -->`;
  - warnings of a list that read the same but for their full code, typically the relations of one finding, share an item. It shows the bare code, and each full code gets an indented sub-item with its own box and marker;
  - a box is ticked exactly when the warning is ignored on the PR;
  - warnings ignored in `apercu.yaml` have no box and no marker.

## Decisions and traps
- Statement numbers are 1-based positions in this run's statement list, derived at render time and never stored: a carried-over warning comes from a run whose numbering no longer applies. Write them with `stmtRef`: GitHub links `#N` to an issue, and ignores both `\#` and `&#35;`, so a word joiner (`&#8288;`) follows the `#`.
- Grouping is presentation only: state, JSON and reconciliation stay per full code, and so do the list headings and bucket counts, so a heading can count more warnings than it shows items.
- "carried over" (not reproduced this run) comes from `Buckets.Carried`, which stays out of the JSON: there, `warning_status` stays `new` / `open`.
- What a lock blocks goes through `LockSet` conflicts (reads: ACCESS SHARE, writes: ROW EXCLUSIVE), never ordinals. A statement counts for its own lock plus what its transaction holds on the relation (the lock envelopes), so the closing COMMIT counts in Impact. It is left out of Full analysis, where it shows as "Held until".
- Relations the migration created are skipped through `Target.Created`. Index relations stay out of Impact, since the rules lock their table along with them.
- The Impact traffic category uses the classifier's rule (`grade.Thresholds.Traffic`) on the thresholds and pins it graded with, handed over in `OutputDatabaseMetrics.Grading` (nil means the defaults). Its rates come from the production table stats, not the classifier's snapshot, and are looked up by the relation's name in the migration: a renamed table shows as unknown, and a partitioned parent can differ from its warning's grade. Rates over a window shorter than `MinStatsWindow` show as unknown too, and one description line says so.
- GitHub refuses comments over 65,536 characters.
  - The report caps Full analysis rows (100), plan details (5), schema diff lines (300, from the start) and log lines (200, from the end), and says what it cut.
  - Over 60,000 characters, every cap is halved until it fits.
  - The other parts are not capped.
- `Decision` is computed by `warning.Decide`. `PreviewOutput.Decide` only feeds it the reported warnings, the failed step and whether production statistics were read, so call it after reconciliation.
- `PreviewOutput.Decide` and `SetWarningBuckets` also keep the matched rule and the whole `Buckets`, unexported, for the report. The reason line reads that rule rather than re-deriving it, so the badge and the reason can't disagree. Render only after both have run.
- A failed run carries `failed_step` and `error`. A failed `migration` step gives `unsafe` and any other step gives `failed`.

## Where to start reading
- `report.md.tmpl` and `report.go` (the markdown)
- `analysis.go`
- `output.go` (the model)

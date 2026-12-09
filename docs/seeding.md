# seeding

Folder: `internal/seeding`

## Purpose
Loads test data into the preview after migrations, without reapplying it on every CI run of a long-lived preview branch.

## Boundaries
- Runs plain `.sql` files (a file, or every `.sql` under a directory) straight against the preview, without the proxy. Seeds are never analysed.
- A failing file is counted and logged, and the run goes on.

## Key ideas
- `seed_on` decides when a file runs again:
  - `always`: every run;
  - `create`: once;
  - `update`: once, then again whenever its MD5 changes.
- Applied files and their hashes go into the state file (`applied_seeds`).

## Decisions and traps
- A reapplied file is appended to `applied_seeds` instead of replacing its entry, and the lookup takes the first match, which is the oldest hash. An `update` seed that changed once therefore runs on every later run.

## Where to start reading
- `direct_seed.go`

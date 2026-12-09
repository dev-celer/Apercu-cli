# pgparse

Folder: `internal/pgparse` (with `ir` and `shim`)

## Purpose
Turns captured SQL into a parser-independent intermediate representation (`ir.Statement`) that the rules read. It hides `pg_query` (libpg_query 17) from the rest of the analysis, and gets PostgreSQL 18 syntax past a parser that doesn't know it.

## Boundaries
- Syntax only: no catalog, no name resolution, no judgement. Relations come out as written. The search path is resolved later, in `pgclassify/stmt`.
- Never fails. Input it can't parse comes back with `Unparsed` set (the classifier then marks the run "blind"), and input it can't even split becomes a single statement.

## Key ideas
- The IR is shaped for rules, not for SQL. A command (`"ALTER TABLE"`), its subcommands as typed kinds, the flags and options rules branch on, and the INSERT row source (which decides how DML rows scale to production).
- **Features** are version-bound syntax a statement uses. Each carries a `Since` version, which gives the statement's minimum server version and narrows the migration's version range when production is unknown.
- **The shim** works on tokens. It rewrites each PG18-only construct to the nearest PG17 equivalent, reparses, then puts the meaning back as features (`attachFeatures`). Every construct it removes must have a restore path, and `TestShimKeepsWhatItBlanksOut` checks this.

## Decisions and traps
- The shim blanks tokens with spaces instead of deleting them, so the other offsets in an error message stay right.
- `testdata/corpus.yaml` lists one SQL per rule code. `corpus.golden.yaml` is the expected IR, and `make golden` regenerates it. Review its diff whenever normalisation changes.

## Where to start reading
- `parse.go`
- `ir/ir.go`
- `shim/shim.go`

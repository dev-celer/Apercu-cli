# pgclassify/rules

Folder: `internal/pgclassify/rules` (with `rules/engine`)

## Purpose
The PostgreSQL knowledge base: for every command and subcommand, which lock it takes, on which relations (including the ones it reaches indirectly), and what kind of work it does.

## Boundaries
- One rule per statement or clause, identified by a stable code (`R-AT-ADDCOL`, `R-TB-CREATE-PARTOF`…). Rules read the `State`, never write it.
- Rules don't grade. They give lock and `OpKind` per target. Level comes later, from production.

## Key ideas
- **Static table + refinement.** `engine/clause.go` holds each code's static facts: lock, op kind, how far it propagates to partitions and inheritance children, the owning table's lock for index clauses, and which versions accept it on a partitioned table. A rule starts from `NewEffect` and only adds what depends on the statement and catalog: a DEFAULT that forces a rewrite, a type change that's binary-compatible, a partition bound that `prove` shows the existing CHECKs already imply…
- **Touch → targets.** A rule names what it touches, and `Expand` applies the server's own propagation: partitions, children, an index's table, `ONLY`.
- **Recommendations go on the blocking form only.** A rule sets `Recommendation` next to its message, never on the `-CONC`/`-NV` variant, and only where production is known to accept the safer form. Each rule checks its own case: partitions, default partition, version.
- **Unknown is pessimistic.** An unregistered command becomes `R-UNKNOWN-COMMAND`. An unknown server version takes the strongest reach across versions.
- `silentCommands` lists commands deliberately ignored (transaction control, `SET`/`RESET`/`SHOW`, `SELECT`). [session](pgclassify-session.md) handles the transaction and setting ones.

## Decisions and traps
- Adding a rule means a registry entry, a clause row, a corpus line in `pgparse/testdata`, and ideally an oracle case. Codes register with [warning](warning.md) in `clause.go`'s `init`, or they won't survive the state file.

## Where to start reading
- `registry.go`
- `engine/effect.go`
- `engine/clause.go`

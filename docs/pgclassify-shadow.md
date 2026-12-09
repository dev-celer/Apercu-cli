# pgclassify/shadow

Folder: `internal/pgclassify/shadow`

## Purpose
Keeps the classifier's picture of the database up to date as the migration runs. It records in the overlay what each statement did: relations created, dropped, renamed, attached or detached, and their columns, constraints, indexes, triggers, owned sequences and view sources.

## Boundaries
- The only holder of the `Recorder`, so the only writer of the overlay. It stores nothing between statements; the overlay does.
- Doesn't judge. It mirrors what the server would do, including implicit effects: index trees and trigger clones that follow a partition attach, constraint indexes, generated constraint names.

## Key ideas
- **Three phases per statement:**
  - `Declare`, after the rules: the relation being created exists, even if the statement is refused, so the following checks can see it.
  - `Apply`, only if it ran: links, then columns, constraints and the rest.
  - `Retire`, last: drops, renames, moves. Everything before it reads relations under the names the statement used.
- Generated names (`naming.go`) reproduce the server's `ChooseConstraintName`/`ChooseRelationName`, so later statements that refer to a generated name such as `t_pkey` resolve.
- `DO`, `CALL` and `CREATE EXTENSION` mark the state blind instead of being guessed at.

## Decisions and traps
- `ROLLBACK` and `ROLLBACK TO SAVEPOINT` aren't followed. Changes made in a rolled-back block stay in the overlay.

## Where to start reading
- `shadow.go`
- `scope.go`
- `alter_table.go`

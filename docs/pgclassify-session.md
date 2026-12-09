# pgclassify/session

Folder: `internal/pgclassify/session`

## Purpose
Replays the connection's state statement by statement: which transaction each statement belongs to, and which settings were in force (`search_path`, `lock_timeout`, `statement_timeout`, `TimeZone`, `session_replication_role`). Rules and validators need both. A missing `lock_timeout` is V-01, and the search path decides which table a bare name means.

## Boundaries
- Tracks transactions and settings only, not schema.

## Key ideas
- **Transaction group** = an explicit `BEGIN…COMMIT` block, or the implicit transaction of one protocol cycle (several statements in one simple query). Groups are what lock envelopes span.
- Settings are layered: production baseline → session `SET` → `SET LOCAL`/transaction frame, with one frame per savepoint. `ROLLBACK`/`ROLLBACK TO` restore settings the way the server would.
- Baseline settings come from the snapshot. `search_path` falls back to the snapshot header.

## Where to start reading
- `session.go`
- `settings_frames.go`

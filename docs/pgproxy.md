# pgproxy

Folder: `pgproxy` (its own binary and Docker image)

## Purpose
A transparent PostgreSQL wire-protocol proxy between the migration tool and the preview. It writes one JSON `QueryEvent` per event to stdout: SQL, protocol cycle, error, and one result (command tag, rows affected) per completed statement.

## Boundaries
- Observes, never alters. Bytes go through untouched. Only the SQL text in the emitted event is cleaned up (leading comments stripped, whitespace collapsed outside quotes).
- Doesn't parse SQL. A simple-protocol `Query` containing several statements becomes one event, and [pgparse](pgparse.md) splits it later.

## Key ideas
- One state machine per connection follows both protocols: simple `Query` and extended `Parse/Bind/Execute/Sync`. It tracks prepared statements and portals by name, so an `Execute` is reported with its SQL.
- An event is published only once the server has finished with it: at `CommandComplete` for extended, at `ReadyForQuery` for simple (which gets one `CommandComplete` per statement). Events that never ran aren't reported.
- **Cycle** numbers the request/`ReadyForQuery` exchanges. Downstream, it is how statements sharing one implicit transaction are grouped.
- Suspended portals (`Execute` with a row limit) are held until resumed, or until the transaction is no longer open.
- `Results` holds one entry per `CommandComplete`, in execution order. The server stops a multi-statement `Query` at its first error, so the failing statement and the ones after it have no entry, and empty statements (`;;`) never get one.
- `RowsAffected` comes from the command tag, `-1` when it has none.

## Decisions and traps
- The `pgcontract.QueryEvent` struct is the wire format with the CLI. The two ship separately (binary vs image), so changing it means rebuilding and pushing the image.
- Events carry no connection id, and cycles are counted per connection. With a tool that opens several connections, statements from different connections can be grouped into one transaction. This is a known gap, tracked in the backlog.

## Where to start reading
- `pump.go`
- `event_handler.go`

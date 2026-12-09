# anonymization

Folder: `internal/anonymization` (driven by `apercu anonymize`)

## Purpose
Builds a production copy with sensitive data masked, so previews can branch from realistic but safe data.

## Boundaries
- Delegates all masking to Greenmask, run in Docker: dump from the source, restore into a Neon "storage" branch. The masking rules live in the user's Greenmask config.
- Runs separately from `preview`. Previews then branch from the storage branch (see [database](database.md)).

## Where to start reading
- `greenmask.go`

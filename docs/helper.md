# helper

Folder: `helper` (root, plus `database_url`, `docker`, `format`, `metrics`, `neon`, `greenmask`)

## Purpose
Shared leaf utilities and data types. The two subpackages with a real job have their own pages: `helper/warning` → [warning](warning.md), `helper/docker` → [migration](migration.md).

## Key ideas
- `FullRelationName` (`schema.table`) is the relation identity used everywhere: config pins, warnings, analysis. It marshals as text so it can be a JSON/YAML map key.
- `helper/metrics` holds the types for production statistics, EXPLAIN results and schema diffs. Producers are in `internal/metrics`, consumers in `output`.

## Decisions and traps
- This is a grab bag. Most of it is a leaf, but `helper/warning` imports `config` and `internal/pgcontract`, so `helper` is not a layer below everything else.

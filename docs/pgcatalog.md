# pgcatalog

Folder: `internal/pgcatalog` (with `snapshot`)

## Purpose
The database as the classifier sees it at each point of the migration. It starts from snapshots of the real catalogs and layers on what the migration has done so far, so a rule on statement 12 sees the tables statement 3 created.

## Boundaries
- `snapshot` only captures. It runs a read-only transaction per database, item by item (`S-00`…`S-21`), each item limited to the source (preview/prod) and point in time it applies to.
- `pgcatalog` only answers questions and records changes. It doesn't decide what a statement changes. That's [shadow](pgclassify-shadow.md)'s job.

## Key ideas
- **Three layers, three access rights:**
  - `Catalog`: built once from the snapshots, read-only.
  - the shadow overlay: what the migration changed, private to the package.
  - `State`: reads both together; it is what rules get.
  - `Recorder` is the only way to write to the overlay. The shadow holds it, rules never do.
- **Two databases, two roles:**
  - The preview snapshot gives the schema (it is what the migration actually runs on).
  - The production snapshot gives version, sizes, row counts and activity, used for grading.
  - Without production, everything still resolves, but sizes and activity are unavailable (grading falls back to its defaults) and the version is unknown.
- `RelationKey` stays the same across renames and schema moves. `Origin` tells relations that existed before the migration (`Existing`) from ones it created (`Created`). Created relations are empty and cold by definition.
- **Blind**: once something ran that the overlay can't follow (`DO`, `CALL`, `CREATE EXTENSION`, unparsed SQL), objects may exist under names nothing recorded, and checks that rely on knowing every name back off.

## Decisions and traps
- Activity and size of a partitioned parent are summed over its leaves.
- `CatalogOptions.Post`, the post-migration snapshot, is optional and the CLI never passes it. Only tests do.
- Snapshot fixtures for PG15/16, preview and prod, are committed under `snapshot/testdata`, and `make fixtures` regenerates them from live containers.

## Where to start reading
- `catalog.go` (package doc, `NewCatalog`)
- `recorder.go`
- `snapshot/snapshot.go`

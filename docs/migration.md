# migration

Folder: `internal/migration` (with `helper/docker`)

## Purpose
Runs the user's own migration tool (Flyway, Prisma, Alembic…) unchanged in a Docker container against the preview, and captures every statement it sends.

## Boundaries
- Doesn't analyse anything. It collects the [pgproxy](pgproxy.md) log and hands it to [metrics](metrics.md) through the migration output.

## Key ideas
- Tool-agnostic: Aperçu never reads migration files. All it sees is the SQL that reaches the wire.
- The migration container and pgproxy share a throwaway Docker network. The tool is told to connect to `apercu-pgproxy:5432`, which proxies to the real preview. `PREVIEW_*` variables in the config resolve to the proxy, not the database.
- `local_dir` is bind-mounted to `work_dir` (default `/data`).
- "How many migrations ran" is the row-count difference in a well-known migration-history table, found by name (`flyway_schema_history`, `_prisma_migrations`, …). An unknown tool yields a `NO_MIGRATION_TABLE` warning, not a failure.

## Decisions and traps
- The pgproxy image is a hard-coded constant (`helper/docker/pgproxy.go`). The Makefile's `PGPROXY_IMAGE` only changes what gets built and pushed, not what the CLI pulls.

## Where to start reading
- `migration_handler.go`
- `docker.go`

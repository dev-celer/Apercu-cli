Aperçu CLI (`apercu`, Go module `apercu-cli`) gives each pull request a Neon preview branch of the production database, runs the PR's migrations against it through a recording wire-protocol proxy, and reports what those migrations would do to production: locks taken, how long they are held, and how much that matters given production's size and traffic.

## Documentation

`docs/` holds one short page per module (purpose, boundaries, key ideas, traps, where to start reading). `docs/README.md` is the map. Read the relevant page before changing a module, and update it when a documented behavior or trap changes.

When creating docs or making change to existing documentation, follow those guidelines:

Include only:
- Purpose: what problem does it solves
- Boundaries: what it does and deliberately does not do
- Key ideas: the mental model and invariants
- Decisions and traps: non-obvious choices and why
- Where to start reading (1-3 files)

Rules:
- Keep the documentation short. Omit empty sections. 50 lines for a standard module is a good target.
- No file inventories, signatures, or anything obvious from the code.
- Before finishing, delete every line a reader would not miss.

## Commands

`make help` lists every target.

```sh
make build              # bin/apercu (CLI) + bin/apercu-pgproxy (static linux/amd64)
make test               # unit tests, no docker
make test-race
make test-integration   # -tags integration; needs a docker daemon (testcontainers, PG 15–18)
make vet                # vets with and without the integration tag
make fmt                # gofmt -w .
make golden             # regenerate internal/pgparse/testdata/corpus.golden.yaml and output/testdata/*.md (no docker)
make fixtures           # regenerate internal/pgcatalog/snapshot/testdata from live containers
make docker-pgproxy     # rebuild the pgproxy image
```

Single test: `go test ./internal/pgclassify/rules/ -run TestName -count=1`. Integration/oracle tests need the tag: `go test -tags integration -run TestName -count=1 ./internal/pgclassify/`. Files guarded by `//go:build integration` (mostly `*_integration_test.go`, and `pgclassify/classifytest`) are invisible to a plain `go test`.

`pg_query_go` uses cgo, so the CLI needs a C toolchain; only pgproxy is built with `CGO_ENABLED=0`.

## Architecture

Two binaries:
- `main.go` → `internal/commands` (cobra): `preview`, `reset`, `cleanup`, `prune`, `anonymize`. Commands only orchestrate; each step comes from a module returning a handler (nil when that step isn't configured, and the command skips it).
- `pgproxy/`: a transparent proxy shipped as a Docker image. It emits one JSON `pgcontract.QueryEvent` per executed statement. That struct is the wire format between the two binaries, so changing it means rebuilding and pushing the image (the CLI pulls a hard-coded image name from `helper/docker/pgproxy.go`, not the Makefile's `PGPROXY_IMAGE`).

The `preview` flow: `database` (Neon branch) → `migration` (user's tool in Docker, traffic through pgproxy) → `metrics` (before/after capture; engines in `internal/metrics/engines`) → `seeding` → `helper/warning` reconciliation with the state file → `output` (JSON / markdown report).

### Analysis core (where most active work happens)

`metrics/engines/classifier.go` (`ClassifierEngine`) is the bridge into:

- `internal/pgparse`: SQL → parser-independent IR (`ir.Statement`). Never fails (unparseable input gets `Unparsed`). A token-level `shim` gets PG18 syntax past libpg_query 17 and restores it as version-bound features.
- `internal/pgcatalog`: `Catalog` (read-only, from preview + prod snapshots) + private shadow overlay + `State` (what rules read). `Recorder` is the only writer and only `pgclassify/shadow` holds it. Preview snapshot = schema; prod snapshot = version, sizes, activity for grading.
- `internal/pgclassify`: `AnalyzeWith` walks statements in order; per statement: `session` (transaction group + settings) → `stmt.View` (name resolution) → `rules` (findings: lock + `OpKind` per target) → `shadow` (Declare/Apply/Retire effects into the overlay) → `validate` (V-01…V-07; V-08 held-lock exposure lives in `held_locks.go`). Grading happens late: Workload × Traffic from production, highest level wins, ungraded if any target can't be graded.
- `internal/pgcontract`: shared vocabulary (locks, `OpKind`, `Finding`, `Severity` vs `Level`, `Version`, `QueryEvent`). Pure types, no I/O. Enum ordinals carry meaning (`max()` = stronger lock / costlier op); lock conflicts use `LockSet`, not ordinals.

Findings become warnings through `helper/warning` (`FindingWarning`): only `WARN` findings with a decided level, one warning per relation, identified by full code `CODE.schema.table`. V-02 errors become High warnings the same way (`ErrorWarning`); other statement errors stay in the JSON report only.

## Traps worth knowing up front

- **Adding a classifier rule** needs: a registry entry (`rules/registry.go`), a clause row in `rules/engine/clause.go`, a corpus line in `internal/pgparse/testdata/corpus.yaml` (then `make golden` and review the diff), and ideally an oracle case. Warning codes must be registered (via `init` in `clause.go` / `RegisterFindingCodes`) or they are silently dropped when the state file is read back.
- Validators look up other rules' findings by code string; renaming a rule code silently breaks them.
- `pgcontract.Version` zero means "production version unknown" and must be handled as its own case.
- Only the first entry of `Config.Databases` is used.
- On failure, commands still write the JSON/markdown reports (`ErrorAndExit`); the last stdout line (`DATABASE_URL: …`) is an interface for CI.
- The shadow overlay does not follow `ROLLBACK` / `ROLLBACK TO SAVEPOINT`.

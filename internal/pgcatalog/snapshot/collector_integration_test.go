//go:build integration

// The collector's integration tests start a PostgreSQL container of each supported
// version through testcontainers, a working Docker daemon is required
package snapshot

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"apercu-cli/internal/pgcontract"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"

	_ "github.com/lib/pq"
)

var integrationVersions = []int{15, 16, 17, 18}

// seedDDL contain the PostgreSQL queries to initialize the test databases against which the snapshot run.
const seedDDL = `
DROP SCHEMA IF EXISTS ` + testSchema + ` CASCADE;
CREATE SCHEMA ` + testSchema + `;
SET search_path TO ` + testSchema + `;

CREATE TABLE users (
    id         bigserial PRIMARY KEY,
    email      text NOT NULL,
    created_at timestamptz DEFAULT now()
);

CREATE FUNCTION next_code() RETURNS text LANGUAGE sql VOLATILE AS $$ SELECT 'c' $$;

CREATE TABLE orders (
    id      bigint PRIMARY KEY,
    user_id bigint REFERENCES users(id),
    total   numeric(10,2),
    status  text,
    code    text DEFAULT next_code()
);
ALTER TABLE orders ADD CONSTRAINT orders_total_check CHECK (total >= 0) NOT VALID;
CREATE INDEX orders_open_idx ON orders (status) WHERE status <> 'done';
ALTER TABLE orders ALTER COLUMN status SET STATISTICS 500;
-- A validated CHECK that already rules out NULL, which is what lets P-14 skip a scan.
ALTER TABLE orders ADD CONSTRAINT orders_status_not_null CHECK (status IS NOT NULL);

CREATE TABLE events (id bigint, at timestamptz NOT NULL) PARTITION BY RANGE (at);
CREATE TABLE events_2025 PARTITION OF events FOR VALUES FROM ('2025-01-01') TO ('2026-01-01');
CREATE TABLE events_default PARTITION OF events DEFAULT;
CREATE INDEX events_at_idx ON events (at);

-- Two levels with a partitioned DEFAULT, a foreign key cloned onto every level, and an index tree:
-- the shapes where a lock travels below a relation the statement never names.
CREATE TABLE metrics (id bigint NOT NULL, user_id bigint REFERENCES users(id), at date NOT NULL, kind text NOT NULL)
    PARTITION BY RANGE (at);
CREATE TABLE metrics_2025 PARTITION OF metrics FOR VALUES FROM ('2025-01-01') TO ('2026-01-01');
CREATE TABLE metrics_default PARTITION OF metrics DEFAULT PARTITION BY LIST (kind);
CREATE TABLE metrics_default_a PARTITION OF metrics_default FOR VALUES IN ('a');
CREATE TABLE metrics_default_b PARTITION OF metrics_default FOR VALUES IN ('b');
CREATE TABLE metrics_default_other PARTITION OF metrics_default DEFAULT;
CREATE INDEX metrics_at_idx ON metrics (at);

CREATE TABLE legacy_parent (id bigint);
CREATE TABLE legacy_child () INHERITS (legacy_parent);

CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');
CREATE DOMAIN positive_int AS integer CHECK (VALUE > 0);
CREATE DOMAIN loose_text AS text;
CREATE TABLE profiles (user_id bigint PRIMARY KEY REFERENCES users(id), feeling mood, score positive_int, note loose_text);

CREATE TYPE address AS (street text, city text);
CREATE TABLE places OF address;

CREATE VIEW active_users AS SELECT id, email FROM users;
CREATE MATERIALIZED VIEW order_totals AS SELECT user_id, sum(total) AS total FROM orders GROUP BY user_id;

CREATE FUNCTION bump() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;
CREATE TRIGGER orders_bump BEFORE UPDATE ON orders FOR EACH ROW EXECUTE FUNCTION bump();
CREATE TRIGGER orders_audit AFTER INSERT ON orders FOR EACH STATEMENT EXECUTE FUNCTION bump();

CREATE SEQUENCE standalone_seq;

CREATE TABLE computed (
    id           bigint PRIMARY KEY,
    base         numeric(10,2),
    stored_total numeric(10,2) GENERATED ALWAYS AS (base * 2) STORED
);

CREATE COLLATION case_sensitive (LC_COLLATE = 'C', LC_CTYPE = 'C');
CREATE TABLE labels (id bigint, name text COLLATE case_sensitive, weight int);
CREATE INDEX labels_name_idx ON labels (name, weight);
CREATE STATISTICS labels_stats ON name, weight FROM labels;

INSERT INTO users (email) SELECT 'user' || i || '@example.com' FROM generate_series(1, 500) i;
INSERT INTO orders (id, user_id, total, status)
    SELECT i, (i % 500) + 1, i, 'open' FROM generate_series(1, 500) i;
INSERT INTO events (id, at) SELECT i, '2025-06-01'::timestamptz FROM generate_series(1, 200) i;
INSERT INTO metrics (id, user_id, at, kind)
    SELECT i, (i % 500) + 1, CASE WHEN i % 2 = 0 THEN '2025-06-01'::date ELSE '2027-06-01'::date END,
           (ARRAY['a', 'b', 'c'])[i % 3 + 1]
    FROM generate_series(1, 300) i;
ANALYZE;
-- Cumulative activity is flushed by the stats collector on its own schedule, so a fixture
-- taken straight after the load would report a table nothing has ever touched (P-20).
SELECT pg_stat_force_next_flush();
`

// startPostgres brings up one PostgreSQL of the given major version and returns a connection to it.
// The container is torn down when the test ends.
func startPostgres(t *testing.T, version int) *sql.DB {
	t.Helper()
	ctx := context.Background()

	container, err := postgres.Run(ctx, fmt.Sprintf("postgres:%d", version),
		postgres.WithDatabase("app"),
		postgres.WithUsername("postgres"),
		postgres.WithPassword("pg"),
		postgres.BasicWaitStrategies(),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(container) })

	url, err := container.ConnectionString(ctx, "sslmode=disable")
	require.NoError(t, err)

	db, err := sql.Open("postgres", url)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	require.NoError(t, db.Ping())
	return db
}

func TestCollectAgainstServer(t *testing.T) {
	t.Parallel()

	for _, version := range integrationVersions {
		t.Run(fmt.Sprintf("pg%d", version), func(t *testing.T) {
			t.Parallel()
			collectAndVerify(t, startPostgres(t, version))
		})
	}
}

// collectAndVerify seeds the passed database, snapshots it, and checks the validity of the snapshot.
func collectAndVerify(t *testing.T, db *sql.DB) {
	ctx := context.Background()

	_, err := db.ExecContext(ctx, seedDDL)
	require.NoError(t, err)

	var serverVersionNum int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT current_setting('server_version_num')::int").Scan(&serverVersionNum))
	if serverVersionNum >= 180000 {
		// NOT ENFORCED exists only on 18, and is the only way to see conenforced carry anything but true.
		// A VIRTUAL generated column is 18-only too, and is the other half of attgenerated.
		_, err = db.ExecContext(ctx, `SET search_path TO `+testSchema+`;
			ALTER TABLE orders ADD CONSTRAINT orders_code_check CHECK (code <> '') NOT ENFORCED;
			ALTER TABLE computed ADD COLUMN virtual_total numeric(10,2) GENERATED ALWAYS AS (base * 3) VIRTUAL;`)
		require.NoError(t, err)
	}

	preview, err := Collect(ctx, db, CollectOptions{Source: SourcePreview, PIT: PITPre})
	require.NoError(t, err)

	prod, err := Collect(ctx, db, CollectOptions{Source: SourceProd, PIT: PITPre})
	require.NoError(t, err)

	version := preview.Header.Version
	t.Logf("collected against PostgreSQL %s (%d)", version, preview.Header.ServerVersionNum)
	require.True(t, version.IsSupported(), "unsupported server version %s", version)

	t.Run("header", func(t *testing.T) {
		assert.NotEmpty(t, preview.Header.Database)
		assert.NotEmpty(t, preview.Header.SearchPath)
		assert.NotEmpty(t, preview.Header.TimeZone)
		assert.False(t, preview.Header.FromReplica)
		assert.Positive(t, preview.Header.StatsWindowSeconds)
	})

	t.Run("routing", func(t *testing.T) {
		// The preview carries the schema and its live tuples, production carries the activity.
		assert.True(t, preview.Has("S-02"))
		assert.True(t, preview.Has("S-17"))
		assert.True(t, prod.Has("S-17"))
		assert.False(t, prod.Has("S-02"))
		assert.NotEmpty(t, prod.TableStats)
		assert.Empty(t, prod.Relations)
	})

	t.Run("scope excludes system schemas", func(t *testing.T) {
		for _, rel := range preview.Relations {
			assert.NotEqual(t, "information_schema", rel.Namespace)
			assert.NotContains(t, rel.Namespace, "pg_")
		}
	})

	t.Run("inheritance edges", func(t *testing.T) {
		events, _ := findRelation(preview, "events")
		defaultPart, _ := findRelation(preview, "events_default")
		legacyParent, _ := findRelation(preview, "legacy_parent")

		var sawDefault, sawLegacy bool
		for _, edge := range preview.Inherits {
			if edge.Parent == events.OID && edge.Child == defaultPart.OID {
				sawDefault = true
				assert.True(t, edge.IsDefaultPartition)
				assert.True(t, edge.ParentIsPartitioned)
			}
			if edge.Parent == legacyParent.OID {
				sawLegacy = true
				// Classic inheritance has no partition bound at all.
				assert.False(t, edge.IsDefaultPartition)
				assert.False(t, edge.ParentIsPartitioned)
			}
		}
		assert.True(t, sawDefault, "default partition edge missing")
		assert.True(t, sawLegacy, "classic inheritance edge missing")

		// A partitioned index is tied to its partitions' indexes by pg_inherits too.
		index, _ := findRelation(preview, "metrics_at_idx")
		var indexEdges int
		for _, edge := range preview.Inherits {
			if edge.Parent == index.OID {
				indexEdges++
				assert.True(t, edge.ParentIsPartitioned)
			}
		}
		assert.Equal(t, 2, indexEdges, "one edge per direct partition of metrics")
	})

	t.Run("cloned foreign keys", func(t *testing.T) {
		metrics, _ := findRelation(preview, "metrics")
		leaf, _ := findRelation(preview, "metrics_default_a")

		var original Constraint
		for _, constraint := range preview.Constraints {
			if constraint.RelID == metrics.OID && constraint.Type == "f" {
				original = constraint
			}
		}
		require.NotZero(t, original.OID)
		assert.Zero(t, original.ParentID, "the key written on metrics is an original")
		for _, constraint := range preview.Constraints {
			if constraint.RelID == leaf.OID && constraint.Type == "f" {
				assert.NotZero(t, constraint.ParentID, "the leaf's key is a clone")
			}
		}
	})

	t.Run("statistics target normalizes across versions", func(t *testing.T) {
		orders, ok := findRelation(preview, "orders")
		require.True(t, ok)

		// -1 on PG 15/16 and NULL on 17/18 both mean "database default".
		id, ok := findColumn(preview, orders.OID, "id")
		require.True(t, ok)
		assert.Nil(t, id.StatsTarget)

		status, ok := findColumn(preview, orders.OID, "status")
		require.True(t, ok)
		require.NotNil(t, status.StatsTarget)
		assert.Equal(t, int32(500), *status.StatsTarget)
	})

	t.Run("generated columns record how they are stored", func(t *testing.T) {
		computed, ok := findRelation(preview, "computed")
		require.True(t, ok)

		base, ok := findColumn(preview, computed.OID, "base")
		require.True(t, ok)
		assert.Empty(t, base.Generated, "a plain column is generated by nothing")

		stored, ok := findColumn(preview, computed.OID, "stored_total")
		require.True(t, ok)
		assert.Equal(t, "s", stored.Generated)

		// VIRTUAL is 18-only, and is what makes SET EXPRESSION a metadata change ⟨R-AT-SETEXPR⟩.
		virtual, ok := findColumn(preview, computed.OID, "virtual_total")
		if version < pgcontract.Version18 {
			assert.False(t, ok, "a virtual generated column cannot exist before 18")
			return
		}
		require.True(t, ok)
		assert.Equal(t, "v", virtual.Generated)
	})

	t.Run("constraints", func(t *testing.T) {
		orders, _ := findRelation(preview, "orders")
		users, _ := findRelation(preview, "users")

		var check, foreignKey Constraint
		for _, c := range preview.Constraints {
			if c.RelID == orders.OID && c.Name == "orders_total_check" {
				check = c
			}
			if c.RelID == orders.OID && c.Type == "f" {
				foreignKey = c
			}
		}

		require.NotZero(t, check.OID)
		assert.Equal(t, "c", check.Type)
		assert.False(t, check.Validated, "NOT VALID constraint must not read as validated")
		assert.Contains(t, check.Def, "NOT VALID")
		// conenforced does not exist before 18, and every constraint there is
		// enforced by definition.
		assert.True(t, check.Enforced)
		assert.False(t, check.Period)

		require.NotZero(t, foreignKey.OID)
		assert.Equal(t, users.OID, foreignKey.ForeignRelID)
		assert.NotEmpty(t, foreignKey.Key)
		assert.NotEmpty(t, foreignKey.ForeignKey)

		// NOT NULL became a real constraint row in 18. Before that, nullability lives only in S-03.attnotnull.
		var notNullConstraints, unenforced int
		for _, c := range preview.Constraints {
			if c.RelID == users.OID && c.Type == "n" {
				notNullConstraints++
			}
			if c.RelID == orders.OID && !c.Enforced {
				unenforced++
			}
		}
		if version >= 18 {
			assert.Positive(t, notNullConstraints, "PG 18 records NOT NULL as a constraint")
			assert.Equal(t, 1, unenforced, "the NOT ENFORCED constraint must read as unenforced")
		} else {
			assert.Zero(t, notNullConstraints, "NOT NULL is not a constraint before PG 18")
			assert.Zero(t, unenforced, "every constraint is enforced before PG 18")
		}
	})

	t.Run("defaults record dependency for user functions", func(t *testing.T) {
		orders, _ := findRelation(preview, "orders")
		code, _ := findColumn(preview, orders.OID, "code")

		var userDefined ColumnDefault
		for _, d := range preview.Defaults {
			if d.RelID == orders.OID && d.Num == code.Num {
				userDefined = d
			}
		}

		// This work only for user-created functions, pinned functions does not appear in the dependencies.
		assert.Contains(t, userDefined.Expr, "next_code()")
		assert.Len(t, userDefined.ReferencedProcs, 1)
	})

	t.Run("indexes", func(t *testing.T) {
		orders, _ := findRelation(preview, "orders")

		var partial Index
		for _, idx := range preview.Indexes {
			if idx.RelID != orders.OID {
				continue
			}
			if idx.Predicate != "" {
				partial = idx
			}
			assert.True(t, idx.IsValid, "seed indexes are all valid")
		}
		require.NotZero(t, partial.IndexRelID)
		assert.Contains(t, partial.Predicate, "status")
		assert.NotEmpty(t, partial.Columns)
	})

	t.Run("types and domains", func(t *testing.T) {
		var mood, domain Type
		for _, typ := range preview.Types {
			if typ.Namespace == testSchema && typ.Name == "mood" {
				mood = typ
			}
			if typ.Namespace == testSchema && typ.Name == "positive_int" {
				domain = typ
			}
		}

		require.NotZero(t, mood.OID)
		assert.Equal(t, "e", mood.Type)
		assert.Equal(t, []string{"sad", "ok", "happy"}, mood.EnumLabels)

		require.NotZero(t, domain.OID)
		assert.Equal(t, "d", domain.Type)
		assert.Equal(t, 1, domain.DomainConstraints)

		// Reference data is captured whole, built-in types included.
		var sawBuiltin bool
		for _, typ := range preview.Types {
			if typ.Namespace == "pg_catalog" && typ.Name == "int8" {
				sawBuiltin = true
			}
		}
		assert.True(t, sawBuiltin, "built-in types must be captured as reference data")
	})

	t.Run("triggers exclude internal ones", func(t *testing.T) {
		orders, _ := findRelation(preview, "orders")

		names := []string{}
		for _, trigger := range preview.Triggers {
			if trigger.RelID == orders.OID {
				names = append(names, trigger.Name)
			}
		}
		// The FK on orders installs internal triggers; only the user ones show.
		assert.ElementsMatch(t, []string{"orders_bump", "orders_audit"}, names)
	})

	t.Run("view dependencies keep the column", func(t *testing.T) {
		users, _ := findRelation(preview, "users")
		view, _ := findRelation(preview, "active_users")

		var sawColumnEdge bool
		for _, dep := range preview.ViewDeps {
			if dep.DependentRelID == view.OID && dep.ReferencedRelID == users.OID && dep.ReferencedAttNum > 0 {
				sawColumnEdge = true
			}
		}
		assert.True(t, sawColumnEdge, "The view dependencies edge should be in the snapshot")
	})

	t.Run("production measures its own sizes", func(t *testing.T) {
		var users, events TableStat
		for _, stat := range prod.TableStats {
			switch {
			case stat.Namespace == testSchema && stat.Name == "users":
				users = stat
			case stat.Namespace == testSchema && stat.Name == "events":
				events = stat
			}
		}

		require.NotZero(t, users.RelID)
		assert.Positive(t, users.HeapBytes)
		assert.Greater(t, users.TotalBytes, users.HeapBytes, "the total folds in the index and the toast")

		// pg_stat_user_tables carries partitioned parents, and they report 0 here too.
		require.NotZero(t, events.RelID)
		assert.Zero(t, events.TotalBytes)
	})

	t.Run("collations", func(t *testing.T) {
		labels, ok := findRelation(preview, "labels")
		require.True(t, ok)
		name, _ := findColumn(preview, labels.OID, "name")
		weight, _ := findColumn(preview, labels.OID, "weight")

		byOID := map[OID]Collation{}
		for _, c := range preview.Collations {
			byOID[c.OID] = c
		}
		// Reference data, captured whole: the built-ins a user column can point at are there.
		assert.NotEmpty(t, preview.Collations)
		var sawBuiltin bool
		for _, c := range preview.Collations {
			if c.Namespace == "pg_catalog" && c.Name == "C" {
				sawBuiltin = true
			}
		}
		assert.True(t, sawBuiltin)

		// A user collation resolves through the same table as a built-in one.
		userCollation, ok := byOID[name.Collation]
		require.True(t, ok, "the column's collation must resolve")
		assert.Equal(t, testSchema, userCollation.Namespace)
		assert.Equal(t, "case_sensitive", userCollation.Name)

		// A non-collatable column carries no collation at all.
		assert.Zero(t, weight.Collation)

		var index Index
		for _, i := range preview.Indexes {
			if i.RelID == labels.OID {
				index = i
			}
		}
		require.NotZero(t, index.IndexRelID)
		// indcollation is an oidvector like indkey: one entry per column, in the same order,
		// and 0 wherever the column is not collatable.
		require.Len(t, index.Collations, len(index.Columns))
		assert.Equal(t, name.Collation, index.Collations[0])
		assert.Zero(t, index.Collations[1])
	})

	t.Run("relkinds", func(t *testing.T) {
		kinds := map[string]bool{}
		for _, rel := range preview.Relations {
			if rel.Namespace == testSchema {
				kinds[rel.Kind] = true
			}
		}
		for _, kind := range []string{"r", "p", "i", "I", "v", "m", "S"} {
			assert.True(t, kinds[kind], "relkind %q missing from the inventory", kind)
		}
	})

	t.Run("S-21 extended statistics", func(t *testing.T) {
		require.Len(t, preview.ExtStats, 1)
		assert.Equal(t, "labels_stats", preview.ExtStats[0].Name)
		assert.Equal(t, testSchema, preview.ExtStats[0].Namespace)

		labels, found := findRelation(preview, "labels")
		require.True(t, found)
		assert.Equal(t, labels.OID, preview.ExtStats[0].RelID)
	})

	t.Run("reference data", func(t *testing.T) {
		assert.NotEmpty(t, preview.Procs)
		assert.NotEmpty(t, preview.Casts)
		assert.NotEmpty(t, preview.Operators)
		assert.NotEmpty(t, preview.Settings)
		assert.NotEmpty(t, preview.Roles)
	})

	if os.Getenv("APERCU_UPDATE_FIXTURES") == "" {
		return
	}
	require.NoError(t, os.MkdirAll("testdata", 0o755))
	for _, snapshot := range []*Snapshot{preview, prod} {
		path := filepath.Join("testdata", fmt.Sprintf("snapshot_pg%s_%s.json.gz", version, snapshot.Source))
		require.NoError(t, snapshot.WriteJSON(path))
		t.Logf("wrote fixture %s", path)
	}
}

package pgclassify_test

import (
	"testing"

	"apercu-cli/internal/pgcatalog"
	"apercu-cli/internal/pgcontract"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// namesOf is the table names of relations handed out by key.
func namesOf(t *testing.T, state *pgcatalog.State, keys []pgcatalog.RelationKey) []string {
	t.Helper()
	var out []string
	for _, key := range keys {
		relation, ok := state.RelationByKey(key)
		require.True(t, ok, key.String())
		out = append(out, relation.Name.Table)
	}
	return out
}

// viewsOn is the names of the views built directly on a relation.
func viewsOn(t *testing.T, state *pgcatalog.State, relation string) []string {
	t.Helper()
	info := state.Resolve(relationName(relation), nil)
	require.True(t, info.Exists(), relation)
	return namesOf(t, state, state.ViewDependents(info.Key()))
}

// sourcesOf is the names of the relations a view reads.
func sourcesOf(t *testing.T, state *pgcatalog.State, view string) []string {
	t.Helper()
	info := state.Resolve(relationName(view), nil)
	require.True(t, info.Exists(), view)
	return namesOf(t, state, state.ViewSources(info.Key()))
}

// A view or a materialized view the migration defines reads the relations of its query, a CREATE OR REPLACE trades
// them for the new query's, and a CASCADE that drops what a view reads takes the view along, with every view built
// on it.
func TestViewsOfTheMigration(t *testing.T) {
	t.Parallel()

	t.Run("a created view reads the relations of its query", func(t *testing.T) {
		t.Parallel()
		state := stateAfter(t, "CREATE VIEW v AS SELECT o.id FROM orders o JOIN users u ON u.id = o.user_id; "+
			"CREATE MATERIALIZED VIEW m AS SELECT id FROM v")
		assert.ElementsMatch(t, []string{"orders", "users"}, sourcesOf(t, state, "v"))
		assert.Equal(t, []string{"v"}, sourcesOf(t, state, "m"))
		assert.ElementsMatch(t, []string{"order_totals", "v"}, viewsOn(t, state, "orders"))
		assert.ElementsMatch(t, []string{"active_users", "v"}, viewsOn(t, state, "users"))
		assert.Equal(t, []string{"m"}, viewsOn(t, state, "v"))
	})

	t.Run("CREATE OR REPLACE trades a snapshot view's sources for the new query's", func(t *testing.T) {
		t.Parallel()
		state := stateAfter(t, "CREATE OR REPLACE VIEW active_users AS SELECT id, status AS email FROM orders")
		assert.Equal(t, []string{"orders"}, sourcesOf(t, state, "active_users"))
		assert.Empty(t, viewsOn(t, state, "users"))
		assert.ElementsMatch(t, []string{"order_totals", "active_users"}, viewsOn(t, state, "orders"))
	})

	t.Run("a dropped view is built on nothing", func(t *testing.T) {
		t.Parallel()
		state := stateAfter(t, "CREATE VIEW v AS SELECT id FROM users; DROP VIEW active_users; DROP VIEW v")
		assert.Empty(t, viewsOn(t, state, "users"))
	})

	t.Run("DROP TABLE CASCADE takes the views built on its views", func(t *testing.T) {
		t.Parallel()
		state := stateAfter(t, "CREATE VIEW v AS SELECT id FROM active_users; "+
			"CREATE MATERIALIZED VIEW m AS SELECT id FROM v; DROP TABLE users CASCADE")
		noRelation(t, state, "active_users")
		noRelation(t, state, "v")
		noRelation(t, state, "m")
	})

	t.Run("DROP TABLE CASCADE takes the views the migration built on a table it created", func(t *testing.T) {
		t.Parallel()
		state := stateAfter(t, "CREATE TABLE t (a int); CREATE VIEW v AS SELECT a FROM t; DROP TABLE t CASCADE")
		noRelation(t, state, "v")
	})

	t.Run("DROP VIEW CASCADE takes the views built on it", func(t *testing.T) {
		t.Parallel()
		state := stateAfter(t, "CREATE VIEW v AS SELECT id FROM active_users; DROP VIEW active_users CASCADE")
		noRelation(t, state, "v")
	})

	t.Run("DROP COLUMN CASCADE takes the views reading the column and the ones built on them", func(t *testing.T) {
		t.Parallel()
		state := stateAfter(t, "CREATE VIEW v AS SELECT id FROM active_users; "+
			"ALTER TABLE users RENAME COLUMN email TO mail; ALTER TABLE users DROP COLUMN mail CASCADE; "+
			"ALTER TABLE orders DROP COLUMN status CASCADE")
		noRelation(t, state, "active_users")
		noRelation(t, state, "v")
		assert.True(t, state.Resolve(relationName("order_totals"), nil).Exists(), "order_totals does not read status")
	})
}

// The rules read the views as the migration left them.
func TestRulesReadTheMigrationsViews(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		script string
		code   pgcontract.Code
		// named and absent are relations of the schema the last statement has to name, or must not.
		named, absent []string
	}{
		{name: "REFRESH reads the sources of a matview the migration created",
			script: "CREATE MATERIALIZED VIEW m AS SELECT id FROM orders; REFRESH MATERIALIZED VIEW m",
			code:   "R-OB-REFRESHMV", named: []string{"orders"}},
		{name: "REFRESH reads the sources a CREATE OR REPLACE left",
			script: "CREATE VIEW v AS SELECT id FROM users; CREATE MATERIALIZED VIEW m AS SELECT id FROM v; " +
				"CREATE OR REPLACE VIEW v AS SELECT id FROM orders; REFRESH MATERIALIZED VIEW m",
			code: "R-OB-REFRESHMV", named: []string{"v"}},
		{name: "DROP TABLE CASCADE reaches the views built on its views",
			script: "CREATE VIEW v AS SELECT id FROM active_users; DROP TABLE users CASCADE",
			code:   "R-TB-DROP", named: []string{"active_users", "v"}},
		{name: "DROP TABLE CASCADE leaves a view CREATE OR REPLACE took off the table",
			script: "CREATE OR REPLACE VIEW active_users AS SELECT id, status AS email FROM orders; DROP TABLE users CASCADE",
			code:   "R-TB-DROP", absent: []string{"active_users"}},
		{name: "DROP TABLE CASCADE leaves a view the migration dropped",
			script: "DROP VIEW active_users; DROP TABLE users CASCADE",
			code:   "R-TB-DROP", absent: []string{"active_users"}},
		{name: "DROP VIEW CASCADE reaches the views the migration built on it",
			script: "CREATE VIEW v AS SELECT id FROM active_users; DROP VIEW active_users CASCADE",
			code:   "R-OB-DROPVIEW", named: []string{"v"}},
		{name: "DROP COLUMN reaches the views built on the views reading it",
			script: "CREATE VIEW v AS SELECT id FROM active_users; ALTER TABLE users DROP COLUMN email CASCADE",
			code:   "R-AT-DROPCOL", named: []string{"active_users", "v"}},
		{name: "DROP COLUMN leaves a view CREATE OR REPLACE took off the table",
			script: "CREATE OR REPLACE VIEW active_users AS SELECT id, status AS email FROM orders; " +
				"ALTER TABLE users DROP COLUMN email",
			code: "R-AT-DROPCOL", absent: []string{"active_users"}},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			assertLastTargets(t, testCase.script, testCase.code, testCase.named, testCase.absent)
		})
	}
}

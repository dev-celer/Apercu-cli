package pgparse

import (
	"strings"
	"testing"

	"apercu-cli/internal/pgcontract"
	"apercu-cli/internal/pgparse/ir"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSplit covers what makes the scanner necessary: a proxy event can hold several statements,
// and a semicolon inside a comment or a dollar-quoted body is not a boundary.
func TestSplit(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		sql  string
		want []string
	}{
		{
			name: "several statements in one event",
			sql:  "BEGIN; ALTER TABLE t ADD COLUMN a int; COMMIT;",
			want: []string{"BEGIN", "ALTER TABLE t ADD COLUMN a int", "COMMIT"},
		},
		{
			name: "a semicolon inside a line comment is not a boundary",
			sql:  "ALTER TABLE t -- drop it; really\nADD COLUMN a int;",
			want: []string{"ALTER TABLE t -- drop it; really\nADD COLUMN a int"},
		},
		{
			name: "a semicolon inside a dollar-quoted body is not a boundary",
			sql:  "CREATE FUNCTION f() RETURNS int AS $$ BEGIN; RETURN 1; END $$ LANGUAGE plpgsql; SELECT 1",
			want: []string{"CREATE FUNCTION f() RETURNS int AS $$ BEGIN; RETURN 1; END $$ LANGUAGE plpgsql", "SELECT 1"},
		},
		{
			name: "a semicolon inside a string literal is not a boundary",
			sql:  "INSERT INTO t VALUES ('a;b'); SELECT 1",
			want: []string{"INSERT INTO t VALUES ('a;b')", "SELECT 1"},
		},
		{
			name: "empty statements are dropped",
			sql:  ";;  ;;",
			want: []string{},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, Split(tc.sql))
		})
	}
}

// TestParseSplitsEvent checks that Parse works at the level the proxy delivers: one event in,
// one IR per statement out, each keeping the text it came from.
func TestParseSplitsEvent(t *testing.T) {
	t.Parallel()

	statements := Parse("BEGIN; ALTER TABLE t ADD COLUMN a int; COMMIT")
	require.Len(t, statements, 3)

	assert.Equal(t, pgcontract.Command("BEGIN"), statements[0].Command)
	assert.Equal(t, pgcontract.Command("ALTER TABLE"), statements[1].Command)
	assert.Equal(t, "ALTER TABLE t ADD COLUMN a int", statements[1].RawSQL)
	assert.Equal(t, pgcontract.Command("COMMIT"), statements[2].Command)
}

// TestUnparseableFailsSafe is S-FAILSAFE for the parser: a statement nothing understands still
// produces a record, because the migration will run it either way.
func TestUnparseableFailsSafe(t *testing.T) {
	t.Parallel()

	statement := ParseOne("ALTER TABLE t DO SOMETHING WEIRD")
	assert.False(t, statement.Parsed())
	assert.NotEmpty(t, statement.Unparsed)
	assert.Equal(t, "ALTER TABLE t DO SOMETHING WEIRD", statement.RawSQL)
	assert.Empty(t, statement.Relations)
}

// TestUnmodelledStatementKeepsItsName covers the other fail-safe direction: a statement the IR
// does not model parses fine and is named, rather than reported as broken.
func TestUnmodelledStatementKeepsItsName(t *testing.T) {
	t.Parallel()

	statement := ParseOne("CREATE FUNCTION f() RETURNS int AS 'SELECT 1' LANGUAGE sql")
	assert.True(t, statement.Parsed())
	assert.Equal(t, pgcontract.Command("CREATE FUNCTION"), statement.Command)
}

// TestMinVersion is what §8 reads: the oldest server that accepts everything the statement uses.
func TestMinVersion(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		sql  string
		want pgcontract.Version
	}{
		{"plain syntax runs everywhere", "ALTER TABLE t ADD COLUMN a int", pgcontract.Version15},
		{"SET STORAGE DEFAULT needs 16", "ALTER TABLE t ALTER COLUMN c SET STORAGE DEFAULT", pgcontract.Version16},
		{"SET EXPRESSION needs 17", "ALTER TABLE t ALTER COLUMN c SET EXPRESSION AS (a)", pgcontract.Version17},
		{"NOT ENFORCED needs 18", "ALTER TABLE t ADD CONSTRAINT c CHECK (x) NOT ENFORCED", pgcontract.Version18},
		{"the strictest construct wins", "ALTER TABLE t ALTER COLUMN c SET STORAGE DEFAULT, ADD CONSTRAINT c2 CHECK (x) NOT ENFORCED", pgcontract.Version18},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, ParseOne(tc.sql).MinVersion())
		})
	}
}

// TestOnlyIsPerRelation guards R-AT-001's input: ONLY suppresses expansion for the relation it
// was written on and for no other.
func TestOnlyIsPerRelation(t *testing.T) {
	t.Parallel()

	statement := ParseOne("TRUNCATE TABLE ONLY a, b")
	require.Len(t, statement.Relations, 2)
	assert.True(t, statement.Relations[0].Only)
	assert.False(t, statement.Relations[1].Only)
}

// TestUnqualifiedNamesStayUnqualified: resolving against the search_path is C-01's job, and the
// path in force is a property of where the statement sits in the file, not of the statement.
func TestUnqualifiedNamesStayUnqualified(t *testing.T) {
	t.Parallel()

	statement := ParseOne("ALTER TABLE t ADD COLUMN a int")
	require.Len(t, statement.Relations, 1)
	assert.Empty(t, statement.Relations[0].Name.Schema)
	assert.Equal(t, "t", statement.Relations[0].Name.Table)

	qualified := ParseOne("ALTER TABLE s.t ADD COLUMN a int")
	assert.Equal(t, "s", qualified.Relations[0].Name.Schema)
}

// TestObjectNamesKeepTheirParts covers the clauses that name something which is not a relation:
// a type, a domain, an extended statistics object. They carry a qualified name that has nowhere
// to go in Relations, and it is kept in parts rather than joined, because an identifier may hold
// a dot of its own and joining makes the two spellings indistinguishable.
func TestObjectNamesKeepTheirParts(t *testing.T) {
	t.Parallel()

	cases := []struct {
		sql    string
		schema string
		name   string
		render string
	}{
		{`DROP TYPE ct`, "", "ct", "ct"},
		{`DROP TYPE s.ct`, "s", "ct", "s.ct"},
		{`DROP TYPE "my.type"`, "", "my.type", `"my.type"`},
		{`DROP DOMAIN s."odd.one"`, "s", "odd.one", `s."odd.one"`},
		{`DROP STATISTICS "odd.stat"`, "", "odd.stat", `"odd.stat"`},
		{`CREATE STATISTICS s.st ON a, b FROM t`, "s", "st", "s.st"},
		{`ALTER STATISTICS s.st SET STATISTICS 100`, "s", "st", "s.st"},
		{`ALTER TYPE s.e ADD VALUE 'v'`, "s", "e", "s.e"},
		{`ALTER TYPE "my.enum" RENAME VALUE 'a' TO 'b'`, "", "my.enum", `"my.enum"`},
		{`ALTER DOMAIN "my.domain" ADD CONSTRAINT c CHECK (VALUE > 0)`, "", "my.domain", `"my.domain"`},
	}

	for _, testCase := range cases {
		t.Run(testCase.sql, func(t *testing.T) {
			statement := ParseOne(testCase.sql)
			require.Len(t, statement.Subcommands, 1)

			sub := statement.Subcommands[0]
			assert.Equal(t, testCase.schema, sub.Object.Schema, "schema")
			assert.Equal(t, testCase.name, sub.Object.Table, "name")
			assert.Equal(t, testCase.render, sub.ObjectName(), "rendering")
			assert.Empty(t, sub.Name, "the object name belongs in Object, not in Name")
		})
	}
}

// TestSingleLockStatementDecomposition is R-AT-000: the clauses arrive in the order written, and
// the clauses that can never share a statement say so.
func TestSingleLockStatementDecomposition(t *testing.T) {
	t.Parallel()

	statement := ParseOne("ALTER TABLE t ADD COLUMN a int, ALTER COLUMN b SET STATISTICS 100, DROP COLUMN c")
	require.Len(t, statement.Subcommands, 3)
	assert.Equal(t, ir.SubAddColumn, statement.Subcommands[0].Kind)
	assert.Equal(t, ir.SubSetStatistics, statement.Subcommands[1].Kind)
	assert.Equal(t, ir.SubDropColumn, statement.Subcommands[2].Kind)
	for _, sub := range statement.Subcommands {
		assert.False(t, sub.Kind.Exclusive(), "%s should be combinable", sub.Kind)
	}

	exclusive := ParseOne("ALTER TABLE t RENAME TO u")
	require.Len(t, exclusive.Subcommands, 1)
	assert.True(t, exclusive.Subcommands[0].Kind.Exclusive())
}

// TestCommandsAreDistinct: §5 keys its rules on the command, so two statements that take
// different locks must not arrive under the same name.
func TestCommandsAreDistinct(t *testing.T) {
	t.Parallel()

	cases := map[string]pgcontract.Command{
		"ALTER TABLE t RENAME TO u":     "ALTER TABLE RENAME",
		"ALTER INDEX i RENAME TO j":     "ALTER INDEX RENAME",
		"ALTER TABLE t SET SCHEMA s":    "ALTER TABLE SET SCHEMA",
		"VACUUM t":                      "VACUUM",
		"ANALYZE t":                     "ANALYZE",
		"COPY t FROM STDIN":             "COPY FROM",
		"COPY t TO STDOUT":              "COPY TO",
		"SELECT 1":                      "SELECT",
		"SELECT 1 FOR UPDATE":           "SELECT FOR",
		"SET LOCAL lock_timeout = '1s'": "SET LOCAL",
		"SET lock_timeout = '1s'":       "SET",
		"RESET lock_timeout":            "RESET",
	}

	for sql, want := range cases {
		t.Run(sql, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, want, ParseOne(sql).Command)
		})
	}
}

// TestExpressionWalker is what §4.1 stands on: every call an expression can make must be
// reachable, whatever shape it hides in, and a string literal must never look like one.
func TestExpressionWalker(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name  string
		sql   string
		calls []string
	}{
		{"a plain call", "ALTER TABLE t ALTER COLUMN c SET DEFAULT now()", []string{"now"}},
		{"a keyword call resolves to its function", "ALTER TABLE t ALTER COLUMN c SET DEFAULT CURRENT_TIMESTAMP", []string{"now"}},
		{"an operator runs a function too", "ALTER TABLE t ALTER COLUMN c SET DEFAULT 1 + 2", []string{"+"}},
		{"a cast runs a function too", "ALTER TABLE t ALTER COLUMN c SET DEFAULT '1'::int", []string{"pg_catalog.int4"}},
		{"nested through a CASE", "ALTER TABLE t ALTER COLUMN c SET DEFAULT CASE WHEN true THEN random() ELSE 0 END", []string{"random"}},
		{"nested through an array", "ALTER TABLE t ALTER COLUMN c SET DEFAULT ARRAY[gen_random_uuid()]", []string{"gen_random_uuid"}},
		{"nested through COALESCE", "ALTER TABLE t ALTER COLUMN c SET DEFAULT coalesce(clock_timestamp(), now())", []string{"coalesce", "clock_timestamp", "now"}},
		{"a schema-qualified call keeps its schema", "ALTER TABLE t ALTER COLUMN c SET DEFAULT ext.gen()", []string{"ext.gen"}},
		{"a literal that spells a function is still a literal", "ALTER TABLE t ALTER COLUMN c SET DEFAULT 'now()'", nil},
		{"an aggregate's FILTER is not an argument but still runs", "ALTER TABLE t ALTER COLUMN c SET DEFAULT count(*) FILTER (WHERE random() > 0)", []string{"count", ">", "random"}},
		{"an aggregate's ORDER BY runs too", "ALTER TABLE t ALTER COLUMN c SET DEFAULT string_agg(a, ',' ORDER BY random())", []string{"string_agg", "random"}},
		{"an ordering operator is a call", "ALTER TABLE t ALTER COLUMN c SET DEFAULT array_agg(a ORDER BY b USING >)", []string{"array_agg", ">"}},
		{"a window's PARTITION BY runs too", "ALTER TABLE t ALTER COLUMN c SET DEFAULT count(*) OVER (PARTITION BY random())", []string{"count", "random"}},
		{"a window's ORDER BY runs too", "ALTER TABLE t ALTER COLUMN c SET DEFAULT count(*) OVER (ORDER BY random())", []string{"count", "random"}},
		{"a window's frame offset runs too", "ALTER TABLE t ALTER COLUMN c SET DEFAULT count(*) OVER (ORDER BY a ROWS BETWEEN clock_timestamp() PRECEDING AND 1 FOLLOWING)", []string{"count", "clock_timestamp"}},
		{"a named window reaches nothing", "ALTER TABLE t ALTER COLUMN c SET DEFAULT count(*) OVER w", []string{"count"}},
		{"what stands next to a subquery still runs", "ALTER TABLE t ALTER COLUMN c SET DEFAULT (random() IN (SELECT id FROM other))", []string{"random"}},
		{"a subquery comparison names an operator", "ALTER TABLE t ALTER COLUMN c SET DEFAULT (random() = ANY (SELECT id FROM other))", []string{"=", "random"}},
		{"the subquery's own body stays out of reach", "ALTER TABLE t ALTER COLUMN c SET DEFAULT (x IN (SELECT random()))", nil},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			statement := ParseOne(tc.sql)
			require.Len(t, statement.Subcommands, 1)
			require.NotNil(t, statement.Subcommands[0].Expr)

			var got []string
			for _, call := range statement.Subcommands[0].Expr.Calls() {
				got = append(got, strings.Join(call, "."))
			}
			assert.Equal(t, tc.calls, got)
		})
	}
}

// TestExpressionKnowsABareColumnReference is R-AT-TYPE check 1: "USING c" is the no-op form,
// anything else is a rewrite.
func TestExpressionKnowsABareColumnReference(t *testing.T) {
	t.Parallel()

	bare := ParseOne("ALTER TABLE t ALTER COLUMN c TYPE text USING c")
	require.NotNil(t, bare.Subcommands[0].Column)
	assert.True(t, bare.Subcommands[0].Column.Using.IsColumnRef("c"))

	wrapped := ParseOne("ALTER TABLE t ALTER COLUMN c TYPE text USING c::text")
	assert.False(t, wrapped.Subcommands[0].Column.Using.IsColumnRef("c"))

	other := ParseOne("ALTER TABLE t ALTER COLUMN c TYPE text USING d")
	assert.False(t, other.Subcommands[0].Column.Using.IsColumnRef("c"))
}

// TestExpressionSeesSubqueries: a rule that meets one cannot claim to know every relation the
// statement reaches.
func TestExpressionSeesSubqueries(t *testing.T) {
	t.Parallel()

	statement := ParseOne("ALTER TABLE t ADD CONSTRAINT c CHECK (x IN (SELECT id FROM other))")
	require.NotNil(t, statement.Subcommands[0].Constraint)
	assert.True(t, statement.Subcommands[0].Constraint.Expr.HasSubquery())

	// Keeping the tested expression must not make an ordinary comparison look like a subquery.
	plain := ParseOne("ALTER TABLE t ADD CONSTRAINT c CHECK (x IN (1, 2))")
	assert.False(t, plain.Subcommands[0].Constraint.Expr.HasSubquery())
}

// TestExclusionKeepsExpressionElements guards the shape an EXCLUDE constraint usually has. Only
// the bare-column form lands in Columns, so dropping the expression elements would leave the
// constraint looking like it constrains nothing — a false statement, not merely a poorer one.
func TestExclusionKeepsExpressionElements(t *testing.T) {
	t.Parallel()

	columns := constraintOf(t, ParseOne("ALTER TABLE t ADD CONSTRAINT c EXCLUDE USING gist (room WITH =, during WITH &&)"))
	assert.Equal(t, []string{"room", "during"}, columns.Columns)
	assert.Empty(t, columns.KeyExprs)

	exprs := constraintOf(t, ParseOne("ALTER TABLE t ADD CONSTRAINT c EXCLUDE USING gist (tsrange(a, b) WITH &&)"))
	assert.Empty(t, exprs.Columns)
	require.Len(t, exprs.KeyExprs, 1)
	assert.Equal(t, [][]string{{"tsrange"}}, exprs.KeyExprs[0].Calls())

	// The columns an expression element reads stay reachable, which is the whole point of keeping
	// the expression rather than a marker saying one was there.
	var referenced []string
	exprs.KeyExprs[0].Walk(func(e *ir.Expr) bool {
		if e.Kind == ir.ExprColumnRef {
			referenced = append(referenced, e.Literal)
		}
		return true
	})
	assert.Equal(t, []string{"a", "b"}, referenced)

	mixed := constraintOf(t, ParseOne("ALTER TABLE t ADD CONSTRAINT c EXCLUDE USING gist (room WITH =, tsrange(a, b) WITH &&)"))
	assert.Equal(t, []string{"room"}, mixed.Columns)
	assert.Len(t, mixed.KeyExprs, 1)
}

// TestIndexKeepsItsKeyInOrder checks that CREATE INDEX keeps each key element in place, a column or an expression, with
// the name the server would build a generated index name from.
func TestIndexKeepsItsKeyInOrder(t *testing.T) {
	t.Parallel()

	cases := []struct {
		sql         string
		keys, names []string
	}{
		{sql: "CREATE INDEX i ON t (a, lower(b), c)", keys: []string{"a", "", "c"}, names: []string{"a", "lower", "c"}},
		{sql: "CREATE INDEX i ON t ((a::text))", keys: []string{""}, names: []string{"a"}},
		{sql: "CREATE INDEX i ON t ((1::text))", keys: []string{""}, names: []string{"text"}},
		{sql: "CREATE INDEX i ON t ((a + b))", keys: []string{""}, names: []string{""}},
		{sql: "CREATE INDEX i ON t ((CASE WHEN a THEN 1 END))", keys: []string{""}, names: []string{"case"}},
		{sql: "CREATE INDEX i ON t ((s.f(a)), (ROW(a, b)))", keys: []string{"", ""}, names: []string{"f", "row"}},
	}
	for _, testCase := range cases {
		statement := ParseOne(testCase.sql)
		require.Len(t, statement.Subcommands, 1)
		index := statement.Subcommands[0].Index
		require.NotNil(t, index, testCase.sql)
		assert.Equal(t, testCase.keys, index.Keys, testCase.sql)
		assert.Equal(t, testCase.names, index.Names, testCase.sql)
		expressions := 0
		for _, key := range testCase.keys {
			if key == "" {
				expressions++
			}
		}
		assert.Len(t, index.Exprs, expressions, testCase.sql)
	}
}

func TestIdentityKeepsItsSequenceName(t *testing.T) {
	t.Parallel()

	cases := []struct{ sql, sequence string }{
		{sql: "CREATE TABLE t (a int GENERATED ALWAYS AS IDENTITY (SEQUENCE NAME s.t_seq))", sequence: "s.t_seq"},
		{sql: "CREATE TABLE t (a int GENERATED BY DEFAULT AS IDENTITY (START WITH 10))", sequence: ""},
		{sql: "ALTER TABLE t ADD COLUMN a int GENERATED ALWAYS AS IDENTITY (SEQUENCE NAME t_seq)", sequence: "t_seq"},
	}
	for _, testCase := range cases {
		statement := ParseOne(testCase.sql)
		require.Len(t, statement.Subcommands, 1, testCase.sql)
		column := statement.Subcommands[0].Column
		require.NotNil(t, column, testCase.sql)
		assert.True(t, column.Generated.IsIdentity(), testCase.sql)
		assert.Equal(t, testCase.sequence, column.SequenceName, testCase.sql)
	}
}

func TestLikeKeepsIncludingIdentity(t *testing.T) {
	t.Parallel()

	for sql, identity := range map[string]bool{
		"CREATE TABLE t (LIKE s INCLUDING IDENTITY)": true,
		"CREATE TABLE t (LIKE s INCLUDING ALL)":      true,
		"CREATE TABLE t (LIKE s INCLUDING DEFAULTS)": false,
	} {
		statement := ParseOne(sql)
		require.Len(t, statement.Subcommands, 1, sql)
		assert.Equal(t, identity, statement.Subcommands[0].Flags.LikeIdentity, sql)
	}
}

func TestPartitionByMakesTheNewTablePartitioned(t *testing.T) {
	t.Parallel()

	plain := ParseOne("CREATE TABLE t (a int)")
	require.Len(t, plain.Relations, 1)
	assert.Equal(t, pgcontract.RelationKindTable, plain.Relations[0].Kind)

	parted := ParseOne("CREATE TABLE t (a int) PARTITION BY RANGE (a)")
	require.Len(t, parted.Relations, 1)
	assert.Equal(t, pgcontract.RelationKindPartitionedTable, parted.Relations[0].Kind)

	// A sub-partitioned child is both a partition and a parent, and R-AT-001 reads the parent half.
	sub := ParseOne("CREATE TABLE c PARTITION OF p FOR VALUES FROM (1) TO (2) PARTITION BY RANGE (b)")
	require.NotEmpty(t, sub.Relations)
	assert.Equal(t, pgcontract.RelationKindPartitionedTable, sub.Relations[0].Kind)
}

// TestVariableSetFormsAreDistinct covers what the session context branches on: "SET x = v" writes a
// value, "SET x TO DEFAULT" and "RESET x" restore the P-19 baseline, and the LOCAL half of the
// command says whether the change survives COMMIT.
func TestVariableSetFormsAreDistinct(t *testing.T) {
	t.Parallel()

	cases := []struct {
		sql     string
		command pgcontract.Command
		kind    ir.SubKind
		name    string
		value   string
	}{
		{"SET search_path = a, b", "SET", ir.SubSetVariable, "search_path", "a, b"},
		{"SET SESSION lock_timeout = '5s'", "SET", ir.SubSetVariable, "lock_timeout", "5s"},
		{"SET LOCAL lock_timeout = '5s'", "SET LOCAL", ir.SubSetVariable, "lock_timeout", "5s"},
		{"SET search_path TO DEFAULT", "SET", ir.SubResetVariable, "search_path", ""},
		{"SET LOCAL search_path TO DEFAULT", "SET LOCAL", ir.SubResetVariable, "search_path", ""},
		{"RESET search_path", "RESET", ir.SubResetVariable, "search_path", ""},
		{"RESET ALL", "RESET ALL", ir.SubResetVariable, "", ""},
		{"SET search_path FROM CURRENT", "SET", ir.SubSetVariableCurrent, "search_path", ""},
		{"SET TRANSACTION ISOLATION LEVEL SERIALIZABLE", "SET", ir.SubSetTransaction, "TRANSACTION", ""},
	}

	for _, tc := range cases {
		t.Run(tc.sql, func(t *testing.T) {
			statement := ParseOne(tc.sql)
			require.Len(t, statement.Subcommands, 1)
			assert.Equal(t, tc.command, statement.Command)
			assert.Equal(t, tc.kind, statement.Subcommands[0].Kind)
			assert.Equal(t, tc.name, statement.Subcommands[0].Name)
			assert.Equal(t, tc.value, statement.Subcommands[0].Value)
		})
	}
}

func TestPartitionBound(t *testing.T) {
	t.Parallel()

	attach := ParseOne("ALTER TABLE m ATTACH PARTITION p FOR VALUES FROM (MINVALUE, 1) TO ('2025-01-01', MAXVALUE)")
	require.Len(t, attach.Subcommands, 1)
	bound := attach.Subcommands[0].Bound
	require.NotNil(t, bound)
	assert.Equal(t, "RANGE", bound.Strategy)
	assert.Equal(t, []string{"minvalue", "1"}, []string{bound.From[0].Literal, bound.From[1].Literal})
	assert.Equal(t, []string{"'2025-01-01'", "maxvalue"}, []string{bound.To[0].Literal, bound.To[1].Literal})

	list := ParseOne("CREATE TABLE p PARTITION OF m FOR VALUES IN (NULL, 'a')")
	bound = list.Subcommands[len(list.Subcommands)-1].Bound
	require.NotNil(t, bound)
	assert.Equal(t, "LIST", bound.Strategy)
	assert.Equal(t, []string{"NULL", "'a'"}, []string{bound.In[0].Literal, bound.In[1].Literal})

	def := ParseOne("ALTER TABLE m ATTACH PARTITION p DEFAULT")
	assert.True(t, def.Subcommands[0].Bound.Default)
	assert.Equal(t, "DEFAULT", def.Subcommands[0].Value)

	hash := ParseOne("ALTER TABLE m ATTACH PARTITION p FOR VALUES WITH (MODULUS 2, REMAINDER 0)")
	assert.Equal(t, "HASH", hash.Subcommands[0].Bound.Strategy)
}

func TestOperatorForm(t *testing.T) {
	t.Parallel()

	cases := map[string]string{
		"k = 1":                    "",
		"k IN (1, 2)":              "ANY",
		"k = ANY (ARRAY[1, 2])":    "ANY",
		"k NOT IN (1, 2)":          "ALL",
		"k = ALL (ARRAY[1])":       "ALL",
		"k IS DISTINCT FROM 1":     "DISTINCT",
		"k IS NOT DISTINCT FROM 1": "NOT DISTINCT",
		"k LIKE 'a%'":              "MATCH",
		"k BETWEEN 1 AND 2":        "",
	}
	for condition, form := range cases {
		statement := ParseOne("ALTER TABLE t ADD CHECK (" + condition + ")")
		require.Len(t, statement.Subcommands, 1, condition)
		expr := statement.Subcommands[0].Constraint.Expr
		require.NotNil(t, expr, condition)
		assert.Equal(t, ir.ExprOperator, expr.Kind, condition)
		assert.Equal(t, form, expr.Form, condition)
	}
}

// constraintOf is the constraint of a single-clause statement.
func constraintOf(t *testing.T, s ir.Statement) ir.ConstraintDef {
	t.Helper()
	require.Len(t, s.Subcommands, 1)
	require.NotNil(t, s.Subcommands[0].Constraint)
	return *s.Subcommands[0].Constraint
}

// TestInsertSource: the shape of the rows an INSERT adds, which decides whether its row count can be projected to
// production through one relation.
func TestInsertSource(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		sql  string
		kind ir.InsertSourceKind
		keys [][]string
	}{
		{name: "values", sql: "INSERT INTO t VALUES (1), (2)", kind: ir.InsertValues},
		{name: "default values", sql: "INSERT INTO t DEFAULT VALUES", kind: ir.InsertValues},
		{name: "select without from", sql: "INSERT INTO t SELECT 1, 'a'", kind: ir.InsertValues},
		{name: "one relation", sql: "INSERT INTO t SELECT * FROM s WHERE s.a > 1", kind: ir.InsertSelect},
		{name: "aggregate", sql: "INSERT INTO t SELECT count(*) FROM s", kind: ir.InsertAggregate},
		{name: "cast aggregate", sql: "INSERT INTO t SELECT max(a)::int FROM s JOIN u ON true", kind: ir.InsertAggregate},
		{name: "grouped aggregate", sql: "INSERT INTO t SELECT a, count(*) FROM s GROUP BY a", kind: ir.InsertSelect},
		{name: "window function", sql: "INSERT INTO t SELECT count(*) OVER () FROM s", kind: ir.InsertSelect},
		{name: "joined on equality", sql: "INSERT INTO t SELECT s.a FROM s JOIN u ON s.u_id = u.id LEFT JOIN v x ON x.a = s.a AND x.b = u.b",
			kind: ir.InsertSelect, keys: [][]string{{"id"}, {"a", "b"}}},
		{name: "joined using", sql: "INSERT INTO t SELECT * FROM s JOIN u USING (id)", kind: ir.InsertSelect, keys: [][]string{{"id"}}},
		{name: "unqualified condition", sql: "INSERT INTO t SELECT * FROM s JOIN u ON u_id = id", kind: ir.InsertQuery},
		{name: "inequality", sql: "INSERT INTO t SELECT * FROM s JOIN u ON s.a < u.a", kind: ir.InsertQuery},
		{name: "full join", sql: "INSERT INTO t SELECT * FROM s FULL JOIN u ON s.id = u.id", kind: ir.InsertQuery},
		{name: "natural join", sql: "INSERT INTO t SELECT * FROM s NATURAL JOIN u", kind: ir.InsertQuery},
		{name: "subquery", sql: "INSERT INTO t SELECT * FROM (SELECT * FROM s) q", kind: ir.InsertQuery},
		{name: "several from entries", sql: "INSERT INTO t SELECT * FROM s, u", kind: ir.InsertQuery},
		{name: "union", sql: "INSERT INTO t SELECT * FROM s UNION ALL SELECT * FROM u", kind: ir.InsertQuery},
		{name: "cte", sql: "INSERT INTO t WITH c AS (SELECT * FROM s) SELECT * FROM c", kind: ir.InsertQuery},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			statement := ParseOne(tc.sql)
			require.NotNil(t, statement.Insert)
			assert.Equal(t, tc.kind, statement.Insert.Kind)
			assert.Equal(t, tc.keys, statement.Insert.JoinKeys)
		})
	}

	assert.Nil(t, ParseOne("UPDATE t SET a = 1").Insert, "only an INSERT has a source")
}

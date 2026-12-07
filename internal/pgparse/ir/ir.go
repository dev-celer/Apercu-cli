// Package ir is the intermediate representation of a statement: the parser-independent form every rule reads.
package ir

import (
	"slices"
	"strconv"
	"strings"

	"apercu-cli/helper"
	"apercu-cli/internal/pgcontract"
)

// Statement is the intermediate representation of an SQL statement.
type Statement struct {
	RawSQL string
	// Command is the top-level command, "ALTER TABLE", "CREATE INDEX"...
	Command pgcontract.Command
	// Relations are the relations the statement names literally, in the order it names them.
	Relations []RelationRef
	// Subcommands is the decomposition of a statement that carries a subcommand list.
	Subcommands []Subcommand
	// Flags are the statement-level modifiers a rule branches on.
	Flags Flags
	// Options is the parenthesized option list of VACUUM, ANALYZE, REINDEX, CREATE TABLE...
	Options []Option
	// Features is the version-bound syntax the statement uses.
	Features []Feature
	// Insert is where an INSERT takes its rows from, nil for every other statement.
	Insert   *InsertSource
	Unparsed string
}

// InsertSourceKind is the shape of the rows an INSERT adds, which decides how many it adds on production.
type InsertSourceKind uint8

const (
	// InsertQuery is a query whose row count is not tied to one relation.
	InsertQuery InsertSourceKind = iota
	// InsertValues is a fixed set of rows: VALUES, DEFAULT VALUES or a SELECT without FROM.
	InsertValues
	// InsertAggregate is a SELECT aggregating without GROUP BY, a single row.
	InsertAggregate
	// InsertSelect is a SELECT reading its rows from one relation, joined on equality to the other ones.
	InsertSelect
)

// InsertSource is where an INSERT takes its rows from.
type InsertSource struct {
	Kind InsertSourceKind
	// JoinKeys are, for an InsertSelect, the columns each relation joined to the base one is equated on. The base is
	// the statement's Relations[1], the joined ones follow it in the same order as JoinKeys.
	JoinKeys [][]string
}

// Parsed reports whether the statement produced an IR at all.
func (s Statement) Parsed() bool { return s.Unparsed == "" }

// Uses reports whether the statement carries the given feature.
func (s Statement) Uses(name FeatureName) bool {
	for _, f := range s.Features {
		if f.Name == name {
			return true
		}
	}
	return false
}

// MinVersion is the oldest server that accepts every construct the statement uses.
func (s Statement) MinVersion() pgcontract.Version {
	lowest := pgcontract.MinSupportedVersion
	for _, f := range s.Features {
		if f.Since > lowest {
			lowest = f.Since
		}
	}
	return lowest
}

// RelationRef is a relation as the statement names it. Schema may be empty.
type RelationRef struct {
	Name helper.FullRelationName
	// Kind is what the statement asserts the relation is.
	Kind pgcontract.RelationKind
	// Only records that the statement wrote ONLY, which suppresses recursion to partitions and inheritance children.
	Only bool
	// Alias is the correlation name a DML statement gave the relation, empty otherwise.
	Alias string
}

func (r RelationRef) String() string {
	if r.Only {
		return "ONLY " + r.Name.String()
	}
	return r.Name.String()
}

// Flags are the modifiers that decide which rule applies.
type Flags struct {
	IfExists     bool
	IfNotExists  bool
	Concurrently bool
	Cascade      bool
	OrReplace    bool
	Unique       bool
	// Finalize is ALTER TABLE … DETACH PARTITION … FINALIZE.
	Finalize bool
	// Row is CREATE TRIGGER … FOR EACH ROW, the only kind a partitioned table clones onto its partitions.
	Row bool
	// Nowait is the NOWAIT of LOCK TABLE and of ALTER … ALL IN TABLESPACE.
	Nowait bool
	// Persistence is the TEMP / UNLOGGED a CREATE carries.
	Persistence Persistence
	// WithData records CREATE MATERIALIZED VIEW … WITH [NO] DATA
	WithData bool
	// RestartIdentity is TRUNCATE … RESTART IDENTITY.
	RestartIdentity bool
	// Chain is the AND CHAIN of COMMIT and ROLLBACK, which ends the transaction and starts another one
	Chain bool
	// LikeConstraints and LikeIndexes are the INCLUDING options of a LIKE clause that create constraints.
	LikeConstraints bool
	LikeIndexes     bool
	// LikeGenerated is INCLUDING GENERATED: without it a LIKE copies a generated column as a plain one.
	LikeGenerated bool
	// LikeIdentity is INCLUDING IDENTITY: without it a LIKE copies an identity column as a plain one.
	LikeIdentity bool
}

// Option is one entry of a parenthesised option list: a storage parameter, an attribute option, a VACUUM option.
type Option struct {
	// Namespace may be empty
	Namespace string
	Name      string
	Value     string
}

// Subcommand is one comma-separated clause of an ALTER statement. A statement that carries no
// clause list is represented by a single subcommand describing the whole statement.
type Subcommand struct {
	Kind SubKind
	// Name is the object the clause acts on: a column, a constraint, a trigger, a rule.
	// Empty when the clause acts on the relation as a whole.
	Name string
	// Object is the qualified name of an object that is not the primary relation acted on.
	Object helper.FullRelationName
	// NewName is the target of a RENAME.
	NewName string
	// Column carries the definition of ADD COLUMN and the new type of ALTER COLUMN TYPE.
	Column *ColumnDef
	// Constraint carries the definition of ADD CONSTRAINT and the attributes of ALTER CONSTRAINT.
	Constraint *ConstraintDef
	// Index carries the key of CREATE INDEX.
	Index *IndexDef
	// Relations are the extra relations the clause names.
	Relations []RelationRef
	// Options is the parenthesized list of a SET/RESET clause, empty otherwise.
	Options []Option
	// Expr is the clause's expression: a SET DEFAULT value, a SET EXPRESSION body.
	Expr *Expr
	// Value is the single bare argument the clause's kind implies and that has no better attribute.
	// the tablespace of SET TABLESPACE, the access method of SET ACCESS METHOD, the role of OWNER TO,
	// the mode of SET STORAGE, the method of SET COMPRESSION, the target of SET STATISTICS,
	// the variant of REPLICA IDENTITY, the schema of SET SCHEMA.
	Value string
	// Bound is the partition bound of ATTACH PARTITION and PARTITION OF, nil for every other clause.
	Bound *PartitionBound
	// Flags are the clause's own modifiers.
	Flags Flags
}

// IndexDef is the key of a CREATE INDEX. Its predicate is the clause's Expr.
type IndexDef struct {
	// Keys are the key elements in order: the column each one names, empty for an expression. Exprs are the
	// expressions, in the same order.
	Keys  []string
	Exprs []*Expr
	// Names are the name each key element lends to a generated index name: its column, or the one the server figures
	// for the expression, empty when it figures none.
	Names []string
	// Including are the INCLUDE columns.
	Including []string
}

// ColumnNames is the server's ChooseIndexColumnNames: the names the index's own columns go by, which a generated
// index name is built from and its partitions' indexes inherit. Each key element lends its name, "expr" when it lends
// none, then come the INCLUDE columns; a repeated name gets a number.
func (d *IndexDef) ColumnNames() []string {
	names := make([]string, 0, len(d.Names)+len(d.Including))
	for _, name := range d.Names {
		if name == "" {
			name = "expr"
		}
		names = append(names, name)
	}
	return DistinctNames(append(names, d.Including...))
}

// DistinctNames numbers each name already taken earlier in the list, the way the server keeps an index's column
// names apart.
func DistinctNames(names []string) []string {
	out := make([]string, 0, len(names))
	for _, name := range names {
		candidate := name
		for pass := 1; slices.Contains(out, candidate); pass++ {
			candidate = name + strconv.Itoa(pass)
		}
		out = append(out, candidate)
	}
	return out
}

// IndexColumns is the columns a CREATE INDEX depends on: its key and INCLUDE columns, and those its expressions and
// predicate read. Nil for a clause that is not one.
func (s Subcommand) IndexColumns() []string {
	if s.Index == nil {
		return nil
	}
	columns := []string{}
	add := func(names ...string) {
		for _, name := range names {
			if !slices.Contains(columns, name) {
				columns = append(columns, name)
			}
		}
	}
	for _, key := range s.Index.Keys {
		if key != "" {
			add(key)
		}
	}
	add(s.Index.Including...)
	for _, expr := range append(slices.Clone(s.Index.Exprs), s.Expr) {
		add(expr.Columns()...)
	}
	return columns
}

// PartitionBound is a FOR VALUES clause or DEFAULT, as written.
type PartitionBound struct {
	// Strategy is RANGE, LIST or HASH, and empty for DEFAULT.
	Strategy string
	Default  bool
	// In are the LIST values. NULL is an ExprConst spelled NULL.
	In []Expr
	// From and To are the RANGE bounds, one per key column. MINVALUE and MAXVALUE are column references by those names.
	From []Expr
	To   []Expr
}

// ObjectName renders Object the way the statement wrote it: the schema only when the statement
// qualified it, and a part holding a dot of its own quoted, so that "my.type" and my.type stay
// distinguishable in a message the way they already are in the field.
func (s Subcommand) ObjectName() string {
	if s.Object.Schema == "" {
		return quoteDotted(s.Object.Table)
	}
	return quoteDotted(s.Object.Schema) + "." + quoteDotted(s.Object.Table)
}

func quoteDotted(part string) string {
	if strings.Contains(part, ".") {
		return `"` + part + `"`
	}
	return part
}

// Persistence is the storage durability a CREATE asks for.
type Persistence uint8

const (
	PersistencePermanent Persistence = iota
	PersistenceTemporary
	PersistenceUnlogged
)

func (p Persistence) String() string {
	switch p {
	case PersistenceTemporary:
		return "TEMPORARY"
	case PersistenceUnlogged:
		return "UNLOGGED"
	default:
		return "PERMANENT"
	}
}

// ColumnDef is a column as the statement declares it.
type ColumnDef struct {
	Name string
	Type TypeRef
	// Collation is the COLLATE clause, empty when the statement omitted it.
	Collation []string
	// Constraints are the inline column constraints, in the order written.
	Constraints []ConstraintDef
	// Generated is how the column produces its value.
	Generated Generated
	// GeneratedExpr is the body of GENERATED … AS (…), nil for an identity or plain column.
	GeneratedExpr *Expr
	// SequenceName is an identity's SEQUENCE NAME option, as written, empty when the server picks the name.
	SequenceName string
	// Default is the DEFAULT expression, nil when the column has none.
	Default *Expr
	// Using is the USING expression of ALTER COLUMN TYPE, nil when the statement omitted it.
	Using *Expr
}

// Generated is how a column's value is produced.
type Generated uint8

const (
	GeneratedNone Generated = iota
	// GeneratedStored materialises the expression on disk.
	GeneratedStored
	// GeneratedVirtual computes the expression on read. PG18+.
	GeneratedVirtual
	GeneratedIdentityAlways
	GeneratedIdentityByDefault
)

func (g Generated) String() string {
	switch g {
	case GeneratedStored:
		return "STORED"
	case GeneratedVirtual:
		return "VIRTUAL"
	case GeneratedIdentityAlways:
		return "IDENTITY ALWAYS"
	case GeneratedIdentityByDefault:
		return "IDENTITY BY DEFAULT"
	default:
		return "NONE"
	}
}

// IsIdentity reports whether the column draws its value from a sequence.
func (g Generated) IsIdentity() bool {
	return g == GeneratedIdentityAlways || g == GeneratedIdentityByDefault
}

// TypeRef is a type name as the statement wrote it, resolved to libpg_query's spelling: an
// unqualified "int" arrives as pg_catalog.int4.
type TypeRef struct {
	// Name is the qualified name, schema first.
	Name []string
	// Typmods are the parenthesized arguments as written: {"6"} for timestamp(6), {"10","2"} for numeric(10,2).
	// Empty means the statement gave no precision.
	Typmods []string
	// ArrayBounds is how many array dimensions the type has, 0 for a scalar.
	ArrayBounds int
	// PctType is true for the %TYPE form.
	PctType bool
}

// Base is the type name without its schema.
func (t TypeRef) Base() string {
	if len(t.Name) == 0 {
		return ""
	}
	return t.Name[len(t.Name)-1]
}

// Schema is the type's schema, empty when the statement did not qualify it.
func (t TypeRef) Schema() string {
	if len(t.Name) < 2 {
		return ""
	}
	return strings.Join(t.Name[:len(t.Name)-1], ".")
}

func (t TypeRef) IsZero() bool { return len(t.Name) == 0 }

func (t TypeRef) String() string {
	var b strings.Builder
	b.WriteString(strings.Join(t.Name, "."))
	if len(t.Typmods) > 0 {
		b.WriteString("(" + strings.Join(t.Typmods, ",") + ")")
	}
	b.WriteString(strings.Repeat("[]", t.ArrayBounds))
	return b.String()
}

// ConstraintType is what a constraint enforces.
type ConstraintType uint8

const (
	ConstraintUnknown ConstraintType = iota
	ConstraintNotNull
	ConstraintNull
	ConstraintDefault
	ConstraintCheck
	ConstraintPrimaryKey
	ConstraintUnique
	ConstraintExclusion
	ConstraintForeignKey
	ConstraintIdentity
	ConstraintGenerated
)

var constraintTypeNames = map[ConstraintType]string{
	ConstraintNotNull:    "NOT NULL",
	ConstraintNull:       "NULL",
	ConstraintDefault:    "DEFAULT",
	ConstraintCheck:      "CHECK",
	ConstraintPrimaryKey: "PRIMARY KEY",
	ConstraintUnique:     "UNIQUE",
	ConstraintExclusion:  "EXCLUDE",
	ConstraintForeignKey: "FOREIGN KEY",
	ConstraintIdentity:   "IDENTITY",
	ConstraintGenerated:  "GENERATED",
}

func (c ConstraintType) String() string {
	if name, ok := constraintTypeNames[c]; ok {
		return name
	}
	return "UNKNOWN"
}

// ConstraintDef is a constraint as the statement declares it.
type ConstraintDef struct {
	Name string
	Type ConstraintType
	// Columns are the constrained columns.
	Columns []string
	// Including are the INCLUDE columns of a PRIMARY KEY or UNIQUE.
	Including []string
	// KeyExprs holds the EXCLUDE elements that are expressions rather than bare columns.
	KeyExprs []*Expr
	// KeyNames is what the server calls each EXCLUDE element, columns and expressions in the order written.
	KeyNames []string
	// Expr is the CHECK body or the DEFAULT value, nil for the other kinds.
	Expr *Expr
	// References is the table a FOREIGN KEY points at, zero otherwise.
	References RelationRef
	// ReferencedColumns are the columns on the other side of a FOREIGN KEY.
	ReferencedColumns []string
	// UsingIndex is the index a PRIMARY KEY or UNIQUE adopts instead of building its own.
	// Empty when the constraint builds one.
	UsingIndex string
	// NotValid marks a constraint added without validating the existing rows.
	NotValid bool
	// NotEnforced marks a constraint that is never checked at all. PG18+.
	NotEnforced bool
	// NoInherit stops a CHECK or NOT NULL from reaching inheritance children.
	NoInherit bool
	// Inherit and NoInheritSet record ALTER CONSTRAINT … {INHERIT|NO INHERIT}, PG18+.
	// The second field distinguishes "the clause said INHERIT" from "the clause said nothing".
	Inherit      bool
	NoInheritSet bool
	Deferrable   bool
	InitiallyDef bool
	DeferralSet  bool
	// EnforcementSet records that ALTER CONSTRAINT named ENFORCED or NOT ENFORCED, PG18+.
	EnforcementSet bool
	// WithoutOverlaps is the temporal-key form of a PRIMARY KEY or UNIQUE, PG18+.
	WithoutOverlaps bool
	// Period is the FOREIGN KEY … PERIOD form, PG18+.
	Period bool
	// Storage parameters of the index a PRIMARY KEY or UNIQUE builds, plus its tablespace.
	Options    []Option
	Tablespace string
}

func (c ConstraintDef) Validated() bool { return !c.NotValid && !c.NotEnforced }

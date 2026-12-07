package pgparse

import (
	"cmp"
	"slices"
	"strings"

	"apercu-cli/internal/pgcontract"
	"apercu-cli/internal/pgparse/ir"

	pg_query "github.com/pganalyze/pg_query_go/v6"
)

// normalizeVacuum covers VACUUM and ANALYZE, which the grammar folds into one node. A form that names no relation means "every table".
func normalizeVacuum(stmt *pg_query.VacuumStmt, s ir.Statement) ir.Statement {
	s.Command = "ANALYZE"
	if stmt.IsVacuumcmd {
		s.Command = "VACUUM"
	}
	s.Options = options(stmt.Options)

	for _, rel := range stmt.Rels {
		vacuum, ok := rel.GetNode().(*pg_query.Node_VacuumRelation)
		if !ok {
			continue
		}
		s.Relations = append(s.Relations, relationRef(vacuum.VacuumRelation.Relation))
	}
	return s
}

// normalizeCluster handle the CLUSTER command.
// With no relation it clusters every table that has a marked index.
func normalizeCluster(stmt *pg_query.ClusterStmt, s ir.Statement) ir.Statement {
	s.Command = "CLUSTER"
	s.Options = options(stmt.Params)
	if stmt.Relation != nil {
		s.Relations = []ir.RelationRef{relationRef(stmt.Relation)}
	}
	if stmt.Indexname != "" {
		s.Subcommands = []ir.Subcommand{{Kind: ir.SubClusterOn, Name: stmt.Indexname}}
	}
	return s
}

func normalizeTruncate(stmt *pg_query.TruncateStmt, s ir.Statement) ir.Statement {
	s.Command = "TRUNCATE"
	s.Flags.Cascade = stmt.Behavior == pg_query.DropBehavior_DROP_CASCADE
	s.Flags.RestartIdentity = stmt.RestartSeqs
	s.Relations = rangeRelations(stmt.Relations)
	return s
}

func normalizeLock(stmt *pg_query.LockStmt, s ir.Statement) ir.Statement {
	s.Command = "LOCK"
	s.Flags.Nowait = stmt.Nowait
	s.Relations = rangeRelations(stmt.Relations)
	s.Subcommands = []ir.Subcommand{{Kind: ir.SubUnknown, Value: pgcontract.Lock(stmt.Mode).String()}}
	return s
}

func normalizeCopy(stmt *pg_query.CopyStmt, s ir.Statement) ir.Statement {
	s.Command = "COPY TO"
	if stmt.IsFrom {
		s.Command = "COPY FROM"
	}
	s.Options = options(stmt.Options)
	if stmt.Relation != nil {
		s.Relations = []ir.RelationRef{relationRef(stmt.Relation)}
	}
	s.Relations = append(s.Relations, queryRelations(stmt.Query)...)
	return s
}

func normalizeSelect(stmt *pg_query.SelectStmt, s ir.Statement) ir.Statement {
	s.Command = "SELECT"
	s.Relations = selectRelations(stmt)
	for _, locking := range stmt.LockingClause {
		clause, ok := locking.GetNode().(*pg_query.Node_LockingClause)
		if !ok {
			continue
		}
		s.Command = "SELECT FOR"
		s.Subcommands = append(s.Subcommands, ir.Subcommand{
			Kind:  ir.SubUnknown,
			Value: lockingStrength(clause.LockingClause.Strength),
		})
	}
	return s
}

// insertSource is the shape of the rows an INSERT adds. It never looks past what decides how many rows that is: a
// WHERE clause filters, it does not multiply.
func insertSource(stmt *pg_query.InsertStmt) *ir.InsertSource {
	query, ok := stmt.SelectStmt.GetNode().(*pg_query.Node_SelectStmt)
	if !ok {
		// DEFAULT VALUES.
		return &ir.InsertSource{Kind: ir.InsertValues}
	}
	sel := query.SelectStmt
	source := &ir.InsertSource{Kind: ir.InsertQuery}
	switch {
	case len(sel.ValuesLists) > 0:
		source.Kind = ir.InsertValues
	case sel.Op != pg_query.SetOperation_SETOP_NONE:
	case len(sel.GroupClause) == 0 && slices.ContainsFunc(sel.TargetList, aggregates):
		source.Kind = ir.InsertAggregate
	case len(sel.FromClause) == 0:
		source.Kind = ir.InsertValues
	case sel.WithClause == nil && len(sel.FromClause) == 1:
		if keys, ok := joinKeys(sel.FromClause[0]); ok {
			source.Kind, source.JoinKeys = ir.InsertSelect, keys
		}
	}
	return source
}

// aggregateNames are the built-in aggregates a target list is recognized as aggregating by.
var aggregateNames = map[string]bool{
	"count": true, "sum": true, "min": true, "max": true, "avg": true, "every": true, "bool_and": true, "bool_or": true,
	"string_agg": true, "array_agg": true, "json_agg": true, "jsonb_agg": true, "json_object_agg": true, "jsonb_object_agg": true,
}

// aggregates reports whether a target list entry is an aggregate call, a window function being none.
func aggregates(node *pg_query.Node) bool {
	target, ok := node.GetNode().(*pg_query.Node_ResTarget)
	if !ok {
		return false
	}
	value := target.ResTarget.Val
	if cast, ok := value.GetNode().(*pg_query.Node_TypeCast); ok {
		value = cast.TypeCast.Arg
	}
	call, ok := value.GetNode().(*pg_query.Node_FuncCall)
	if !ok || call.FuncCall.Over != nil {
		return false
	}
	return call.FuncCall.AggStar || aggregateNames[lastName(call.FuncCall.Funcname)]
}

// joinKeys is the columns each relation joined to the base one is equated on, in the order the FROM entry names them.
// It is false unless the entry is one relation, inner or left joined to plain relations on column equalities.
func joinKeys(node *pg_query.Node) ([][]string, bool) {
	switch n := node.GetNode().(type) {
	case *pg_query.Node_RangeVar:
		return nil, true
	case *pg_query.Node_JoinExpr:
		join := n.JoinExpr
		if join.IsNatural || (join.Jointype != pg_query.JoinType_JOIN_INNER && join.Jointype != pg_query.JoinType_JOIN_LEFT) {
			return nil, false
		}
		joined, ok := join.Rarg.GetNode().(*pg_query.Node_RangeVar)
		if !ok {
			return nil, false
		}
		keys, ok := joinKeys(join.Larg)
		if !ok {
			return nil, false
		}
		columns := nameParts(join.UsingClause)
		if len(columns) == 0 {
			columns, ok = equatedColumns(join.Quals, joined.RangeVar)
			if !ok {
				return nil, false
			}
		}
		return append(keys, columns), true
	default:
		return nil, false
	}
}

// equatedColumns is the columns of the joined relation a join condition equates, false unless the condition is only
// column equalities, each one with a side on the joined relation.
func equatedColumns(quals *pg_query.Node, joined *pg_query.RangeVar) ([]string, bool) {
	var conditions []*pg_query.Node
	switch n := quals.GetNode().(type) {
	case *pg_query.Node_BoolExpr:
		if n.BoolExpr.Boolop != pg_query.BoolExprType_AND_EXPR {
			return nil, false
		}
		conditions = n.BoolExpr.Args
	case *pg_query.Node_AExpr:
		conditions = []*pg_query.Node{quals}
	default:
		return nil, false
	}

	ref := relationRef(joined)
	name := cmp.Or(ref.Alias, ref.Name.Table)
	columns := make([]string, 0, len(conditions))
	for _, condition := range conditions {
		equality, ok := condition.GetNode().(*pg_query.Node_AExpr)
		if !ok || equality.AExpr.Kind != pg_query.A_Expr_Kind_AEXPR_OP || lastName(equality.AExpr.Name) != "=" {
			return nil, false
		}
		left, leftOk := qualifiedColumn(equality.AExpr.Lexpr)
		right, rightOk := qualifiedColumn(equality.AExpr.Rexpr)
		if !leftOk || !rightOk {
			return nil, false
		}
		switch {
		case left[0] == name && right[0] != name:
			columns = append(columns, left[1])
		case right[0] == name && left[0] != name:
			columns = append(columns, right[1])
		default:
			return nil, false
		}
	}
	return columns, true
}

// qualifiedColumn is the relation qualifier and the column of a column reference that has one.
func qualifiedColumn(node *pg_query.Node) ([2]string, bool) {
	ref, ok := node.GetNode().(*pg_query.Node_ColumnRef)
	if !ok {
		return [2]string{}, false
	}
	parts := nameParts(ref.ColumnRef.Fields)
	if len(parts) < 2 || parts[len(parts)-1] == "*" {
		return [2]string{}, false
	}
	return [2]string{parts[len(parts)-2], parts[len(parts)-1]}, true
}

func lockingStrength(strength pg_query.LockClauseStrength) string {
	switch strength {
	case pg_query.LockClauseStrength_LCS_FORKEYSHARE:
		return "KEY SHARE"
	case pg_query.LockClauseStrength_LCS_FORSHARE:
		return "SHARE"
	case pg_query.LockClauseStrength_LCS_FORNOKEYUPDATE:
		return "NO KEY UPDATE"
	case pg_query.LockClauseStrength_LCS_FORUPDATE:
		return "UPDATE"
	default:
		return "NONE"
	}
}

func normalizeTransaction(stmt *pg_query.TransactionStmt, s ir.Statement) ir.Statement {
	switch stmt.Kind {
	case pg_query.TransactionStmtKind_TRANS_STMT_BEGIN, pg_query.TransactionStmtKind_TRANS_STMT_START:
		s.Command = "BEGIN"
	case pg_query.TransactionStmtKind_TRANS_STMT_COMMIT:
		s.Command = "COMMIT"
	case pg_query.TransactionStmtKind_TRANS_STMT_ROLLBACK:
		s.Command = "ROLLBACK"
	case pg_query.TransactionStmtKind_TRANS_STMT_ROLLBACK_TO:
		s.Command = "ROLLBACK TO SAVEPOINT"
	case pg_query.TransactionStmtKind_TRANS_STMT_SAVEPOINT:
		s.Command = "SAVEPOINT"
	case pg_query.TransactionStmtKind_TRANS_STMT_RELEASE:
		s.Command = "RELEASE SAVEPOINT"
	case pg_query.TransactionStmtKind_TRANS_STMT_PREPARE:
		s.Command = "PREPARE TRANSACTION"
	case pg_query.TransactionStmtKind_TRANS_STMT_COMMIT_PREPARED:
		s.Command = "COMMIT PREPARED"
	case pg_query.TransactionStmtKind_TRANS_STMT_ROLLBACK_PREPARED:
		s.Command = "ROLLBACK PREPARED"
	default:
		s.Command = "TRANSACTION"
	}

	s.Options = options(stmt.Options)
	s.Flags.Chain = stmt.Chain
	if stmt.SavepointName != "" {
		s.Subcommands = []ir.Subcommand{{Kind: ir.SubUnknown, Name: stmt.SavepointName}}
	}
	return s
}

// normalizeVariableSet handle the SET / RESET variables statement.
func normalizeVariableSet(stmt *pg_query.VariableSetStmt, s ir.Statement) ir.Statement {
	sub := ir.Subcommand{Kind: ir.SubSetVariable, Name: stmt.Name}
	sub.Value = strings.Join(variableValues(stmt.Args), ", ")

	switch stmt.Kind {
	case pg_query.VariableSetKind_VAR_RESET:
		s.Command = "RESET"
		sub.Kind = ir.SubResetVariable
	case pg_query.VariableSetKind_VAR_RESET_ALL:
		s.Command = "RESET ALL"
		sub.Kind = ir.SubResetVariable
	case pg_query.VariableSetKind_VAR_SET_DEFAULT:
		s.Command = "SET"
		if stmt.IsLocal {
			s.Command = "SET LOCAL"
		}
		sub.Kind = ir.SubResetVariable
	default:
		s.Command = "SET"
		if stmt.IsLocal {
			s.Command = "SET LOCAL"
		}
		switch stmt.Kind {
		case pg_query.VariableSetKind_VAR_SET_CURRENT:
			sub.Kind = ir.SubSetVariableCurrent
		case pg_query.VariableSetKind_VAR_SET_MULTI:
			// SET TRANSACTION / SET SESSION CHARACTERISTICS. The grammar files the modes under a
			// parameter named TRANSACTION, which is not a GUC anything tracks.
			sub.Kind = ir.SubSetTransaction
		}
	}
	s.Subcommands = []ir.Subcommand{sub}
	return s
}

func variableValues(args []*pg_query.Node) []string {
	values := make([]string, 0, len(args))
	for _, arg := range args {
		if text := literalText(arg); text != "" {
			values = append(values, strings.Trim(text, "'"))
		}
	}
	return values
}

// rangeRelations converts a list of plain table references.
func rangeRelations(nodes []*pg_query.Node) []ir.RelationRef {
	var refs []ir.RelationRef
	for _, node := range nodes {
		refs = append(refs, fromClauseRelations(node)...)
	}
	return refs
}

// queryRelations lists the relations a nested query reads.
func queryRelations(node *pg_query.Node) []ir.RelationRef {
	if node == nil {
		return nil
	}
	if selectStmt, ok := node.GetNode().(*pg_query.Node_SelectStmt); ok {
		return selectRelations(selectStmt.SelectStmt)
	}
	return nil
}

func selectRelations(stmt *pg_query.SelectStmt) []ir.RelationRef {
	if stmt == nil {
		return nil
	}
	refs := rangeRelations(stmt.FromClause)
	// A set operation keeps its arms in larg/rarg rather than in the FROM clause.
	refs = append(refs, selectRelations(stmt.Larg)...)
	refs = append(refs, selectRelations(stmt.Rarg)...)
	if stmt.WithClause != nil {
		for _, cte := range stmt.WithClause.Ctes {
			if common, ok := cte.GetNode().(*pg_query.Node_CommonTableExpr); ok {
				refs = append(refs, queryRelations(common.CommonTableExpr.Ctequery)...)
			}
		}
	}
	return refs
}

// fromClauseRelations descends a FROM entry, which may be a join tree or a subquery rather than
// a plain table.
func fromClauseRelations(node *pg_query.Node) []ir.RelationRef {
	switch n := node.GetNode().(type) {
	case *pg_query.Node_RangeVar:
		return []ir.RelationRef{relationRef(n.RangeVar)}
	case *pg_query.Node_JoinExpr:
		return append(fromClauseRelations(n.JoinExpr.Larg), fromClauseRelations(n.JoinExpr.Rarg)...)
	case *pg_query.Node_RangeSubselect:
		return queryRelations(n.RangeSubselect.Subquery)
	default:
		return nil
	}
}

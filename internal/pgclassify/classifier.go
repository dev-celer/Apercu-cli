package pgclassify

import (
	"apercu-cli/internal/pgcatalog"
	"apercu-cli/internal/pgclassify/rules"
	"apercu-cli/internal/pgclassify/rules/engine"
	"apercu-cli/internal/pgclassify/session"
	"apercu-cli/internal/pgclassify/shadow"
	"apercu-cli/internal/pgclassify/stmt"
	"apercu-cli/internal/pgclassify/validate"
	"apercu-cli/internal/pgcontract"
	"apercu-cli/internal/pgparse/ir"
)

// Classifier walks a migration in order and produces one record per statement.
type Classifier struct {
	recorder *pgcatalog.Recorder
	session  *session.Session
	shadow   *shadow.Shadow
}

func NewClassifier(catalog *pgcatalog.Catalog) *Classifier {
	recorder := pgcatalog.NewRecorder(catalog)
	return &Classifier{recorder: recorder, session: session.NewSession(catalog), shadow: shadow.New(recorder)}
}

// State is the database as the statements classified so far left it.
func (c *Classifier) State() *pgcatalog.State { return c.recorder.State() }

// Analyze classifies a whole migration.
func (c *Classifier) Analyze(statements []ir.Statement) []pgcontract.StatementAnalysis {
	out := make([]pgcontract.StatementAnalysis, 0, len(statements))
	for _, statement := range statements {
		out = append(out, c.Next(statement))
	}
	return out
}

// Next classifies one statement that had its protocol cycle to itself, and advances the session past it.
func (c *Classifier) Next(statement ir.Statement) pgcontract.StatementAnalysis {
	analysis, _ := c.classify(statement, c.session.Next(statement), -1)
	return analysis
}

// NextInCycle classifies one statement of the given protocol cycle, which touched rowsAffected rows on the preview (-1
// when unknown), and advances the session past it. The view is the statement as the rules saw it, zero when it did
// not parse.
func (c *Classifier) NextInCycle(statement ir.Statement, cycle int, rowsAffected int64) (pgcontract.StatementAnalysis, stmt.View) {
	return c.classify(statement, c.session.NextInCycle(statement, cycle), rowsAffected)
}

// classify produces the record of one statement running under the context the session handed out, and the view the
// rules saw it through.
func (c *Classifier) classify(statement ir.Statement, context session.Context, rowsAffected int64) (pgcontract.StatementAnalysis, stmt.View) {
	analysis := pgcontract.StatementAnalysis{
		RawSQL:        statement.RawSQL,
		TxnGroup:      pgcontract.TxnGroup(context.Group),
		InTransaction: context.InTransaction,
		Command:       statement.Command,
	}
	for _, sub := range statement.Subcommands {
		analysis.Subcommands = append(analysis.Subcommands, sub.Kind.String())
	}
	if !statement.Parsed() {
		c.recorder.MarkBlind()
		return analysis, stmt.View{}
	}

	ruled := c.scope(statement, context)
	ruled.RowsAffected = rowsAffected
	if classify := rules.For(statement.Command); classify != nil {
		findings, errors := classify(ruled)
		analysis.Findings = findings
		analysis.Errors = errors
	}
	c.shadow.Declare(ruled.Scope)

	// Server refusal checks
	refusals := validate.VersionGate(ruled.View)
	analysis.Errors = append(analysis.Errors, refusals...)
	if len(refusals) > 0 {
		analysis.Findings = nil
	}

	ran := !analysis.HasErrors()
	if ran {
		c.shadow.Apply(ruled.Scope)
	}

	collapseStatementLocks(analysis.Findings)
	analysis.Findings = append(analysis.Findings, validate.UnboundedQueue(ruled, analysis.Findings)...)
	analysis.Findings = append(analysis.Findings, validate.UnprovenNullableKey(ruled, analysis.Findings)...)
	analysis.Findings = append(analysis.Findings, validate.MaintenanceStatements(ruled, analysis.Findings)...)
	analysis.Findings = append(analysis.Findings, validate.IndexRenamedAsTable(ruled, analysis.Findings)...)
	analysis.Findings = append(analysis.Findings, validate.PartitionCreatedInPlace(ruled, analysis.Findings)...)
	analysis.Findings = append(analysis.Findings, validate.ExtensionScript(ruled, analysis.Findings)...)
	markCreated(c.State(), analysis.Findings)

	// Drops and renames come last: everything above reads the relations under the names the statement used.
	if ran {
		c.shadow.Retire(ruled.Scope)
	}
	return analysis, ruled.View
}

// markCreated flags the targets the migration created, read like the validators do: after the statement's creations,
// before its drops and renames.
func markCreated(state *pgcatalog.State, findings []pgcontract.Finding) {
	for _, finding := range findings {
		for i, target := range finding.Targets {
			finding.Targets[i].Created = state.CreatedByMigration(target.Relation.Name)
		}
	}
}

// collapseStatementLocks keep the strongest lock for every relation a statement lock.
func collapseStatementLocks(findings []pgcontract.Finding) {
	strongest := map[pgcontract.Relation]pgcontract.Lock{}
	for _, finding := range findings {
		for _, target := range finding.Targets {
			strongest[target.Relation] = pgcontract.MaxLock(strongest[target.Relation], target.Lock)
		}
	}
	for _, finding := range findings {
		for i, target := range finding.Targets {
			finding.Targets[i].Lock = strongest[target.Relation]
		}
	}
}

func (c *Classifier) scope(statement ir.Statement, context session.Context) engine.Scope {
	return engine.Scope{Scope: shadow.Scope{View: stmt.New(c.State(), context, statement)}}
}

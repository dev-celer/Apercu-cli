package shadow

import (
	"slices"

	"apercu-cli/internal/pgcatalog"
	"apercu-cli/internal/pgclassify/session"
	"apercu-cli/internal/pgparse/ir"
)

// A view or a materialized view depends on the relations its query reads, and a CASCADE dropping one of them takes
// the view along, with the views built on it. CREATE OR REPLACE trades the old query's relations for the new one's.
// The server also records which columns a view reads; the overlay keeps the relations alone.

// viewSources records the relations the query of a view or a materialized view the statement defines reads.
func (s *Relations) viewSources(statement ir.Statement, view pgcatalog.RelationInfo, context session.Context) {
	if statement.Command != "CREATE VIEW" && statement.Command != "CREATE MATERIALIZED VIEW" {
		return
	}
	var sources []pgcatalog.RelationKey
	for _, ref := range statement.Relations[1:] {
		if source, ok := s.resolve(ref, context); ok && !slices.Contains(sources, source.Key()) {
			sources = append(sources, source.Key())
		}
	}
	s.recorder.SetViewSources(view.Key(), sources)
}

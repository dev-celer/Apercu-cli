package shadow

import (
	"slices"

	"apercu-cli/internal/pgcatalog"
)

// A view or a materialized view depends on the relations its query reads, and a CASCADE dropping one of them takes
// the view along, with the views built on it. CREATE OR REPLACE trades the old query's relations for the new one's.
// The server also records which columns a view reads; the overlay keeps the relations alone.

// viewSources records the relations the query of a view or a materialized view the statement defines reads.
func (sh *Shadow) viewSources(s Scope, view pgcatalog.RelationInfo) {
	if s.Statement.Command != "CREATE VIEW" && s.Statement.Command != "CREATE MATERIALIZED VIEW" {
		return
	}
	var sources []pgcatalog.RelationKey
	for _, ref := range s.Statement.Relations[1:] {
		if source, ok := resolve(s, ref); ok && !slices.Contains(sources, source.Key()) {
			sources = append(sources, source.Key())
		}
	}
	sh.recorder.SetViewSources(view.Key(), sources)
}

// dropColumnViews drops with a column the views reading it, with what a CASCADE dropping them takes along.
func (sh *Shadow) dropColumnViews(s Scope, table pgcatalog.RelationKey, column string) {
	info, ok := s.State.Column(table, column)
	if !ok || info.Num == 0 {
		return
	}
	for _, dropped := range s.State.DroppedWith(true, s.State.ViewDependentsOfColumn(table, info.Num)...) {
		sh.recorder.Drop(dropped)
	}
}

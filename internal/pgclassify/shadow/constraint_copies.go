package shadow

import (
	"slices"

	"apercu-cli/internal/pgcatalog"
	"apercu-cli/internal/pgcatalog/snapshot"
	"apercu-cli/internal/pgcontract"
	"apercu-cli/internal/pgparse/ir"
)

// inherit gives a new child the copies of what its parent holds, for CREATE TABLE … PARTITION OF, INHERITS and ATTACH.
func (sh *Shadow) inherit(s Scope, parent, child pgcatalog.RelationInfo, partition bool) {
	if !parent.Exists() || !child.Exists() {
		return
	}
	targets := []pgcatalog.RelationInfo{child}
	for _, key := range s.State.PartitionDescendants(child.Key()) {
		if info, ok := s.State.RelationByKey(key); ok {
			targets = append(targets, info)
		}
	}
	for _, constraint := range s.State.Constraints(parent.Key()) {
		inherited := constraint.Kind == "c" || constraint.Kind == "n"
		if constraint.ParentName != "" || (inherited && constraint.NoInherit) || (!inherited && !partition) {
			continue
		}
		label, addition := nameParts(constraint)
		shape := sh.indexShape(s, parent, constraint)
		names := map[pgcatalog.RelationKey]string{parent.Key(): constraint.Name}
		for _, target := range targets {
			name, adopted := sh.equivalentOn(s, target, constraint)
			if !adopted {
				name = sh.copyTo(s, target, constraint, shape, addition, label)
			}
			if name != "" {
				names[target.Key()] = name
			}
		}
		if constraint.BackedByIndex() {
			sh.linkIndexes(s, targets, names)
		}
	}
}

// equivalentOn is the constraint a table already has that gives it what a parent's constraint would, which is what
// an ATTACH adopts instead of creating another.
func (sh *Shadow) equivalentOn(s Scope, table pgcatalog.RelationInfo, parent held) (string, bool) {
	// Before 17 the server matched on the index alone, so a UNIQUE could stand in for a PRIMARY KEY and the other way round.
	matches := func(kind string) bool {
		if kind == parent.Kind {
			return true
		}
		keys := func(k string) bool { return k == "p" || k == "u" }
		return s.Version != pgcontract.VersionUnknown && s.Version < pgcontract.Version17 && keys(kind) && keys(parent.Kind)
	}
	for _, constraint := range s.State.Constraints(table.Key()) {
		if !matches(constraint.Kind) {
			continue
		}
		if constraint.Name == parent.Name || (constraint.Kind != "c" && slices.Equal(constraint.Columns, parent.Columns)) {
			return constraint.Name, true
		}
	}
	return "", false
}

// clone gives the tables below one the copies of a constraint it just received. CHECK and NOT NULL go to every child
// under the parent's name, the others to partitions only: a FOREIGN KEY under the same name, and an index-backed
// constraint under one generated from the partition's own name, like the index behind it.
func (sh *Shadow) clone(s Scope, table pgcatalog.RelationInfo, parent held, addition, label string) {
	var below []pgcatalog.RelationKey
	switch parent.Kind {
	case "c", "n":
		if parent.NoInherit || s.Only() {
			return
		}
		below = s.State.Descendants(table.Key())
	default:
		below = s.State.PartitionDescendants(table.Key())
	}
	shape := sh.indexShape(s, table, parent)
	names := map[pgcatalog.RelationKey]string{table.Key(): parent.Name}
	var targets []pgcatalog.RelationInfo
	for _, key := range below {
		child, ok := s.State.RelationByKey(key)
		if !ok {
			continue
		}
		if name := sh.copyTo(s, child, parent, shape, addition, label); name != "" {
			names[key] = name
			targets = append(targets, child)
		}
	}
	if parent.BackedByIndex() {
		sh.linkIndexes(s, targets, names)
	}
}

// copyTo gives one table its copy of a parent's constraint and returns its name, empty when the table needs none.
// The copy is the migration's, whatever the parent's is; an index-backed one gets an index built like shape.
func (sh *Shadow) copyTo(s Scope, child pgcatalog.RelationInfo, parent held, shape pgcatalog.IndexState, addition, label string) string {
	if parent.Kind == "n" && sh.holdsNotNull(s, child, parent.Columns[0]) {
		return ""
	}
	copied := parent
	copied.SnapshotOID, copied.Snapshot = 0, snapshot.Constraint{}
	if parent.BackedByIndex() {
		copied.ParentName = parent.Name
		copied.Name = sh.choose(s, child.Name, addition, label, true)
		sh.buildIndex(s, child, copied.Name, shape)
	}
	sh.hold(child.Key(), copied)
	return copied.Name
}

// cloneReferenced records the extra row the server keeps on the referencing table for each partition a FOREIGN KEY
// points at. Each has a name of its own, and PG 18 changed how it is built.
func (sh *Shadow) cloneReferenced(s Scope, table pgcatalog.RelationInfo, parent held, addition string) {
	for _, key := range s.State.PartitionDescendants(parent.References) {
		copied := parent
		copied.ParentName, copied.References = parent.Name, key
		if s.AtLeast18() {
			copied.Name = sh.numbered(s, table.Name.Schema, parent.Name)
		} else {
			copied.Name = sh.choose(s, table.Name, addition, "fkey", false)
		}
		sh.hold(table.Key(), copied)
	}
}

// like copies what CREATE TABLE … LIKE takes from its source: CHECKs keep their names, index-backed constraints get
// new ones from the new table, and PG 18 carries the NOT NULL constraints whatever the options. INCLUDING INDEXES
// also copies the plain indexes, under names generated from the new table.
func (sh *Shadow) like(s Scope, table, source pgcatalog.RelationInfo, flags ir.Flags) {
	if !source.Exists() {
		return
	}
	for _, constraint := range s.State.Constraints(source.Key()) {
		label, addition := nameParts(constraint)
		constraint.SnapshotOID, constraint.Snapshot = 0, snapshot.Constraint{}
		switch {
		case constraint.Kind == "c" && flags.LikeConstraints:
			constraint.References = pgcatalog.RelationKey{}
			sh.hold(table.Key(), constraint)
		case constraint.BackedByIndex() && flags.LikeIndexes:
			shape := sh.indexShape(s, source, constraint)
			constraint.Name = sh.choose(s, table.Name, addition, label, true)
			sh.hold(table.Key(), constraint)
			sh.buildIndex(s, table, constraint.Name, shape)
		case constraint.Kind == "n":
			sh.hold(table.Key(), constraint)
		}
	}
	if !flags.LikeIndexes {
		return
	}
	for _, shape := range plainIndexes(s.State, source) {
		declareIndexOn(sh.recorder, table, indexName(s.State, table.Name, shape.IndexNameSources), shape)
	}
}

// dropClones frees the names of the copies of a dropped constraint that do not share its name: an index-backed one's
// on the partitions, and the rows a FOREIGN KEY keeps per referenced partition.
func (sh *Shadow) dropClones(s Scope, table pgcatalog.RelationInfo, name string) {
	parents := map[snapshot.OID]bool{}
	if constraint, ok := s.State.ConstraintByName(table.Key(), name); ok && constraint.Snapshot.OID != 0 {
		parents[constraint.Snapshot.OID] = true
	}
	for _, child := range s.reached(table) {
		key := child.Key()
		for _, constraint := range s.State.Constraints(key) {
			switch {
			case constraint.ParentName == name:
				sh.deleteConstraint(s, key, constraint)
			case constraint.Snapshot.OID != 0 && parents[constraint.Snapshot.ParentID]:
				parents[constraint.Snapshot.OID] = true
				sh.deleteConstraint(s, key, constraint)
			}
		}
	}
}

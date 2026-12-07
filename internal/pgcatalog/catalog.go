// Package pgcatalog is the database as the classifier sees it: the read-only Catalog built from the snapshots, the
// shadow overlay that records what the migration changes, State, the lookups that read the two together, and
// Recorder, the only way to write to the overlay. The overlay itself is never visible outside the package.
package pgcatalog

import (
	"apercu-cli/helper"
	"apercu-cli/internal/pgcatalog/snapshot"
	"apercu-cli/internal/pgcontract"
	"fmt"
	"strings"
)

// Catalog is the derived lookup layer, P-01…P-20, over the pre-migration snapshot. It is built once and never
// written after: what the migration changes lives in the shadow overlay, and the rules read both through State.
type Catalog struct {
	pre  *snapshot.Snapshot
	prod *snapshot.Snapshot

	// byName resolves a namespace-qualified name to its Relation.
	byName map[helper.FullRelationName]snapshot.Relation
	byOID  map[snapshot.OID]snapshot.Relation

	previewSizes map[snapshot.OID]int64                // Relation size in bytes on the preview database.
	previewRows  map[snapshot.OID]int64                // Relation live tuples on the preview database, -1 if unknown.
	prodUsages   map[helper.FullRelationName]prodUsage // Relation size and activity on the production database.

	relations  relationIndex
	types      typeIndex
	names      nameIndex
	settings   map[string]snapshot.Setting
	tableStats map[helper.FullRelationName]snapshot.TableStat // Table usage statistics from the production database.
	extensions map[string]snapshot.Extension                  // Installed extensions, from production when it was captured.
}

// CatalogOptions are the snapshots the lookups are built from. Only Pre is mandatory.
type CatalogOptions struct {
	// Pre is the preview captured before the migration.
	Pre *snapshot.Snapshot
	// Post is the preview captured after the migration. Only the column defaults are read from it.
	Post *snapshot.Snapshot
	// Prod is the production capture. If missing the catalog will work in degraded mode
	// (no known version, no classification by activity/size)
	Prod *snapshot.Snapshot
}

func NewCatalog(opts CatalogOptions) (*Catalog, error) {
	if opts.Pre == nil {
		return nil, fmt.Errorf("Failed to build the catalog: the pre-migration snapshot is required")
	}
	if opts.Pre.PIT != snapshot.PITPre {
		return nil, fmt.Errorf("Failed to build the catalog: the pre-migration snapshot is a %q capture", opts.Pre.PIT)
	}
	if opts.Post != nil && opts.Post.PIT != snapshot.PITPost {
		return nil, fmt.Errorf("Failed to build the catalog: the post-migration snapshot is a %q capture", opts.Post.PIT)
	}
	if opts.Prod != nil && opts.Prod.Source != snapshot.SourceProd {
		return nil, fmt.Errorf("Failed to build the catalog: the production snapshot comes from %q", opts.Prod.Source)
	}

	c := &Catalog{
		pre:          opts.Pre,
		prod:         opts.Prod,
		byName:       make(map[helper.FullRelationName]snapshot.Relation, len(opts.Pre.Relations)),
		byOID:        make(map[snapshot.OID]snapshot.Relation, len(opts.Pre.Relations)),
		settings:     map[string]snapshot.Setting{},
		extensions:   map[string]snapshot.Extension{},
		tableStats:   map[helper.FullRelationName]snapshot.TableStat{},
		previewSizes: make(map[snapshot.OID]int64, len(opts.Pre.Relations)),
		previewRows:  make(map[snapshot.OID]int64, len(opts.Pre.Relations)),
		prodUsages:   map[helper.FullRelationName]prodUsage{},
	}

	for _, rel := range opts.Pre.Relations {
		c.byName[rel.RelationName()] = rel
		c.byOID[rel.OID] = rel
	}

	for _, setting := range opts.Pre.Settings {
		c.settings[setting.Name] = setting
	}

	extensionSource := opts.Pre
	if opts.Prod != nil {
		extensionSource = opts.Prod
	}
	for _, extension := range extensionSource.Extensions {
		c.extensions[extension.Name] = extension
	}

	c.relations.build(opts.Pre)
	c.types.build(opts.Pre)
	c.names.build(opts.Pre, opts.Post)

	rawProdUsage := map[helper.FullRelationName]prodUsage{}
	if opts.Prod != nil {
		for _, stat := range opts.Prod.TableStats {
			name := helper.FullRelationName{Schema: stat.Namespace, Table: stat.Name}
			c.tableStats[name] = stat
			rawProdUsage[name] = usageOf(stat)
		}
	}

	c.buildSize(rawProdUsage)
	c.buildPreviewRows(opts.Pre.TableStats)

	return c, nil
}

// Origin is where a resolved relation came from
type Origin uint8

const (
	// OriginUnknown is a name nothing explains.
	OriginUnknown Origin = iota
	// OriginExisting is a relation that was already there before the migration.
	OriginExisting
	// OriginCreated is a relation the migration itself creates.
	OriginCreated
)

func (o Origin) String() string {
	switch o {
	case OriginExisting:
		return "EXISTING"
	case OriginCreated:
		return "CREATED"
	default:
		return "UNKNOWN"
	}
}

// existing is a snapshot relation under the name it currently goes by. Its sizes are keyed by its snapshot name.
func (c *Catalog) existing(name helper.FullRelationName, rel snapshot.Relation) RelationInfo {
	prodBytes, prodRows := int64(-1), int64(-1)
	if usage, ok := c.prodUsages[rel.RelationName()]; ok {
		prodBytes, prodRows = usage.bytes, usage.rows
	}
	previewRows := int64(-1)
	if rows, ok := c.previewRows[rel.OID]; ok {
		previewRows = rows
	}
	return RelationInfo{
		Name:         name,
		Relation:     rel,
		Origin:       OriginExisting,
		PreviewBytes: c.previewSizes[rel.OID],
		PreviewRows:  previewRows,
		ProdBytes:    prodBytes,
		ProdRows:     prodRows,
		key:          KeyFromOID(rel.OID),
	}
}

// prodUsage is what production reports for a relation, summed over the leaves of a partitioned parent.
type prodUsage struct {
	bytes  int64 // Total relation size: heap, indexes and TOAST.
	rows   int64 // Live tuples.
	reads  int64 // Sequential and index scans since the stats window opened.
	writes int64 // Inserted, updated and deleted tuples since the stats window opened.
}

func usageOf(stat snapshot.TableStat) prodUsage {
	return prodUsage{
		bytes:  stat.TotalBytes,
		rows:   stat.LiveTup,
		reads:  stat.SeqScan + stat.IdxScan,
		writes: stat.TupIns + stat.TupUpd + stat.TupDel,
	}
}

func (u prodUsage) add(other prodUsage) prodUsage {
	return prodUsage{
		bytes:  u.bytes + other.bytes,
		rows:   u.rows + other.rows,
		reads:  u.reads + other.reads,
		writes: u.writes + other.writes,
	}
}

// buildSize will build the previewSizes map and, if available, the prodUsages map.
func (c *Catalog) buildSize(rawProdUsage map[helper.FullRelationName]prodUsage) {
	for oid, rel := range c.byOID {
		c.previewSizes[oid] = c.previewSizeOf(rel)
	}

	if len(rawProdUsage) > 0 {
		for _, rel := range c.byOID {
			if usage, known := c.prodUsageOf(rel, rawProdUsage); known {
				c.prodUsages[rel.RelationName()] = usage
			}
		}
	}
}

// previewSizeOf is the size the schema snapshot reports.
func (c *Catalog) previewSizeOf(rel snapshot.Relation) int64 {
	total, _ := c.rollUp(rel, func(rel snapshot.Relation) (int64, bool) { return storageBytes(rel), true })
	return total
}

// rollUp is the value of a relation, or, for a partitioned parent, the sum over its leaves. It is false when no leaf
// has a value.
func (c *Catalog) rollUp(rel snapshot.Relation, valueOf func(snapshot.Relation) (int64, bool)) (int64, bool) {
	if !pgcontract.RelationKindFromRelkind(rel.Kind).IsPartitioned() {
		return valueOf(rel)
	}
	var total int64
	var known bool
	for _, leaf := range c.relations.partitionDescendants(KeyFromOID(rel.OID)) {
		if child, ok := c.byOID[leaf.oid]; ok {
			if value, found := valueOf(child); found {
				total += value
				known = true
			}
		}
	}
	return total, known
}

// buildPreviewRows builds the previewRows map from the preview live tuples, or the planner estimate of a relation
// the statistics miss.
func (c *Catalog) buildPreviewRows(stats []snapshot.TableStat) {
	liveTuples := make(map[snapshot.OID]int64, len(stats))
	for _, stat := range stats {
		liveTuples[stat.RelID] = stat.LiveTup
	}
	rowsOf := func(rel snapshot.Relation) (int64, bool) {
		if rows, ok := liveTuples[rel.OID]; ok {
			return rows, true
		}
		if rel.Tuples >= 0 {
			return int64(rel.Tuples), true
		}
		return 0, false
	}

	for oid, rel := range c.byOID {
		if rows, known := c.rollUp(rel, rowsOf); known {
			c.previewRows[oid] = rows
		}
	}
}

// storageBytes is what one relation occupies.
// Get total size for table / matview and heap size for all the other relation.
func storageBytes(rel snapshot.Relation) int64 {
	if rel.TotalBytes > 0 {
		return rel.TotalBytes
	}
	return rel.HeapBytes
}

// prodUsageOf is the size and activity production reports for the same relation.
func (c *Catalog) prodUsageOf(rel snapshot.Relation, rawProdUsage map[helper.FullRelationName]prodUsage) (prodUsage, bool) {
	if !pgcontract.RelationKindFromRelkind(rel.Kind).IsPartitioned() {
		usage, ok := rawProdUsage[rel.RelationName()]
		return usage, ok
	}

	var total prodUsage
	var known bool
	for _, leaf := range c.relations.partitionDescendants(KeyFromOID(rel.OID)) {
		child, ok := c.byOID[leaf.oid]
		if !ok {
			continue
		}
		if usage, found := rawProdUsage[child.RelationName()]; found {
			total = total.add(usage)
			known = true
		}
	}
	return total, known
}

// Version is the version the rules are gated on.
func (c *Catalog) Version() pgcontract.Version {
	if c.prod == nil {
		return pgcontract.VersionUnknown
	}
	return c.prod.Header.Version
}

// PreviewVersion is the version the schema was read from.
func (c *Catalog) PreviewVersion() pgcontract.Version {
	return c.pre.Header.Version
}

// VersionRange is the span of versions the rules must hold across.
func (c *Catalog) VersionRange() pgcontract.VersionRange {
	if version := c.Version(); version != pgcontract.VersionUnknown {
		return pgcontract.Exactly(version)
	}
	return pgcontract.Between(pgcontract.MinSupportedVersion, pgcontract.MaxSupportedVersion)
}

// Setting is the session default settings as the preview reported it.
func (c *Catalog) Setting(name string) (string, bool) {
	setting, ok := c.settings[name]
	return setting.Value, ok
}

// Extension is the installed extension of that name. Extensions belong to the database, not to a schema.
func (c *Catalog) Extension(name string) (snapshot.Extension, bool) {
	extension, ok := c.extensions[name]
	return extension, ok
}

// SearchPath is the session default search_path, split into schemas.
func (c *Catalog) SearchPath() []string {
	value, ok := c.Setting("search_path")
	if !ok {
		value = c.pre.Header.SearchPath
	}
	return ParseSearchPath(value, c.pre.Header.User)
}

// SnapshotUser is the role the preview was captured as.
func (c *Catalog) SnapshotUser() string {
	return c.pre.Header.User
}

// ParseSearchPath splits a search_path setting into the schemas it names, substituting
// "$user" with the given user and dropping it when there is none.
func ParseSearchPath(value, user string) []string {
	schemas := make([]string, 0, 2)
	for _, entry := range strings.Split(value, ",") {
		schema := strings.Trim(strings.TrimSpace(entry), `"`)
		if schema == "$user" {
			schema = user
		}
		if schema == "" {
			continue
		}
		schemas = append(schemas, schema)
	}
	return schemas
}

// Heat is how busy a table is on production.
func (c *Catalog) Heat(name helper.FullRelationName) (snapshot.TableStat, bool) {
	stat, ok := c.tableStats[name]
	return stat, ok
}

// HasProdActivity reports whether production activity can be relied on for severity grading.
func (c *Catalog) HasProdActivity() bool {
	return c.prod != nil && !c.prod.Header.FromReplica && len(c.tableStats) > 0
}

// Activity is how busy a relation is on production, averaged over the statistics window.
type Activity struct {
	ReadsPerSecond  float64 // Sequential and index scans.
	WritesPerSecond float64 // Inserted, updated and deleted tuples.
}

// Activity is the production activity of a snapshot relation, summed over the leaves of a partitioned parent.
// It is keyed by the snapshot name, false when production activity is unreliable or the window is unknown.
func (c *Catalog) Activity(rel snapshot.Relation) (Activity, bool) {
	if !c.HasProdActivity() || c.prod.Header.StatsWindowSeconds <= 0 {
		return Activity{}, false
	}
	usage, ok := c.prodUsages[rel.RelationName()]
	if !ok {
		return Activity{}, false
	}
	window := c.prod.Header.StatsWindowSeconds
	return Activity{
		ReadsPerSecond:  float64(usage.reads) / window,
		WritesPerSecond: float64(usage.writes) / window,
	}, true
}

package output

import (
	"apercu-cli/helper"
	metricshelper "apercu-cli/helper/metrics"
	"apercu-cli/helper/warning"
	"apercu-cli/internal/pgclassify/grade"
	"apercu-cli/internal/pgcontract"
	"fmt"
	"maps"
	"slices"
	"strings"
	"unicode"
)

// oneLine collapses every run of whitespace to a single space.
func oneLine(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

// tableCell keeps a value on a single markdown table cell.
func tableCell(s string) string {
	return strings.ReplaceAll(oneLine(s), "|", `\|`)
}

// Blocked is the traffic a set of held lock modes keeps out of the relation.
type Blocked uint8

const (
	BlockedNone Blocked = iota
	BlockedWrites
	BlockedReadsWrites
)

func (b Blocked) String() string {
	switch b {
	case BlockedWrites:
		return "writes"
	case BlockedReadsWrites:
		return "reads + writes"
	}
	return ""
}

// blockedBy is what other transactions can't do on the relation while the modes are held.
func blockedBy(set pgcontract.LockSet) Blocked {
	switch {
	case set.IsReadBlocking():
		return BlockedReadsWrites
	case set.IsWriteBlocking():
		return BlockedWrites
	}
	return BlockedNone
}

// exposure is what one statement does to one relation, and what its transaction already holds there.
type exposure struct {
	relation pgcontract.Relation
	// named is a relation the statement names, or resolves from a name, rather than reaches implicitly
	named   bool
	own     pgcontract.Lock
	op      pgcontract.OpKind
	created bool
	held    pgcontract.LockSet
	// heldLock is the strongest held mode and heldFrom the statement that took it
	heldLock pgcontract.Lock
	heldFrom int
	// end is the last statement of the envelope covering the statement on the relation, -1 outside one
	end int
}

// statementExposures maps every statement to the relations it locks or runs holding a lock on, nil without an analysis.
func statementExposures(analysis *pgcontract.MigrationAnalysis) []map[helper.FullRelationName]*exposure {
	if analysis == nil {
		return nil
	}
	out := make([]map[helper.FullRelationName]*exposure, len(analysis.Statements))
	at := func(i int, relation pgcontract.Relation) *exposure {
		if out[i] == nil {
			out[i] = map[helper.FullRelationName]*exposure{}
		}
		e, ok := out[i][relation.Name]
		if !ok {
			e = &exposure{relation: relation, end: -1}
			out[i][relation.Name] = e
		}
		return e
	}

	for i, statement := range analysis.Statements {
		for _, f := range statement.Findings {
			for _, t := range f.Targets {
				e := at(i, t.Relation)
				e.named = e.named || t.Role == pgcontract.TargetRoleDirect || t.Role == pgcontract.TargetRoleResolved
				e.own = pgcontract.MaxLock(e.own, t.Lock)
				e.op = pgcontract.MaxOpKind(e.op, t.OpKind)
				e.created = e.created || t.Created
			}
		}
	}

	// Past its opener, an envelope repeating a mode its transaction already took on the relation changes nothing
	type walked struct {
		name    helper.FullRelationName
		last    int
		lock    pgcontract.Lock
		created bool
	}
	seen := map[walked]bool{}
	for _, envelope := range analysis.Envelopes {
		last := min(envelope.OpenedBy+envelope.StatementsWindow, len(out)) - 1
		opener := at(envelope.OpenedBy, envelope.Relation)
		opener.end = last
		key := walked{envelope.Relation.Name, last, envelope.Lock, opener.created}
		if seen[key] {
			continue
		}
		seen[key] = true
		for i := envelope.OpenedBy + 1; i <= last; i++ {
			e := at(i, envelope.Relation)
			e.end = last
			e.created = e.created || opener.created
			e.held = e.held.With(envelope.Lock)
			if envelope.Lock > e.heldLock {
				e.heldLock, e.heldFrom = envelope.Lock, envelope.OpenedBy
			}
		}
	}
	return out
}

// statementNumbers maps the full code of every warning the analysis raised to the 1-based positions of the statements
// that raised it.
func statementNumbers(analysis *pgcontract.MigrationAnalysis) map[string][]int {
	out := map[string][]int{}
	if analysis == nil {
		return out
	}
	for i, statement := range analysis.Statements {
		for _, w := range statement.Warnings {
			code := w.GetFullCode()
			if numbers := out[code]; len(numbers) == 0 || numbers[len(numbers)-1] != i+1 {
				out[code] = append(numbers, i+1)
			}
		}
	}
	return out
}

// reportedByCode indexes the reported warnings by full code.
func reportedByCode(reported []warning.Warning) map[string]warning.Warning {
	out := make(map[string]warning.Warning, len(reported))
	for _, w := range reported {
		out[w.GetFullCode()] = w
	}
	return out
}

// relationOf is the relation a warning is reported on, the zero name when it has none.
func relationOf(w warning.Warning) helper.FullRelationName {
	if linked, ok := w.(warning.RelationLinked); ok {
		return linked.GetRelation()
	}
	return helper.FullRelationName{}
}

// AnalysisRow is one relation of a statement in the full analysis.
type AnalysisRow struct {
	// Statement is the 1-based position of the statement, 0 on the statement's later rows
	Statement int
	SQL       string
	Relation  pgcontract.Relation
	// Lock is the statement's own lock on the relation, LockNone when it takes none there
	Lock pgcontract.Lock
	// HeldLock is a lock the transaction holds on the relation that blocks more than Lock, taken by statement HeldFrom;
	// LockNone when there is none
	HeldLock pgcontract.Lock
	HeldFrom int
	// HeldUntil is the statement releasing the transaction's locks on the relation, 0 outside a lock envelope.
	// HeldUntilCommand is its command when it ends the transaction.
	HeldUntil        int
	HeldUntilCommand pgcontract.Command
	// NotAnalysed is a statement production's version refuses: the version gate cleared its locks
	NotAnalysed bool
	Op          pgcontract.OpKind
	// Warnings are the reported warnings the statement raised on the relation
	Warnings []warning.Warning
}

// Blocks is what the statement's own lock blocks on the relation.
func (r AnalysisRow) Blocks() Blocked {
	return blockedBy(pgcontract.LockSetOf(r.Lock))
}

// FullAnalysis is the statements that take or hold a lock blocking reads or writes, or carry a reported warning.
type FullAnalysis struct {
	Rows []AnalysisRow
	// Shown is how many statements have rows
	Shown int
}

// fullAnalysis lists, statement by statement, the relations it blocks or holds blocked and those it carries a reported
// warning on. Relations the migration created only show for a warning, and the COMMIT or ROLLBACK closing a
// transaction is left out: it is the rows' Held until.
func fullAnalysis(analysis *pgcontract.MigrationAnalysis, exposures []map[helper.FullRelationName]*exposure, reported []warning.Warning) FullAnalysis {
	if analysis == nil {
		return FullAnalysis{}
	}
	byCode := reportedByCode(reported)
	var out FullAnalysis

	// sorted is a row with the keys it is ordered by: the relations the statement names first, then by name
	type sorted struct {
		row   *AnalysisRow
		named bool
		name  string
	}
	for i, statement := range analysis.Statements {
		rows := map[helper.FullRelationName]*sorted{}
		row := func(relation pgcontract.Relation) *AnalysisRow {
			if r, ok := rows[relation.Name]; ok {
				return r.row
			}
			r := &sorted{row: &AnalysisRow{Relation: relation}, name: relation.String()}
			if e, ok := exposures[i][relation.Name]; ok {
				r.row.Relation, r.named = e.relation, e.named
				fillExposure(r.row, e, analysis.Statements)
			}
			rows[relation.Name] = r
			return r.row
		}

		endsTransaction := statement.Command.EndsTransaction()
		for _, e := range exposures[i] {
			if !e.created && (e.own.BlocksTraffic() || (!endsTransaction && blockedBy(e.held) != BlockedNone)) {
				row(e.relation)
			}
		}
		for _, e := range statement.Errors {
			if e.Code != pgcontract.VersionGateCode {
				continue
			}
			for _, relation := range e.Relations {
				row(relation).NotAnalysed = true
				rows[relation.Name].named = true
			}
		}

		var unlinked []warning.Warning
		seen := map[string]bool{}
		for _, raised := range statement.Warnings {
			code := raised.GetFullCode()
			w, ok := byCode[code]
			if !ok || seen[code] {
				continue
			}
			seen[code] = true
			if name := relationOf(w); name != (helper.FullRelationName{}) {
				r := row(pgcontract.Relation{Name: name})
				r.Warnings = append(r.Warnings, w)
			} else {
				unlinked = append(unlinked, w)
			}
		}
		if len(rows) == 0 && len(unlinked) == 0 {
			continue
		}

		ordered := slices.SortedFunc(maps.Values(rows), func(a, b *sorted) int {
			if a.named != b.named {
				if a.named {
					return -1
				}
				return 1
			}
			return strings.Compare(a.name, b.name)
		})
		first := len(out.Rows)
		for _, r := range ordered {
			out.Rows = append(out.Rows, *r.row)
		}
		if len(ordered) == 0 {
			out.Rows = append(out.Rows, AnalysisRow{})
		}
		out.Rows[first].Statement, out.Rows[first].SQL = i+1, statement.RawSQL
		out.Rows[first].Warnings = append(out.Rows[first].Warnings, unlinked...)
		out.Shown++
	}
	return out
}

// fillExposure sets a row's locks from what the statement does to the relation and what its transaction holds there.
func fillExposure(r *AnalysisRow, e *exposure, statements []pgcontract.StatementAnalysis) {
	r.Lock, r.Op = e.own, e.op
	if e.held.Conflicts()&^pgcontract.LockSetOf(e.own).Conflicts() != 0 {
		r.HeldLock, r.HeldFrom = e.heldLock, e.heldFrom+1
	}
	if e.end >= 0 {
		r.HeldUntil = e.end + 1
		if command := statements[e.end].Command; command.EndsTransaction() {
			r.HeldUntilCommand = command
		}
	}
}

// ImpactRow is a relation that existed before the run and that some statement of the run blocks for reads or writes.
type ImpactRow struct {
	Relation pgcontract.Relation
	// Level is the highest level among the reported warnings on the relation, 0 for none
	Level warning.Level
	// Prod is the relation's production statistics, nil when production doesn't know it
	Prod    *metricshelper.TableMetrics
	Traffic ImpactTraffic
	// Blocked groups the statements by what they block on the relation, reads + writes first
	Blocked []BlockedStatements
}

// ImpactTraffic is how busy the relation is for what the run blocks on it, on the thresholds the levels are graded on.
type ImpactTraffic struct {
	Traffic pgcontract.Traffic
	Pinned  bool
	// Measured is true when production's rates for the relation are trusted, pinned or not
	Measured bool
}

// Known is false when production has no trusted rates for the relation and no pin forces one.
func (t ImpactTraffic) Known() bool {
	return t.Pinned || t.Measured
}

// BlockedStatements is the 1-based statements blocking the same traffic on a relation.
type BlockedStatements struct {
	Blocks     Blocked
	Statements []int
}

func (b BlockedStatements) String() string {
	return fmt.Sprintf("%s in %s", b.Blocks, compressRanges(b.Statements))
}

// impactRows lists the relations that existed before the run and that it blocks, by level then name. A statement
// counts for the strongest lock held on the relation while it runs, its own or its transaction's. Indexes are left out:
// the table they belong to is locked with them.
func impactRows(metrics *OutputDatabaseMetrics, exposures []map[helper.FullRelationName]*exposure, reported []warning.Warning) []ImpactRow {
	if metrics == nil || metrics.Analysis == nil {
		return nil
	}
	thresholds := metrics.thresholds()
	trusted := thresholds.TrustsWindow(metrics.Prod.StatsWindowSeconds)

	type blocking struct {
		relation pgcontract.Relation
		by       map[Blocked][]int
	}
	relations := map[helper.FullRelationName]*blocking{}
	for i, statement := range exposures {
		for name, e := range statement {
			// The statement counts for its own lock and its transaction's together
			blocks := blockedBy(e.held.With(e.own))
			if e.created || e.relation.Kind.IsIndex() || blocks == BlockedNone {
				continue
			}
			b, ok := relations[name]
			if !ok {
				b = &blocking{relation: e.relation, by: map[Blocked][]int{}}
				relations[name] = b
			}
			b.by[blocks] = append(b.by[blocks], i+1)
		}
	}

	levels := map[helper.FullRelationName]warning.Level{}
	for _, w := range reported {
		name := relationOf(w)
		levels[name] = max(levels[name], w.GetLevel())
	}

	out := make([]ImpactRow, 0, len(relations))
	for name, b := range relations {
		row := ImpactRow{Relation: b.relation, Level: levels[name]}
		if m, ok := metrics.Prod.TablesMetrics[name]; ok {
			row.Prod = &m
		}
		for _, blocks := range []Blocked{BlockedReadsWrites, BlockedWrites} {
			if statements, ok := b.by[blocks]; ok {
				row.Blocked = append(row.Blocked, BlockedStatements{Blocks: blocks, Statements: statements})
			}
		}
		_, readsBlocked := b.by[BlockedReadsWrites]
		row.Traffic = impactTraffic(thresholds, name, row.Prod, trusted, readsBlocked)
		out = append(out, row)
	}
	slices.SortFunc(out, func(a, b ImpactRow) int {
		if a.Level != b.Level {
			return int(b.Level) - int(a.Level)
		}
		return strings.Compare(a.Relation.String(), b.Relation.String())
	})
	return out
}

// impactTraffic grades the relation's production rates on the rule the levels use, for what the run blocks on it: it
// always blocks writes, and reads too when readsBlocked. A pin wins over production, and rates are left out unless
// trusted, their statistics window long enough.
func impactTraffic(thresholds grade.Thresholds, name helper.FullRelationName, prod *metricshelper.TableMetrics, trusted, readsBlocked bool) ImpactTraffic {
	measured := trusted && prod != nil && prod.WritesPerSecond != nil && prod.ScanPerSecond != nil
	if pin := thresholds.Pin(name).Traffic; pin != nil {
		return ImpactTraffic{Traffic: *pin, Pinned: true, Measured: measured}
	}
	if !measured {
		return ImpactTraffic{}
	}
	return ImpactTraffic{Traffic: thresholds.Traffic(*prod.ScanPerSecond, *prod.WritesPerSecond, readsBlocked, true), Measured: true}
}

// stmtRef writes statement number n as #n, with an invisible word joiner after the # so GitHub does not link it to
// an issue: GitHub ignores both `\#` and `&#35;`.
func stmtRef(n int) string {
	return fmt.Sprintf("#&#8288;%d", n)
}

// compressRanges writes sorted statement numbers with runs compressed: #3–6, #8, #10.
func compressRanges(numbers []int) string {
	var parts []string
	for i := 0; i < len(numbers); {
		j := i
		for j+1 < len(numbers) && numbers[j+1] == numbers[j]+1 {
			j++
		}
		if j == i {
			parts = append(parts, stmtRef(numbers[i]))
		} else {
			parts = append(parts, fmt.Sprintf("%s–%d", stmtRef(numbers[i]), numbers[j]))
		}
		i = j + 1
	}
	return strings.Join(parts, ", ")
}

// sqlCropLength is the most characters a statement shows in the report, the ellipsis included.
const sqlCropLength = 60

// cropSQL puts a statement on one line and crops it to sqlCropLength characters, ending with an ellipsis. It reads no
// further than it keeps, a statement can be megabytes of data.
func cropSQL(sql string) string {
	kept := make([]rune, 0, sqlCropLength+1)
	space := false
	for _, r := range sql {
		if unicode.IsSpace(r) {
			space = len(kept) > 0
			continue
		}
		if space {
			kept, space = append(kept, ' '), false
		}
		kept = append(kept, r)
		if len(kept) > sqlCropLength {
			return strings.TrimRight(string(kept[:sqlCropLength-1]), " ") + "…"
		}
	}
	return string(kept)
}

// codeSpan wraps s in an inline code span, fenced with more backticks than any run of them in s. Pipes are left alone:
// a table cell escapes them with tableCell.
func codeSpan(s string) string {
	if s == "" {
		return ""
	}
	fence := strings.Repeat("`", longestRun(s, '`')+1)
	// A space on each side is stripped by the renderer, and keeps a backtick at the edge apart from the fence
	if strings.HasPrefix(s, "`") || strings.HasSuffix(s, "`") {
		s = " " + s + " "
	}
	return fence + s + fence
}

// longestRun is the length of the longest run of c in s.
func longestRun(s string, c rune) int {
	longest, run := 0, 0
	for _, r := range s {
		if r != c {
			run = 0
			continue
		}
		run++
		longest = max(longest, run)
	}
	return longest
}

// WarningCounts is the tally of the warning buckets the report description shows.
type WarningCounts struct {
	New, Open, Fixed, Ignored int
	// ByLevel counts the reported warnings per level, and NewByLevel those of them first reported this run
	ByLevel    map[warning.Level]int
	NewByLevel map[warning.Level]int
}

// warningCounts tallies the warning buckets, and the reported warnings by level.
func (o *PreviewOutput) warningCounts() WarningCounts {
	b := o.buckets
	counts := WarningCounts{
		New:        len(b.New),
		Open:       len(b.Open),
		Fixed:      len(b.Fixed),
		Ignored:    len(b.Ignored),
		ByLevel:    map[warning.Level]int{},
		NewByLevel: map[warning.Level]int{},
	}
	for _, w := range b.New {
		counts.ByLevel[w.GetLevel()]++
		counts.NewByLevel[w.GetLevel()]++
	}
	for _, w := range b.Open {
		counts.ByLevel[w.GetLevel()]++
	}
	return counts
}

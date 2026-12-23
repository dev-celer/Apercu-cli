package output

import (
	"apercu-cli/helper/format"
	metricshelper "apercu-cli/helper/metrics"
	"apercu-cli/helper/warning"
	"apercu-cli/internal/pgcontract"
	"bytes"
	"cmp"
	_ "embed"
	"fmt"
	"html"
	"math"
	"slices"
	"strconv"
	"strings"
	"text/template"
	"time"
	"unicode/utf8"
)

//go:embed report.md.tmpl
var reportTemplate string

var reportTmpl = template.Must(template.New("report").Funcs(template.FuncMap{"fence": fence}).Parse(reportTemplate))

// commentLimit is the size the report is cut down to, under GitHub's 65,536 character limit for a comment.
const commentLimit = 60_000

// reportCaps bounds the bulky parts of the report: Full analysis rows, plan details, schema diff and log lines.
type reportCaps struct {
	Rows, Queries, DiffLines, LogLines int
}

var defaultCaps = reportCaps{Rows: 100, Queries: 5, DiffLines: 300, LogLines: 200}

func (c reportCaps) halved() reportCaps {
	return reportCaps{Rows: c.Rows / 2, Queries: c.Queries / 2, DiffLines: c.DiffLines / 2, LogLines: c.LogLines / 2}
}

func (c reportCaps) exhausted() bool {
	return c == reportCaps{}
}

// RenderMarkdown renders the PR comment, halving the caps until it fits in commentLimit characters.
func (o *PreviewOutput) RenderMarkdown() (string, error) {
	r := newReport(o)
	caps := defaultCaps
	for {
		var buf bytes.Buffer
		if err := reportTmpl.Execute(&buf, r.withCaps(caps)); err != nil {
			return "", fmt.Errorf("failed to render markdown: %w", err)
		}
		if utf8.RuneCount(buf.Bytes()) <= commentLimit || caps.exhausted() {
			return buf.String(), nil
		}
		caps = caps.halved()
	}
}

// report is what the template prints, every value already formatted. The exported fields the caps cut are filled by
// withCaps from the unexported full ones.
type report struct {
	Badge            string
	ImprovementBadge string
	Description      []string
	// Warning items, one markdown item each with its sub-items; Counts are the bucket sizes, one per full code
	New, Open, Fixed, Ignored []string
	Counts                    WarningCounts
	Impact                    []impactCells
	// AnalysisSummary is empty when no statement has a Full analysis row
	AnalysisSummary   string
	Rows              []analysisCells
	MoreRows          string
	SchemaDiffSummary string
	SchemaDiff        string
	MoreDiffLines     string
	Plans             []planCells
	// PlansOpen shows the plans table unfolded, when a query regressed or broke
	PlansOpen    bool
	PlansSummary string
	Details      []planDetail
	MoreQueries  string
	Logs         []logBlock

	allRows    []analysisCells
	diffLines  []string
	allDetails []planDetail
	allLogs    []failedLog
}

type impactCells struct{ Level, Relation, Size, Traffic, Blocked string }

type analysisCells struct{ Number, Statement, Relation, Lock, HeldUntil, Op, Warnings string }

type planCells struct{ Query, Source, Change string }

type planDetail struct{ Summary, SQL, Before, After string }

// logBlock is a failed step's log; Earlier is the line saying how many lines were cut from its start.
type logBlock struct{ Summary, Earlier, Text string }

// failedLog is a failed step's log, whole.
type failedLog struct {
	summary string
	lines   []string
}

// withCaps cuts the bulky parts down to the caps: the first rows, queries and diff lines, the last log lines.
func (r report) withCaps(c reportCaps) report {
	r.Rows, r.MoreRows = capHead(r.allRows, c.Rows, "more row", "more rows")
	lines, more := capHead(r.diffLines, c.DiffLines, "more line", "more lines")
	r.SchemaDiff, r.MoreDiffLines = strings.Join(lines, "\n"), more
	r.Details, r.MoreQueries = capHead(r.allDetails, c.Queries, "more query", "more queries")

	r.Logs = make([]logBlock, 0, len(r.allLogs))
	for _, l := range r.allLogs {
		lines, earlier := capTail(l.lines, c.LogLines, "earlier line", "earlier lines")
		r.Logs = append(r.Logs, logBlock{Summary: l.summary, Earlier: earlier, Text: strings.Join(lines, "\n")})
	}
	return r
}

// capHead keeps the first n items, and says how many it cut.
func capHead[T any](all []T, n int, singular, plural string) ([]T, string) {
	n = min(n, len(all))
	return all[:n], moreLine(len(all)-n, singular, plural)
}

// capTail keeps the last n items, and says how many it cut.
func capTail[T any](all []T, n int, singular, plural string) ([]T, string) {
	cut := max(len(all)-n, 0)
	return all[cut:], moreLine(cut, singular, plural)
}

// moreLine says how many items were cut and where to find them, empty when none was.
func moreLine(n int, singular, plural string) string {
	if n == 0 {
		return ""
	}
	return count(n, singular, plural) + " in the JSON report"
}

// count writes n with the noun agreeing with it.
func count(n int, singular, plural string) string {
	if n == 1 {
		return "1 " + singular
	}
	return fmt.Sprintf("%d %s", n, plural)
}

// newReport derives everything the report shows, once per render.
func newReport(o *PreviewOutput) report {
	metrics, analysis := o.metrics(), o.analysis()
	var reported []warning.Warning
	if o.Warnings != nil {
		reported = o.Warnings.GetWarnings()
	}
	migrationLog := o.migrationLog()

	counts := o.warningCounts()
	r := report{
		Badge:       decisionBadge(o.Decision),
		Description: o.description(counts, migrationLog != ""),
		Counts:      counts,
	}
	if o.ImprovementAvailable {
		r.ImprovementBadge = badge("Improvement available", "0969da")
	}
	r.New, r.Open, r.Fixed, r.Ignored = o.warningItems(analysis)

	exposures := statementExposures(analysis)
	for _, row := range impactRows(metrics, exposures, reported) {
		r.Impact = append(r.Impact, impactCellsOf(row))
	}
	full := fullAnalysis(analysis, exposures, reported)
	for _, row := range full.Rows {
		r.allRows = append(r.allRows, analysisCellsOf(row))
	}
	if full.Shown > 0 {
		r.AnalysisSummary = analysisSummary(full.Shown, len(analysis.Statements))
	}

	if metrics != nil {
		if text := metricshelper.GetSchemasDiffText(metrics.SchemaDiff); text != nil {
			r.SchemaDiffSummary = schemaDiffSummary(metrics.SchemaDiff)
			r.diffLines = strings.Split(strings.Trim(*text, "\n"), "\n")
		}
		r.Plans, r.allDetails = queryPlans(metrics.Explains)
		r.PlansOpen = len(r.allDetails) > 0
		r.PlansSummary = count(len(r.Plans), "query", "queries") + " explained, none regressed"
	}

	if migrationLog != "" {
		r.allLogs = append(r.allLogs, failedLog{summary: "Migration log · failed", lines: strings.Split(migrationLog, "\n")})
	}
	if o.Seeding != nil && o.Seeding.FailedCount > 0 && o.Seeding.Logs != nil {
		if text := strings.Trim(*o.Seeding.Logs, "\n"); text != "" {
			r.allLogs = append(r.allLogs, failedLog{summary: fmt.Sprintf("Seeding log · %d failed", o.Seeding.FailedCount), lines: strings.Split(text, "\n")})
		}
	}
	return r
}

// migrationLog is the log of the failed migration, empty when it didn't fail or left none.
func (o *PreviewOutput) migrationLog() string {
	if o.FailedStep != StepMigration || o.Migration == nil || o.Migration.Logs == nil {
		return ""
	}
	return strings.Trim(*o.Migration.Logs, "\n")
}

// decisionBadge is the shields badge of the decision, empty when none was made.
func decisionBadge(decision warning.Decision) string {
	switch decision {
	case warning.DecisionUnsafe:
		return badge("Not safe to merge", "cf222e")
	case warning.DecisionReview:
		return badge("Review before merge", "bf8700")
	case warning.DecisionSafe:
		return badge("Safe to merge", "1a7f37")
	case warning.DecisionFailed:
		return badge("Failed", "6e7781")
	}
	return ""
}

func badge(label, color string) string {
	return fmt.Sprintf("![%s](https://img.shields.io/badge/%s-%s?style=for-the-badge)", label, strings.ReplaceAll(label, " ", "_"), color)
}

const productionUnreachable = "⚠️ **Production unreachable**: locks were not graded against its size and traffic, review the full analysis by hand"

// productionUnreachableLine says production was left out, then the first line of the error that kept it out.
func (o *PreviewOutput) productionUnreachableLine() string {
	return productionUnreachable + errorSuffix("<br>", o.Production.Error)
}

// description is the bullet list under the title: why the decision, production, size, WAL, then the bucket counts.
func (o *PreviewOutput) description(counts WarningCounts, migrationLog bool) []string {
	lines := []string{o.reason(counts, migrationLog)}
	if o.Production.Error != "" && o.rule != warning.RuleProductionUnread {
		lines = append(lines, o.productionUnreachableLine())
	}
	if line := o.statsWindowLine(); line != "" {
		lines = append(lines, line)
	}
	if line := o.versionLine(); line != "" {
		lines = append(lines, line)
	}
	lines = append(lines, o.storageLines()...)
	return append(lines, fmt.Sprintf("🆕 **%d** new &nbsp;·&nbsp; ⏳ **%d** still open &nbsp;·&nbsp; ✅ **%d** fixed this run &nbsp;·&nbsp; 🙈 **%d** ignored",
		counts.New, counts.Open, counts.Fixed, counts.Ignored))
}

// reason explains the decision by the rule of warning.Decide that gave it.
func (o *PreviewOutput) reason(counts WarningCounts, migrationLog bool) string {
	switch o.rule {
	case warning.RuleStepFailed:
		return fmt.Sprintf("💥 **The preview failed while %s**%s", stepPhrase(o.FailedStep), errorSuffix(": ", o.Error))
	case warning.RuleMigrationFailed:
		if migrationLog {
			return "💥 **The migration failed**, see the log below"
		}
		return "💥 **The migration failed**" + errorSuffix(": ", o.Error)
	case warning.RuleHigh:
		return "⛔ " + openWarnings(counts, warning.WarningLevelHigh)
	case warning.RuleMedium:
		return "⚠️ " + openWarnings(counts, warning.WarningLevelMedium)
	case warning.RuleProductionUnread:
		return o.productionUnreachableLine()
	}
	if counts.New+counts.Open > 0 {
		return "✅ **No High or Medium warning is open**"
	}
	return "✅ **No warning is open**"
}

// openWarnings counts the open warnings of a level, and how many of them are new.
func openWarnings(counts WarningCounts, level warning.Level) string {
	n, fresh, name := counts.ByLevel[level], counts.NewByLevel[level], levels[level].name
	s := fmt.Sprintf("**%d %s warnings are open**", n, name)
	if n == 1 {
		s = fmt.Sprintf("**1 %s warning is open**", name)
	}
	switch {
	case fresh == 0:
		return s
	case fresh == n && n == 1:
		return s + ", new in this run"
	case fresh == n:
		return s + ", all new in this run"
	}
	return s + fmt.Sprintf(", %d of them new in this run", fresh)
}

func stepPhrase(step FailedStep) string {
	switch step {
	case StepPreviewBranch:
		return "creating the preview branch"
	case StepMigrationSetup:
		return "setting up the migration"
	case StepMetricsSetup:
		return "setting up the metrics"
	case StepMetricsCapture:
		return "capturing metrics"
	case StepSeedingSetup:
		return "setting up the seeding"
	case StepStateSave:
		return "saving the state"
	}
	return "running " + strings.ReplaceAll(string(step), "_", " ")
}

// errorSuffix is sep then the first line of the error as a code span, empty without one.
func errorSuffix(sep, err string) string {
	first, _, _ := strings.Cut(strings.TrimSpace(err), "\n")
	if first = strings.TrimSpace(first); first == "" {
		return ""
	}
	return sep + codeSpan(first)
}

// statsWindowLine warns that production's statistics window is too short to grade traffic on, empty when it is long
// enough or production wasn't read.
func (o *PreviewOutput) statsWindowLine() string {
	m := o.metrics()
	if !o.Production.StatsRead || m == nil {
		return ""
	}
	thresholds := m.thresholds()
	window := m.Prod.StatsWindowSeconds
	if thresholds.TrustsWindow(window) {
		return ""
	}
	return fmt.Sprintf("⏱️ **Production traffic not measured**: its statistics only cover the last %s (minimum %s) since a restart or a stats reset, traffic is graded on pins and defaults",
		durationPretty(time.Duration(window*float64(time.Second))), durationPretty(thresholds.MinStatsWindow))
}

// durationPretty writes a duration rounded to the second, without its trailing zero units: 45s, 4m12s, 1h, 1h30m.
func durationPretty(d time.Duration) string {
	s := d.Round(time.Second).String()
	if strings.HasSuffix(s, "m0s") {
		s = strings.TrimSuffix(s, "0s")
	}
	if strings.HasSuffix(s, "h0m") {
		s = strings.TrimSuffix(s, "0m")
	}
	return s
}

// versionLine is production's version, or the versions the statements were checked against, then the migration and
// statement counts; empty when the run stopped before knowing any of them.
func (o *PreviewOutput) versionLine() string {
	analysis := o.analysis()
	var parts []string
	switch {
	case o.Production.ServerVersion != "":
		parts = append(parts, fmt.Sprintf("PostgreSQL **%s**", o.Production.ServerVersion))
	case o.Migration == nil:
		return ""
	case analysis != nil:
		parts = append(parts, "PostgreSQL version unknown, "+checkedVersions(analysis.Versions))
	default:
		parts = append(parts, "PostgreSQL version unknown")
	}
	if o.Migration != nil {
		parts = append(parts, count(o.Migration.Count, "migration", "migrations"))
	}
	if analysis != nil {
		parts = append(parts, count(len(analysis.Statements), "statement", "statements"))
	}
	return "🐘 " + strings.Join(parts, " · ")
}

// checkedVersions is the supported versions the analysis checked the statements against.
func checkedVersions(versions pgcontract.VersionRange) string {
	r := versions.Intersect(pgcontract.Between(pgcontract.MinSupportedVersion, pgcontract.MaxSupportedVersion))
	switch {
	case r.IsEmpty():
		return "no supported version accepts every statement"
	case r.Min == r.Max:
		return "statements checked against " + r.Min.String()
	}
	return fmt.Sprintf("statements checked against %s–%s", r.Min, r.Max)
}

// storageLines are the size increase and the WAL generated on the preview, with their production estimates; none
// without the post-migration capture.
func (o *PreviewOutput) storageLines() []string {
	metrics := o.metrics()
	if metrics == nil {
		return nil
	}
	s := metrics.Storage
	return []string{
		"📦 Database size **" + signedSize(s.FinalSize-s.InitialSize) + "** on the preview" + estimate(s.EstimatedProdSizeDelta, signedSize),
		"📝 WAL generated **" + format.BytesSizePretty(s.WALDelta) + "** on the preview" + estimate(s.EstimatedProdWALDelta, format.BytesSizePretty),
	}
}

func signedSize(delta int64) string {
	if delta < 0 {
		return format.BytesSizePretty(delta)
	}
	return "+" + format.BytesSizePretty(delta)
}

func estimate(v *int64, pretty func(int64) string) string {
	if v == nil {
		return ", no production estimate"
	}
	return ", ≈ **" + pretty(*v) + "** on production"
}

// itemKind is the list a warning item shows in.
type itemKind uint8

const (
	itemNew itemKind = iota
	itemOpen
	itemFixed
	itemIgnoredOnPR
	itemIgnoredInConfig
)

type item struct {
	w    warning.Warning
	kind itemKind
	// numbers are the statements of this run that raised the warning
	numbers []int
}

// warningItems writes the four warning lists from the reconciliation's buckets.
func (o *PreviewOutput) warningItems(analysis *pgcontract.MigrationAnalysis) (fresh, open, fixed, ignored []string) {
	numbers := statementNumbers(analysis)
	itemOf := func(w warning.Warning, kind itemKind) item {
		return item{w: w, kind: kind, numbers: numbers[w.GetFullCode()]}
	}
	itemsOf := func(ws []warning.Warning, kind itemKind) []item {
		items := make([]item, 0, len(ws))
		for _, w := range ws {
			items = append(items, itemOf(w, kind))
		}
		return items
	}
	list := func(items []item) []string { return o.groupItems(items, analysis) }

	b := o.buckets
	ignoredItems := make([]item, 0, len(b.Ignored))
	for _, iw := range b.Ignored {
		kind := itemIgnoredOnPR
		if iw.Source == warning.IgnoredInConfig {
			kind = itemIgnoredInConfig
		}
		ignoredItems = append(ignoredItems, itemOf(iw.Warning, kind))
	}
	return list(itemsOf(b.New, itemNew)), list(itemsOf(b.Open, itemOpen)), list(itemsOf(b.Fixed, itemFixed)), list(ignoredItems)
}

// groupItems sorts the items, then writes one item per group of those that read the same but for their full code,
// placed at its first item.
func (o *PreviewOutput) groupItems(items []item, analysis *pgcontract.MigrationAnalysis) []string {
	slices.SortStableFunc(items, compareItems)
	var order []itemParts
	fullCodes := map[itemParts][]string{}
	for _, it := range items {
		p := o.itemParts(it, analysis)
		if _, ok := fullCodes[p]; !ok {
			order = append(order, p)
		}
		fullCodes[p] = append(fullCodes[p], it.w.GetFullCode())
	}
	out := make([]string, 0, len(order))
	for _, p := range order {
		out = append(out, p.markdown(fullCodes[p]))
	}
	return out
}

// compareItems orders items by level, highest first, then first statement, those without one last, then full code.
func compareItems(a, b item) int {
	return cmp.Or(
		cmp.Compare(b.w.GetLevel(), a.w.GetLevel()),
		cmp.Compare(a.firstStatement(), b.firstStatement()),
		strings.Compare(a.w.GetFullCode(), b.w.GetFullCode()),
	)
}

// firstStatement is the first statement of this run that raised the item, after any statement when none did.
func (it item) firstStatement() int {
	if len(it.numbers) == 0 {
		return math.MaxInt
	}
	return it.numbers[0]
}

// itemParts is everything a warning item shows but its full code. Warnings of a list with equal parts share an item.
type itemParts struct {
	kind  itemKind
	code  warning.Code
	level warning.Level
	// rest is what follows the code: tag, link, message and recommendation, each led by its separator
	rest string
}

func (o *PreviewOutput) itemParts(it item, analysis *pgcontract.MigrationAnalysis) itemParts {
	p := itemParts{kind: it.kind, code: it.w.GetCode(), level: it.w.GetLevel()}
	if tag := o.itemTag(it); tag != "" {
		p.rest += " · " + tag
	}
	if link := itemLink(it, analysis); link != "" {
		p.rest += " · " + link
	}

	message := inlineText(it.w.GetText())
	struck := it.kind == itemFixed || it.kind == itemIgnoredOnPR || it.kind == itemIgnoredInConfig
	if struck && message != "" {
		message = "~~" + message + "~~"
	}
	p.rest += "<br>" + message
	if r, ok := it.w.(warning.Recommended); ok && !struck {
		if rec := oneLine(r.GetRecommendation()); rec != "" {
			p.rest += "<br>💡 *" + rec + "*"
		}
	}
	return p
}

// markdown writes the item on one source line, its parts separated by <br>: checkbox, level, full code, tag and link,
// then the message, the recommendation and the marker the GitHub Action reads the checkbox by. With several full
// codes, that line shows the bare code, and the checkbox and marker move to a sub-item line per full code.
func (p itemParts) markdown(fullCodes []string) string {
	head := func(code string) string { return levelLabel(p.level) + " · " + codeSpan(code) + p.rest }
	if len(fullCodes) == 1 {
		return "- " + p.checkbox() + head(fullCodes[0]) + p.marker(fullCodes[0])
	}
	var b strings.Builder
	b.WriteString("- " + head(string(p.code)))
	for _, fullCode := range fullCodes {
		b.WriteString("\n  - " + p.checkbox() + codeSpan(fullCode) + p.marker(fullCode))
	}
	return b.String()
}

// checkbox is ticked exactly when the warning is ignored on the PR, and left out when it is ignored in the config.
func (p itemParts) checkbox() string {
	switch p.kind {
	case itemIgnoredOnPR:
		return "[x] "
	case itemIgnoredInConfig:
		return ""
	}
	return "[ ] "
}

// marker is the comment the GitHub Action reads a checkbox by, empty for a warning ignored in the config.
func (p itemParts) marker(fullCode string) string {
	if p.kind == itemIgnoredInConfig {
		return ""
	}
	return " <!-- apercu:w=" + fullCode + " -->"
}

// itemTag says where the item comes from when its list doesn't: fixed, ignored in the config, carried over from an
// earlier run, or an idempotent warning raised again.
func (o *PreviewOutput) itemTag(it item) string {
	switch it.kind {
	case itemFixed:
		return "fixed"
	case itemIgnoredInConfig:
		return "ignored in apercu.yaml"
	case itemOpen:
		if o.buckets.Carried[it.w.GetFullCode()] {
			return "carried over"
		}
		if it.w.GetIsIdempotent() {
			return "recurring"
		}
	}
	return ""
}

// itemLink points at what raised the warning: the statements of this run, the explained query, or the SQL an earlier
// run stored with it.
func itemLink(it item, analysis *pgcontract.MigrationAnalysis) string {
	switch {
	case len(it.numbers) == 1:
		return fmt.Sprintf("%s %s", stmtRef(it.numbers[0]), codeSpan(cropSQL(analysis.Statements[it.numbers[0]-1].RawSQL)))
	case len(it.numbers) > 1:
		return compressRanges(it.numbers)
	}
	if linked, ok := it.w.(warning.ExplainLinked); ok {
		if _, query := linked.GetExplainQuery(); query != "" {
			return "query plan " + codeSpan(cropSQL(query))
		}
	}
	if q := it.w.GetQuery(); q != nil && q.Query != "" {
		return codeSpan(cropSQL(q.Query))
	}
	return ""
}

// inlineText keeps text on one line, and escapes < so a server error can't open an HTML tag or comment.
func inlineText(s string) string {
	return strings.ReplaceAll(oneLine(s), "<", "&lt;")
}

// levels are the emoji and name each warning level shows with.
var levels = map[warning.Level]struct{ emoji, name string }{
	warning.WarningLevelHigh:   {"🔴", "High"},
	warning.WarningLevelMedium: {"🟠", "Medium"},
	warning.WarningLevelLow:    {"🔵", "Low"},
}

// levelLabel is the level of a warning item: 🔴 **High**.
func levelLabel(level warning.Level) string {
	return levels[level].emoji + " **" + levels[level].name + "**"
}

// levelCell is the level of an Impact row, a dash for a relation without a reported warning.
func levelCell(level warning.Level) string {
	if level == 0 {
		return "—"
	}
	return levels[level].emoji + " " + levels[level].name
}

func impactCellsOf(row ImpactRow) impactCells {
	size := "unknown"
	if row.Prod != nil {
		size = format.CountPretty(row.Prod.RowCount) + " rows<br>" + format.BytesSizePretty(row.Prod.TableSize)
	}
	blocked := make([]string, 0, len(row.Blocked))
	for _, b := range row.Blocked {
		blocked = append(blocked, b.String())
	}
	return impactCells{
		Level:    levelCell(row.Level),
		Relation: tableCell(codeSpan(row.Relation.String())),
		Size:     size,
		Traffic:  trafficCell(row),
		Blocked:  strings.Join(blocked, "<br>"),
	}
}

// trafficCell is the traffic category of what the run blocks on the relation, then production's rates.
func trafficCell(row ImpactRow) string {
	if !row.Traffic.Known() {
		return "unknown"
	}
	s := trafficLabel(row.Traffic.Traffic)
	if row.Traffic.Pinned {
		s += " (pinned)"
	}
	if row.Traffic.Measured {
		s += fmt.Sprintf("<br>%s scans/s · %s writes/s", ratePretty(*row.Prod.ScanPerSecond), ratePretty(*row.Prod.WritesPerSecond))
	}
	return s
}

func trafficLabel(t pgcontract.Traffic) string {
	switch t {
	case pgcontract.TrafficHot:
		return "🔥 Hot"
	case pgcontract.TrafficWarm:
		return "🌤️ Warm"
	}
	return "🧊 Cold"
}

// ratePretty writes a per second rate: a decimal under 10, whole under 1000, then 1.9K.
func ratePretty(rate float64) string {
	switch {
	case rate == 0:
		return "0"
	case rate < 10:
		return strconv.FormatFloat(rate, 'f', 1, 64)
	case rate < 1000:
		return strconv.FormatFloat(rate, 'f', 0, 64)
	}
	return format.UCountPretty(uint64(math.Round(rate)))
}

func analysisSummary(shown, total int) string {
	if total == 1 {
		return "1 of 1 statement takes or holds a lock that blocks reads or writes, or carries a warning"
	}
	return fmt.Sprintf("%d of %d statements take or hold a lock that blocks reads or writes, or carry a warning", shown, total)
}

func analysisCellsOf(row AnalysisRow) analysisCells {
	var c analysisCells
	if row.Statement > 0 {
		c.Number = strconv.Itoa(row.Statement)
		c.Statement = tableCell(codeSpan(cropSQL(row.SQL)))
	}
	if !row.Relation.IsZero() {
		c.Relation = tableCell(codeSpan(row.Relation.String()))
	}

	c.Lock = "—"
	if row.Lock != pgcontract.LockNone {
		c.Lock = lockName(row.Lock)
	}
	var note string
	switch {
	case row.NotAnalysed:
		note = "not analysed, fails on production"
	case row.HeldLock != pgcontract.LockNone:
		note = fmt.Sprintf("held: %s from %s", lockName(row.HeldLock), stmtRef(row.HeldFrom))
	case row.Blocks() != BlockedNone:
		note = "blocks " + row.Blocks().String()
	}
	if note != "" {
		c.Lock += "<br><sub>" + note + "</sub>"
	}

	if row.HeldUntil > 0 {
		c.HeldUntil = stmtRef(row.HeldUntil)
		if row.HeldUntilCommand != "" {
			c.HeldUntil += " " + codeSpan(string(row.HeldUntilCommand))
		}
	}
	c.Op = "—"
	if row.Op != pgcontract.OpKindNone {
		c.Op = row.Op.String()
	}

	ws := slices.Clone(row.Warnings)
	slices.SortStableFunc(ws, func(a, b warning.Warning) int {
		return cmp.Or(cmp.Compare(b.GetLevel(), a.GetLevel()), strings.Compare(string(a.GetCode()), string(b.GetCode())))
	})
	codes := make([]string, 0, len(ws))
	for _, w := range ws {
		codes = append(codes, levels[w.GetLevel()].emoji+" "+tableCell(string(w.GetCode())))
	}
	c.Warnings = strings.Join(codes, "<br>")
	return c
}

func lockName(l pgcontract.Lock) string {
	return strings.ReplaceAll(l.String(), "_", " ")
}

// schemaDiffSummary counts the created, updated and deleted tables.
func schemaDiffSummary(diff map[string]*metricshelper.SchemaDiff) string {
	var created, updated, deleted int
	for _, d := range diff {
		if d == nil {
			continue
		}
		created += len(d.CreatedTables)
		updated += len(d.UpdatedTables)
		deleted += len(d.DeletedTables)
	}
	var s []string
	if created != 0 {
		s = append(s, fmt.Sprintf("%d created", created))
	}
	if updated != 0 {
		s = append(s, fmt.Sprintf("%d updated", updated))
	}
	if deleted != 0 {
		s = append(s, fmt.Sprintf("%d deleted", deleted))
	}
	return strings.Join(s, ", ")
}

// planChanges are the changes of an explained query in the order of the plans table, those needing attention first.
var planChanges = []struct {
	change ExplainChange
	label  string
}{
	{ExplainChangeBricked, "💥 Bricked"},
	{ExplainChangeRegression, "🔻 Regression"},
	{ExplainChangeError, "❌ Error"},
	{ExplainChangeNew, "🆕 New"},
	{ExplainChangeImprovement, "🟢 Improvement"},
	{ExplainChangeSame, "⚪ Same"},
}

// planChange is the rank and label of a change; a query whose post-migration EXPLAIN didn't run comes last, as a dash.
func planChange(c ExplainChange) (rank int, label string) {
	for i, pc := range planChanges {
		if pc.change == c {
			return i, pc.label
		}
	}
	return len(planChanges), "—"
}

// queryPlans is the plans table, and the details of the queries that regressed or broke.
func queryPlans(explains map[string][]OutputDatabaseExplainQuery) (rows []planCells, details []planDetail) {
	type plan struct {
		source string
		query  OutputDatabaseExplainQuery
		rank   int
		label  string
	}
	var plans []plan
	for source, queries := range explains {
		for _, q := range queries {
			rank, label := planChange(q.Change)
			plans = append(plans, plan{source: source, query: q, rank: rank, label: label})
		}
	}
	slices.SortStableFunc(plans, func(a, b plan) int {
		return cmp.Or(cmp.Compare(a.rank, b.rank), strings.Compare(a.source, b.source), strings.Compare(a.query.Query, b.query.Query))
	})

	for _, p := range plans {
		rows = append(rows, planCells{Query: tableCell(codeSpan(cropSQL(p.query.Query))), Source: sourceCell(p.source), Change: p.label})
		if !p.query.Regression {
			continue
		}
		source := html.EscapeString(p.source)
		if p.source != ExplainSourcePgStatStatements {
			source = "<code>" + source + "</code>"
		}
		details = append(details, planDetail{
			Summary: p.label + " · " + source,
			SQL:     p.query.Query,
			Before:  planText(p.query.PreMigrationRun),
			After:   planText(p.query.PostMigrationRun),
		})
	}
	return rows, details
}

func sourceCell(source string) string {
	if source == ExplainSourcePgStatStatements {
		return source
	}
	return tableCell(codeSpan(source))
}

// planText is an EXPLAIN's plan, or its error as psql prints it.
func planText(run *OutputDatabaseMigrationExplainQueryRun) string {
	switch {
	case run == nil:
		return "not run"
	case run.Error != "":
		return "ERROR:  " + run.Error
	case run.ExplainedQuery != nil:
		return run.ExplainedQuery.String()
	}
	return "no plan"
}

// fence wraps text in a fenced code block, fenced with more backticks than any run of them in the text.
func fence(info, text string) string {
	f := strings.Repeat("`", max(3, longestRun(text, '`')+1))
	return f + info + "\n" + strings.TrimRight(text, "\n") + "\n" + f
}

package warning

import (
	"apercu-cli/config"
	"apercu-cli/helper"
	"apercu-cli/internal/pgcontract"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testFindingCode pgcontract.Code = "R-TEST-FINDING"

// Registered once before the parallel tests read the converter map.
func init() {
	RegisterFindingCodes(testFindingCode)
}

var (
	findingOrders = pgcontract.NewRelation("public", "orders", pgcontract.RelationKindTable)
	findingUsers  = pgcontract.NewRelation("public", "users", pgcontract.RelationKindTable)
)

func newTestFinding(level pgcontract.Level, targets ...pgcontract.Relation) pgcontract.Finding {
	f := pgcontract.Finding{
		Code:     testFindingCode,
		Severity: pgcontract.SeverityWarn,
		Message:  "something risky",
		Level:    level,
	}
	for _, r := range targets {
		f.Targets = append(f.Targets, pgcontract.Target{Relation: r, Lock: pgcontract.LockAccessExclusive, Role: pgcontract.TargetRoleDirect})
	}
	return f
}

func TestNewFindingWarnings_Gating(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		severity pgcontract.Severity
		level    pgcontract.Level
		want     Level
		keep     bool
	}{
		{"warn_low", pgcontract.SeverityWarn, pgcontract.LevelLow, WarningLevelLow, true},
		{"warn_medium", pgcontract.SeverityWarn, pgcontract.LevelMedium, WarningLevelMedium, true},
		{"warn_high", pgcontract.SeverityWarn, pgcontract.LevelHigh, WarningLevelHigh, true},
		{"warn_unset", pgcontract.SeverityWarn, pgcontract.LevelUnset, 0, false},
		{"info", pgcontract.SeverityInfo, pgcontract.LevelUnset, 0, false},
		{"error", pgcontract.SeverityError, pgcontract.LevelHigh, 0, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newTestFinding(tc.level, findingOrders)
			f.Severity = tc.severity
			got := NewFindingWarnings(f, "ALTER TABLE public.orders ...")
			if !tc.keep {
				assert.Nil(t, got)
				return
			}
			require.Len(t, got, 1)
			assert.Equal(t, tc.want, got[0].GetLevel())
		})
	}
}

func TestNewFindingWarnings_Values(t *testing.T) {
	t.Parallel()

	sql := "ALTER TABLE public.orders ADD CONSTRAINT fk FOREIGN KEY (user_id) REFERENCES public.users (id)"
	got := NewFindingWarnings(newTestFinding(pgcontract.LevelMedium, findingOrders, findingUsers), sql)
	require.Len(t, got, 2)

	w := got[0]
	assert.Equal(t, "something risky", w.GetText())
	assert.Equal(t, w.GetText(), w.GetTextLong())
	assert.Equal(t, Code(testFindingCode), w.GetCode())
	assert.False(t, w.GetIsIdempotent())
	assert.Equal(t, sql, w.GetQuery().Query)
	assert.Equal(t, []helper.FullRelationName{findingOrders.Name, findingUsers.Name}, w.GetQuery().AffectedTables)
}

func TestNewFindingWarnings_OneWarningPerRelation(t *testing.T) {
	t.Parallel()

	f := newTestFinding(pgcontract.LevelHigh, findingOrders, findingUsers, findingOrders)
	got := NewFindingWarnings(f, "q")
	require.Len(t, got, 2, "a relation targeted twice yields a single warning")

	assert.Equal(t, "R-TEST-FINDING.public.orders", got[0].GetFullCode())
	assert.Equal(t, "R-TEST-FINDING.public.users", got[1].GetFullCode())
	assert.Equal(t, findingOrders.Name, got[0].(RelationLinked).GetRelation())
	assert.Equal(t, findingUsers.Name, got[1].(RelationLinked).GetRelation())
	assert.Same(t, got[0].GetQuery(), got[1].GetQuery(), "warnings of one statement share its query")
}

func TestNewFindingWarnings_NoTarget(t *testing.T) {
	t.Parallel()

	got := NewFindingWarnings(newTestFinding(pgcontract.LevelLow), "VACUUM")
	require.Len(t, got, 1)
	assert.Equal(t, "R-TEST-FINDING", got[0].GetFullCode())
	assert.Empty(t, got[0].GetQuery().AffectedTables)
	assert.Zero(t, got[0].(RelationLinked).GetRelation())
}

func TestNewFindingWarnings_FullCodeFormatsKey(t *testing.T) {
	t.Parallel()

	r := pgcontract.NewRelation("my schema", "a.b", pgcontract.RelationKindTable)
	got := NewFindingWarnings(newTestFinding(pgcontract.LevelLow, r), "q")
	require.Len(t, got, 1)
	assert.Equal(t, "R-TEST-FINDING.my_schema.a.b", got[0].GetFullCode())
}

func TestFindingWarningConverter_RoundTrip(t *testing.T) {
	t.Parallel()

	f := newTestFinding(pgcontract.LevelHigh, findingOrders, findingUsers)
	f.GradingSource = pgcontract.GradingSourceDefault
	for _, w := range NewFindingWarnings(f, "q") {
		got := roundTrip(t, w, nil)
		assertEquivalent(t, w, got)
		assert.Equal(t, w.GetQuery(), got.GetQuery())
		assert.Equal(t, pgcontract.GradingSourceDefault, got.(*FindingWarning).finding.GradingSource)
	}
}

func TestFindingWarning_Recommendation(t *testing.T) {
	t.Parallel()

	f := newTestFinding(pgcontract.LevelHigh, findingOrders)
	f.Recommendation = "do it the safe way"
	w := NewFindingWarnings(f, "q")[0]
	require.Implements(t, (*Recommended)(nil), w)
	assert.Equal(t, "do it the safe way", w.(Recommended).GetRecommendation())
	assert.Equal(t, "do it the safe way", roundTrip(t, w, nil).(Recommended).GetRecommendation(), "a carried-over warning keeps it")

	none := NewFindingWarnings(newTestFinding(pgcontract.LevelHigh, findingOrders), "q")[0]
	assert.Empty(t, roundTrip(t, none, nil).(Recommended).GetRecommendation())
	assert.NotContains(t, string(mustState(t, none)), "recommendation", "an empty one stays out of the payload")

	_, isRecommended := NewErrorWarnings(newTestError(findingOrders), "q")[0].(Recommended)
	assert.False(t, isRecommended, "only findings carry a recommendation")
}

func TestFindingWarningConverter_UnregisteredCodeSkipped(t *testing.T) {
	t.Parallel()

	f := newTestFinding(pgcontract.LevelHigh, findingOrders)
	f.Code = "R-TEST-UNREGISTERED"
	w := NewFindingWarnings(f, "q")[0]

	assert.Nil(t, rebuildWarning(w.GetFullCode(), mustState(t, w), nil))
}

func TestReconcile_FindingIgnoredPerRelation(t *testing.T) {
	t.Parallel()

	warnings := NewFindingWarnings(newTestFinding(pgcontract.LevelHigh, findingOrders, findingUsers), "q")
	require.Len(t, warnings, 2)
	orders, users := warnings[0], warnings[1]

	dbState := config.NewDatabaseState()
	dbState.IgnoredWarnings[orders.GetFullCode()] = mustState(t, orders)
	dbState.LastWarnings[orders.GetFullCode()] = mustState(t, orders)

	store := NewWarningStore()
	for _, w := range warnings {
		store.AddWarning(w)
	}

	b := store.ReconcileWarningsWithState(&dbState, nil, nil)
	assert.Equal(t, Warnings{users}, b.New, "users is new")
	assert.Equal(t, IgnoredWarnings{{Warning: orders, Source: IgnoredOnPR}}, b.Ignored, "orders was reported last run and is now ignored")
	assert.Equal(t, []Warning{users}, store.GetWarningsRaw(), "only orders is filtered out")
	_, ok := dbState.LastWarnings[users.GetFullCode()]
	assert.True(t, ok, "ignoring orders must not affect users")
	_, ok = dbState.LastWarnings[orders.GetFullCode()]
	assert.False(t, ok, "ignored orders must not be persisted")
}

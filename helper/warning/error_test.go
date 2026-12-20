package warning

import (
	"apercu-cli/helper"
	"apercu-cli/internal/pgcontract"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testErrorCode pgcontract.Code = "V-TEST-ERROR"

// Registered once before the parallel tests read the converter map.
func init() {
	RegisterErrorCodes(testErrorCode)
}

func newTestError(relations ...pgcontract.Relation) pgcontract.Error {
	return pgcontract.Error{
		Code:      testErrorCode,
		Message:   "SET EXPRESSION AS requires PostgreSQL 17, production runs 16",
		Relations: relations,
	}
}

func TestNewErrorWarnings_OnePerRelation(t *testing.T) {
	t.Parallel()

	const sql = "VACUUM ONLY public.orders, public.users"
	got := NewErrorWarnings(newTestError(findingOrders, findingUsers), sql)
	require.Len(t, got, 2)

	assert.Equal(t, "V-TEST-ERROR.public.orders", got[0].GetFullCode())
	assert.Equal(t, "V-TEST-ERROR.public.users", got[1].GetFullCode())
	assert.Equal(t, findingOrders.Name, got[0].(RelationLinked).GetRelation())
	assert.Equal(t, findingUsers.Name, got[1].(RelationLinked).GetRelation())
	for _, w := range got {
		assert.Equal(t, WarningLevelHigh, w.GetLevel(), "production refuses the statement")
		assert.False(t, w.GetIsIdempotent(), "the migration runs once on the preview")
		assert.Equal(t, "SET EXPRESSION AS requires PostgreSQL 17, production runs 16", w.GetText())
		assert.Equal(t, sql, w.GetQuery().Query)
		assert.Equal(t, []helper.FullRelationName{findingOrders.Name, findingUsers.Name}, w.GetQuery().AffectedTables)
	}
}

func TestNewErrorWarnings_NoRelation(t *testing.T) {
	t.Parallel()

	got := NewErrorWarnings(newTestError(), "q")
	require.Len(t, got, 1)
	assert.Equal(t, "V-TEST-ERROR", got[0].GetFullCode())
	assert.Empty(t, got[0].GetQuery().AffectedTables)
}

func TestNewErrorWarnings_UnregisteredCodeSkipped(t *testing.T) {
	t.Parallel()

	e := newTestError(findingOrders)
	e.Code = "R-TEST-UNREGISTERED"
	assert.Nil(t, NewErrorWarnings(e, "q"), "only registered errors become warnings")
}

func TestErrorWarningConverter_RoundTrip(t *testing.T) {
	t.Parallel()

	for _, w := range NewErrorWarnings(newTestError(findingOrders, findingUsers), "q") {
		got := roundTrip(t, w, nil)
		assertEquivalent(t, w, got)
		assert.Equal(t, w.GetQuery(), got.GetQuery())
		assert.Equal(t, w.(*ErrorWarning).err, got.(*ErrorWarning).err)
	}
}

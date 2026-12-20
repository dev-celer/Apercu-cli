package warning

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewIgnoreList(t *testing.T) {
	t.Parallel()

	l, err := NewIgnoreList([]string{"HIGH_WAL_VOLUME", "STATE_FILE_OPEN_ERR._tmp_x", string(testFindingCode)})
	require.NoError(t, err)
	assert.Len(t, l, 3)

	_, err = NewIgnoreList([]string{"HIGH_WAL_VOLUME", "NOPE", "NOPE.public.users"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), `"NOPE", "NOPE.public.users"`, "every unregistered entry is named")
	assert.NotContains(t, err.Error(), "HIGH_WAL_VOLUME")
}

func TestIgnoreList_Matches(t *testing.T) {
	t.Parallel()

	l := mustIgnoreList(t, "HIGH_WAL_VOLUME", "R-TEST-FINDING.public.orders")

	cases := []struct {
		fullCode string
		want     bool
	}{
		{"HIGH_WAL_VOLUME", true},              // code entry, warning without key
		{"HIGH_WAL_VOLUME.some_key", true},     // code entry, any key
		{"R-TEST-FINDING.public.orders", true}, // full code entry
		{"R-TEST-FINDING.public.users", false}, // not on another relation
		{"R-TEST-FINDING", false},              // not on the code alone
		{"STATE_FILE_OPEN_ERR._tmp_x", false},
	}
	for _, tc := range cases {
		assert.Equal(t, tc.want, l.Matches(tc.fullCode), tc.fullCode)
	}
	assert.False(t, IgnoreList(nil).Matches("HIGH_WAL_VOLUME"), "a nil list matches nothing")
}

func mustIgnoreList(t *testing.T, entries ...string) IgnoreList {
	t.Helper()
	l, err := NewIgnoreList(entries)
	require.NoError(t, err)
	return l
}

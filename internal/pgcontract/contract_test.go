package pgcontract

import (
	"apercu-cli/helper"
	"apercu-cli/helper/warning_interface"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"
)

func TestLockOrdinals(t *testing.T) {
	t.Parallel()

	// The ordinals are PostgreSQL's own LOCKMODE numbering; rules compare with
	// `<` and max(), so a shifted value silently mis-grades every statement.
	expected := map[Lock]uint8{
		LockNone:                 0,
		LockAccessShare:          1,
		LockRowShare:             2,
		LockRowExclusive:         3,
		LockShareUpdateExclusive: 4,
		LockShare:                5,
		LockShareRowExclusive:    6,
		LockExclusive:            7,
		LockAccessExclusive:      8,
	}

	for lock, ordinal := range expected {
		assert.Equal(t, ordinal, uint8(lock), "%s", lock)
	}
	assert.False(t, LockNone.IsValid())
	assert.True(t, LockAccessShare.IsValid())
	assert.True(t, LockAccessExclusive.IsValid())
	assert.False(t, Lock(9).IsValid())
}

func TestLockBlocking(t *testing.T) {
	t.Parallel()

	tests := []struct {
		lock         Lock
		blocksReads  bool
		blocksWrites bool
	}{
		{LockNone, false, false},
		{LockAccessShare, false, false},
		{LockRowShare, false, false},
		{LockRowExclusive, false, false},
		{LockShareUpdateExclusive, false, false},
		{LockShare, false, true},
		{LockShareRowExclusive, false, true},
		{LockExclusive, false, true},
		{LockAccessExclusive, true, true},
	}

	for _, test := range tests {
		t.Run(test.lock.String(), func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, test.blocksReads, test.lock.IsReadBlocking())
			assert.Equal(t, test.blocksWrites, test.lock.IsWriteBlocking())
			assert.Equal(t, test.blocksReads || test.blocksWrites, test.lock.BlocksTraffic())
		})
	}
}

func TestParseLock(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		input    string
		expected Lock
		wantErr  bool
	}{
		{name: "canonical", input: "ACCESS_EXCLUSIVE", expected: LockAccessExclusive},
		{name: "short", input: "AEL", expected: LockAccessExclusive},
		{name: "spaced", input: "ACCESS EXCLUSIVE", expected: LockAccessExclusive},
		{name: "lowercase", input: "access exclusive", expected: LockAccessExclusive},
		{name: "pg_locks mode", input: "AccessExclusiveLock", expected: LockAccessExclusive},
		{name: "pg_locks share", input: "ShareLock", expected: LockShare},
		{name: "pg_locks row share", input: "RowShareLock", expected: LockRowShare},
		{name: "padded", input: "  SUE  ", expected: LockShareUpdateExclusive},
		{name: "empty is none", input: "", expected: LockNone},
		{name: "explicit none", input: "NONE", expected: LockNone},
		{name: "unknown", input: "SUPER EXCLUSIVE", wantErr: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			lock, err := ParseLock(test.input)
			if test.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, test.expected, lock)
		})
	}
}

func TestLockSerialization(t *testing.T) {
	t.Parallel()

	for lock := LockNone; lock <= LockAccessExclusive; lock++ {
		t.Run(lock.String(), func(t *testing.T) {
			t.Parallel()

			asJSON, err := json.Marshal(lock)
			require.NoError(t, err)

			var fromJSON Lock
			require.NoError(t, json.Unmarshal(asJSON, &fromJSON))
			assert.Equal(t, lock, fromJSON)

			asYAML, err := yaml.Marshal(lock)
			require.NoError(t, err)

			var fromYAML Lock
			require.NoError(t, yaml.Unmarshal(asYAML, &fromYAML))
			assert.Equal(t, lock, fromYAML)
		})
	}

	// State files written by the previous classifier hold the canonical spelling;
	// they must keep round-tripping byte for byte.
	asJSON, err := json.Marshal(LockShareUpdateExclusive)
	require.NoError(t, err)
	assert.JSONEq(t, `"SHARE_UPDATE_EXCLUSIVE"`, string(asJSON))
}

func TestMaxLock(t *testing.T) {
	t.Parallel()

	assert.Equal(t, LockNone, MaxLock())
	assert.Equal(t, LockAccessShare, MaxLock(LockAccessShare))
	assert.Equal(t, LockAccessExclusive, MaxLock(LockShare, LockAccessExclusive, LockRowShare))
	assert.Equal(t, LockShare, MaxLock(LockNone, LockShare, LockShareUpdateExclusive))
}

// lockModes is every real lock mode, by ordinal.
var lockModes = []Lock{
	LockAccessShare, LockRowShare, LockRowExclusive, LockShareUpdateExclusive,
	LockShare, LockShareRowExclusive, LockExclusive, LockAccessExclusive,
}

func TestLockConflictMatrix(t *testing.T) {
	t.Parallel()

	// PostgreSQL's documentation, table 13.2 "Conflicting Lock Modes": the row is the mode requested, the column
	// the mode another transaction holds, X where the request has to wait.
	table := map[Lock]string{
		//                         AS RS RE SUE SH SRE EXCL AEL
		LockAccessShare:          ".  .  .  .   .  .   .    X",
		LockRowShare:             ".  .  .  .   .  .   X    X",
		LockRowExclusive:         ".  .  .  .   X  X   X    X",
		LockShareUpdateExclusive: ".  .  .  X   X  X   X    X",
		LockShare:                ".  .  X  X   .  X   X    X",
		LockShareRowExclusive:    ".  .  X  X   X  X   X    X",
		LockExclusive:            ".  X  X  X   X  X   X    X",
		LockAccessExclusive:      "X  X  X  X   X  X   X    X",
	}

	for _, requested := range lockModes {
		marks := strings.Fields(table[requested])
		require.Len(t, marks, len(lockModes), "%s", requested)
		for i, held := range lockModes {
			assert.Equalf(t, marks[i] == "X", requested.ConflictsWith(held), "%s requested while %s is held", requested.Short(), held.Short())
			assert.Equalf(t, requested.ConflictsWith(held), held.ConflictsWith(requested), "%s and %s", requested.Short(), held.Short())
		}
	}

	var selfConflicting []Lock
	for _, lock := range lockModes {
		if lock.ConflictsWith(lock) {
			selfConflicting = append(selfConflicting, lock)
		}
		assert.False(t, lock.ConflictsWith(LockNone), "%s", lock)
		assert.False(t, LockNone.ConflictsWith(lock), "%s", lock)
	}
	assert.Equal(t, []Lock{LockShareUpdateExclusive, LockShareRowExclusive, LockExclusive, LockAccessExclusive}, selfConflicting)
	assert.Zero(t, Lock(9).Conflicts())
}

func TestLockSet(t *testing.T) {
	t.Parallel()

	set := LockSetOf(LockShare, LockNone, LockRowExclusive, LockShare, Lock(9))
	assert.Equal(t, []Lock{LockRowExclusive, LockShare}, set.Locks(), "LockNone and unknown modes are left out")
	assert.True(t, set.Has(LockShare))
	assert.False(t, set.Has(LockShareRowExclusive))
	assert.False(t, set.Has(LockNone))
	assert.Equal(t, "{RE,SH}", set.String())
	assert.Equal(t, "{}", LockSet(0).String())
	assert.Equal(t, set, LockSetOf(LockRowExclusive).With(LockShare).With(LockNone))

	assert.Equal(t, LockShareRowExclusive.Conflicts(), set.Conflicts(), "SHARE and ROW EXCLUSIVE together block what SHARE ROW EXCLUSIVE does")
	assert.Zero(t, LockSet(0).Conflicts())
}

func TestLockSetCovers(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		held    LockSet
		taken   Lock
		covered bool
	}{
		{name: "nothing held covers nothing", held: LockSetOf(), taken: LockAccessShare, covered: false},
		{name: "the same mode again", held: LockSetOf(LockRowExclusive), taken: LockRowExclusive, covered: true},
		{name: "ACCESS EXCLUSIVE covers every mode", held: LockSetOf(LockAccessExclusive), taken: LockExclusive, covered: true},
		{name: "SHARE UPDATE EXCLUSIVE covers ROW EXCLUSIVE", held: LockSetOf(LockShareUpdateExclusive), taken: LockRowExclusive, covered: true},
		{name: "ROW EXCLUSIVE does not cover SHARE UPDATE EXCLUSIVE", held: LockSetOf(LockRowExclusive), taken: LockShareUpdateExclusive, covered: false},
		{name: "SHARE covers ROW SHARE", held: LockSetOf(LockShare), taken: LockRowShare, covered: true},
		{name: "SHARE does not cover ROW EXCLUSIVE, which blocks SHARE", held: LockSetOf(LockShare), taken: LockRowExclusive, covered: false},
		{name: "SHARE does not cover SHARE UPDATE EXCLUSIVE, which blocks SHARE", held: LockSetOf(LockShare), taken: LockShareUpdateExclusive, covered: false},
		{name: "ROW EXCLUSIVE and SHARE UPDATE EXCLUSIVE do not cover SHARE", held: LockSetOf(LockRowExclusive, LockShareUpdateExclusive), taken: LockShare, covered: false},
		{name: "SHARE and ROW EXCLUSIVE cover SHARE ROW EXCLUSIVE", held: LockSetOf(LockShare, LockRowExclusive), taken: LockShareRowExclusive, covered: true},
		{name: "SHARE and SHARE UPDATE EXCLUSIVE cover SHARE ROW EXCLUSIVE", held: LockSetOf(LockShare, LockShareUpdateExclusive), taken: LockShareRowExclusive, covered: true},
		{name: "SHARE and ROW EXCLUSIVE do not cover EXCLUSIVE", held: LockSetOf(LockShare, LockRowExclusive), taken: LockExclusive, covered: false},
		{name: "LockNone is always covered", held: LockSetOf(), taken: LockNone, covered: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, test.covered, test.held.Covers(test.taken), "%v then %s", test.held, test.taken.Short())
		})
	}
}

func TestOpKind(t *testing.T) {
	t.Parallel()

	expected := map[OpKind]uint8{
		OpKindNone:       0,
		OpKindMetadata:   1,
		OpKindDML:        2,
		OpKindConcurrent: 3,
		OpKindScan:       4,
		OpKindRewrite:    5,
	}
	for kind, ordinal := range expected {
		assert.Equal(t, ordinal, uint8(kind), "%s", kind)
	}

	assert.True(t, OpKindScan.ScalesWithTableSize())
	assert.True(t, OpKindRewrite.ScalesWithTableSize())
	assert.False(t, OpKindConcurrent.ScalesWithTableSize())
	assert.Equal(t, OpKindRewrite, MaxOpKind(OpKindMetadata, OpKindRewrite, OpKindScan))
	assert.Equal(t, OpKindNone, MaxOpKind())
}

func TestParseOpKind(t *testing.T) {
	t.Parallel()

	tests := []struct {
		input    string
		expected OpKind
		wantErr  bool
	}{
		{input: "METADATA", expected: OpKindMetadata},
		{input: "metadata", expected: OpKindMetadata},
		{input: "REWRITE", expected: OpKindRewrite},
		{input: "", expected: OpKindNone},
		{input: "VACUUM", wantErr: true},
	}

	for _, test := range tests {
		t.Run(test.input, func(t *testing.T) {
			t.Parallel()
			kind, err := ParseOpKind(test.input)
			if test.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, test.expected, kind)
		})
	}
}

func TestOpKindSerialization(t *testing.T) {
	t.Parallel()

	for kind := OpKindNone; kind <= OpKindRewrite; kind++ {
		asJSON, err := json.Marshal(kind)
		require.NoError(t, err)

		var fromJSON OpKind
		require.NoError(t, json.Unmarshal(asJSON, &fromJSON))
		assert.Equal(t, kind, fromJSON)

		asYAML, err := yaml.Marshal(kind)
		require.NoError(t, err)

		var fromYAML OpKind
		require.NoError(t, yaml.Unmarshal(asYAML, &fromYAML))
		assert.Equal(t, kind, fromYAML)
	}
}

func TestRelationKindFromRelkind(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		relkind  string
		expected RelationKind
	}{
		{name: "ordinary table", relkind: "r", expected: RelationKindTable},
		{name: "partitioned table", relkind: "p", expected: RelationKindPartitionedTable},
		{name: "index", relkind: "i", expected: RelationKindIndex},
		{name: "partitioned index is case sensitive", relkind: "I", expected: RelationKindPartitionedIndex},
		{name: "view", relkind: "v", expected: RelationKindView},
		{name: "materialized view", relkind: "m", expected: RelationKindMaterializedView},
		{name: "sequence is uppercase", relkind: "S", expected: RelationKindSequence},
		{name: "lowercase s is not a sequence", relkind: "s", expected: RelationKindUnknown},
		{name: "foreign table", relkind: "f", expected: RelationKindForeignTable},
		{name: "toast", relkind: "t", expected: RelationKindToastTable},
		{name: "empty", relkind: "", expected: RelationKindUnknown},
		{name: "too long", relkind: "rr", expected: RelationKindUnknown},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, test.expected, RelationKindFromRelkind(test.relkind))
		})
	}
}

func TestRelationKindPredicates(t *testing.T) {
	t.Parallel()

	assert.True(t, RelationKindTable.IsTable())
	assert.True(t, RelationKindPartitionedTable.IsTable())
	assert.False(t, RelationKindView.IsTable())
	assert.True(t, RelationKindPartitionedIndex.IsIndex())
	assert.True(t, RelationKindPartitionedTable.IsPartitioned())
	assert.False(t, RelationKindIndex.IsPartitioned())
}

func TestTargetSerializationKeepsKind(t *testing.T) {
	t.Parallel()

	// helper.FullTableName marshals itself to a bare string, so a Relation that
	// embedded it would serialize as a name and silently drop the kind.
	target := Target{
		Relation: NewRelation("public", "orders", RelationKindPartitionedTable),
		Lock:     LockAccessExclusive,
		OpKind:   OpKindRewrite,
		Role:     TargetRoleExpanded,
	}

	asJSON, err := json.Marshal(target)
	require.NoError(t, err)
	assert.JSONEq(t,
		`{"relation":{"name":"public.orders","kind":"PARTITIONED_TABLE"},"lock":"ACCESS_EXCLUSIVE","op_kind":"REWRITE","role":"EXPANDED"}`,
		string(asJSON))

	var fromJSON Target
	require.NoError(t, json.Unmarshal(asJSON, &fromJSON))
	assert.Equal(t, target, fromJSON)

	asYAML, err := yaml.Marshal(target)
	require.NoError(t, err)

	var fromYAML Target
	require.NoError(t, yaml.Unmarshal(asYAML, &fromYAML))
	assert.Equal(t, target, fromYAML)
}

func TestTargetRoleAndSeverity(t *testing.T) {
	t.Parallel()

	// The zero value is the common case: a relation the statement names itself.
	assert.Equal(t, TargetRoleDirect, TargetRole(0))

	role, err := ParseTargetRole("implicit")
	require.NoError(t, err)
	assert.Equal(t, TargetRoleImplicit, role)

	_, err = ParseTargetRole("inferred")
	assert.Error(t, err)

	severity, err := ParseSeverity("warn")
	require.NoError(t, err)
	assert.Equal(t, SeverityWarn, severity)

	assert.Equal(t, "ERROR", SeverityError.String())

	asJSON, err := json.Marshal(SeverityError)
	require.NoError(t, err)
	assert.JSONEq(t, `"ERROR"`, string(asJSON))
}

func TestVersionFromNum(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		num      int
		expected Version
	}{
		{name: "15.4", num: 150004, expected: Version15},
		{name: "17.0", num: 170000, expected: Version17},
		{name: "18.1", num: 180001, expected: Version18},
		{name: "9.6 is out of range", num: 90600, expected: VersionUnknown},
		{name: "zero", num: 0, expected: VersionUnknown},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, test.expected, VersionFromNum(test.num))
		})
	}

	assert.True(t, Version15.IsSupported())
	assert.True(t, Version18.IsSupported())
	assert.False(t, Version(14).IsSupported())
	assert.False(t, VersionUnknown.IsSupported())
}

func TestVersionRangeContains(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		rng      VersionRange
		version  Version
		expected bool
	}{
		{name: "unbounded contains 15", rng: AnyVersion, version: Version15, expected: true},
		{name: "unbounded does not contains unknown", rng: AnyVersion, version: VersionUnknown, expected: false},
		{name: "at least 18 excludes 17", rng: AtLeast(Version18), version: Version17, expected: false},
		{name: "at least 18 contains 18", rng: AtLeast(Version18), version: Version18, expected: true},
		{name: "at most 16 contains 15", rng: AtMost(Version16), version: Version15, expected: true},
		{name: "at most 16 excludes 17", rng: AtMost(Version16), version: Version17, expected: false},
		{name: "between contains bound", rng: Between(Version15, Version18), version: Version18, expected: true},
		{name: "exactly", rng: Exactly(Version17), version: Version17, expected: true},
		// With production unreachable there is no version to gate on, so a
		// version-conditional rule must not fire on a guess.
		{name: "bounded excludes unknown", rng: AtLeast(Version18), version: VersionUnknown, expected: false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, test.expected, test.rng.Contains(test.version))
		})
	}
}

func TestVersionRangeOverlaps(t *testing.T) {
	t.Parallel()

	assert.True(t, AtLeast(Version18).Overlaps(Between(Version17, Version18)))
	assert.False(t, AtLeast(Version18).Overlaps(AtMost(Version17)))
	assert.True(t, AnyVersion.Overlaps(Exactly(Version15)))
	assert.False(t, Exactly(Version15).Overlaps(Exactly(Version16)))
}

func TestVersionRangeContainsRange(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		rng      VersionRange
		other    VersionRange
		expected bool
	}{
		{name: "anything is inside unbounded", rng: AnyVersion, other: Between(Version15, Version18), expected: true},
		{name: "unbounded is inside nothing bounded", rng: Between(Version15, Version18), other: AnyVersion, expected: false},
		{name: "18+ holds 18+", rng: AtLeast(Version18), other: AtLeast(Version18), expected: true},
		{name: "18+ does not hold 15-18", rng: AtLeast(Version18), other: Between(Version15, Version18), expected: false},
		{name: "18+ does not hold an open lower bound", rng: AtLeast(Version18), other: AtMost(Version18), expected: false},
		{name: "15-18 holds a single version inside it", rng: Between(Version15, Version18), other: Exactly(Version17), expected: true},
		{name: "15-17 does not hold 18", rng: Between(Version15, Version17), other: Exactly(Version18), expected: false},
		{name: "a range holds itself", rng: Between(Version16, Version17), other: Between(Version16, Version17), expected: true},
		{name: "overlapping is not containing", rng: AtLeast(Version17), other: Between(Version15, Version18), expected: false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, test.expected, test.rng.ContainsRange(test.other))
			if test.expected {
				assert.True(t, test.rng.Overlaps(test.other), "containing implies overlapping")
			}
		})
	}
}

func TestLevel(t *testing.T) {
	t.Parallel()

	assert.Equal(t, LevelUnset, Level(0))
	assert.False(t, LevelUnset.Decided())
	assert.True(t, LevelLow.Decided())
	assert.Equal(t, LevelHigh, MaxLevel(LevelLow, LevelHigh, LevelMedium))
	assert.Equal(t, LevelUnset, MaxLevel())

	// Test that level can be converted to warning's level.
	assert.Equal(t, uint8(warning_interface.WarningLevelLow), uint8(LevelLow))
	assert.Equal(t, uint8(warning_interface.WarningLevelMedium), uint8(LevelMedium))
	assert.Equal(t, uint8(warning_interface.WarningLevelHigh), uint8(LevelHigh))

	for _, spelling := range []string{"high", "HIGH", "High"} {
		level, err := ParseLevel(spelling)
		require.NoError(t, err)
		assert.Equal(t, LevelHigh, level)
	}
	unset, err := ParseLevel("")
	require.NoError(t, err)
	assert.Equal(t, LevelUnset, unset)

	_, err = ParseLevel("screaming")
	assert.Error(t, err)

	for _, level := range []Level{LevelUnset, LevelLow, LevelMedium, LevelHigh} {
		asJSON, err := json.Marshal(level)
		require.NoErrorf(t, err, "%s", level)

		var fromJSON Level
		require.NoError(t, json.Unmarshal(asJSON, &fromJSON))
		assert.Equal(t, level, fromJSON)

		asYAML, err := yaml.Marshal(level)
		require.NoError(t, err)

		var fromYAML Level
		require.NoError(t, yaml.Unmarshal(asYAML, &fromYAML))
		assert.Equal(t, level, fromYAML)
	}
}

func TestFindingLevelIsOmittedWhenUndecided(t *testing.T) {
	t.Parallel()

	undecided, err := json.Marshal(Finding{Code: "R-AT-ADDCOL", Severity: SeverityInfo, Message: "m"})
	require.NoError(t, err)
	assert.NotContains(t, string(undecided), "level")
	assert.NotContains(t, string(undecided), "grading_source")

	decided, err := json.Marshal(Finding{Code: "V-01", Severity: SeverityWarn, Message: "m", Level: LevelHigh, GradingSource: GradingSourceDefault})
	require.NoError(t, err)
	assert.Contains(t, string(decided), `"level":"HIGH"`)
	assert.Contains(t, string(decided), `"grading_source":"DEFAULT"`)
}

func TestVersionRangeString(t *testing.T) {
	t.Parallel()

	tests := []struct {
		rng      VersionRange
		expected string
	}{
		{rng: AnyVersion, expected: "any"},
		{rng: Exactly(Version17), expected: "17"},
		{rng: AtLeast(Version18), expected: "18+"},
		{rng: AtMost(Version16), expected: "<=16"},
		{rng: Between(Version15, Version18), expected: "15-18"},
	}

	for _, test := range tests {
		t.Run(test.expected, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, test.expected, test.rng.String())

			parsed, err := ParseVersionRange(test.expected)
			require.NoError(t, err)
			assert.Equal(t, test.rng, parsed)
		})
	}

	_, err := ParseVersionRange("fifteen")
	assert.Error(t, err)
}

func TestVersionRangeIntersect(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		a, b     VersionRange
		expected VersionRange
	}{
		{"any changes nothing", Between(Version15, Version18), AnyVersion, Between(Version15, Version18)},
		{"a floor raises the floor", Between(Version15, Version18), AtLeast(Version17), Between(Version17, Version18)},
		{"a lower floor is already met", Between(Version17, Version18), AtLeast(Version15), Between(Version17, Version18)},
		{"a ceiling lowers the ceiling", Between(Version15, Version18), AtMost(Version16), Between(Version15, Version16)},
		{"an unbounded side takes the other's", AtLeast(Version16), AtMost(Version17), Between(Version16, Version17)},
		{"disjoint bounds come back empty", AtLeast(Version18), AtMost(Version17), Between(Version18, Version17)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, test.expected, test.a.Intersect(test.b))
			assert.Equal(t, test.expected, test.b.Intersect(test.a), "intersection does not depend on the order")
		})
	}
}

func TestVersionRangeIsEmpty(t *testing.T) {
	t.Parallel()

	assert.True(t, Between(Version18, Version17).IsEmpty())
	assert.False(t, Exactly(Version17).IsEmpty())
	assert.False(t, AnyVersion.IsEmpty())
	assert.False(t, AtLeast(Version18).IsEmpty(), "an open ceiling leaves 18 and later")
	assert.False(t, AtMost(Version15).IsEmpty(), "an open floor leaves 15 and earlier")

	empty := Between(Version18, Version17)
	for _, version := range []Version{Version15, Version16, Version17, Version18} {
		assert.False(t, empty.Contains(version), "%s", version)
	}
}

func TestStatementAnalysisAggregates(t *testing.T) {
	t.Parallel()

	orders := helper.FullRelationName{Schema: "public", Table: "orders"}
	customers := helper.FullRelationName{Schema: "public", Table: "customers"}

	analysis := StatementAnalysis{
		RawSQL:      "ALTER TABLE orders ADD COLUMN c int, ALTER COLUMN d TYPE bigint",
		TxnGroup:    1,
		Command:     "ALTER TABLE",
		Subcommands: []string{"ADD COLUMN", "ALTER COLUMN TYPE"},
		Findings: []Finding{
			{
				Code:     "R-AT-101",
				Severity: SeverityInfo,
				Message:  "adds a column with no default",
				Targets: []Target{
					{Relation: Relation{Name: orders}, Lock: LockAccessExclusive, OpKind: OpKindMetadata},
				},
			},
			{
				Code:     "R-AT-110",
				Severity: SeverityWarn,
				Message:  "type change rewrites the table",
				Targets: []Target{
					{Relation: Relation{Name: orders}, Lock: LockAccessExclusive, OpKind: OpKindRewrite},
					{Relation: Relation{Name: customers}, Lock: LockShare, OpKind: OpKindScan, Role: TargetRoleImplicit},
				},
			},
		},
	}

	assert.Equal(t, LockAccessExclusive, analysis.MaxLock())
	assert.Equal(t, OpKindRewrite, analysis.MaxOpKind())
	assert.Equal(t, LockAccessExclusive, analysis.LockOn(orders))
	assert.Equal(t, LockShare, analysis.LockOn(customers))
	assert.Equal(t, LockNone, analysis.LockOn(helper.FullRelationName{Schema: "public", Table: "absent"}))
	assert.False(t, analysis.HasErrors())

	// One entry per relation at the strongest lock, in name order, whichever finding reported it.
	assert.Equal(t, []RelationLock{
		{Relation: Relation{Name: customers}, Lock: LockShare},
		{Relation: Relation{Name: orders}, Lock: LockAccessExclusive},
	}, analysis.LockedRelations())

	// A rule that names a relation without locking it is reporting, not queueing.
	unlocked := StatementAnalysis{Findings: []Finding{{
		Code:    "R-OB-GRANT",
		Targets: []Target{{Relation: Relation{Name: orders}, OpKind: OpKindMetadata}},
	}}}
	assert.Empty(t, unlocked.LockedRelations())

	empty := StatementAnalysis{}
	assert.Equal(t, LockNone, empty.MaxLock())
	assert.Equal(t, OpKindNone, empty.MaxOpKind())
	assert.Empty(t, empty.LockedRelations())
}

func TestMigrationAnalysis(t *testing.T) {
	t.Parallel()

	orders := helper.FullRelationName{Schema: "public", Table: "orders"}
	users := helper.FullRelationName{Schema: "public", Table: "users"}

	analysis := MigrationAnalysis{
		Statements: []StatementAnalysis{
			{RawSQL: "BEGIN", TxnGroup: 1},
			{RawSQL: "ALTER TABLE orders ADD COLUMN z int", TxnGroup: 1,
				Errors: []Error{{Code: "V-02", Message: "first"}}},
			{RawSQL: "ALTER TABLE users ADD COLUMN z int", TxnGroup: 1},
			{RawSQL: "COMMIT", TxnGroup: 1,
				Errors: []Error{{Code: "V-02", Message: "second"}}},
		},
		Envelopes: []LockEnvelope{
			{Relation: Relation{Name: orders, Kind: RelationKindTable}, Lock: LockAccessExclusive,
				TxnGroup: 1, OpenedBy: 1, StatementsWindow: 3},
			{Relation: Relation{Name: users, Kind: RelationKindTable}, Lock: LockAccessExclusive,
				TxnGroup: 1, OpenedBy: 2, StatementsWindow: 2},
			{Relation: Relation{Name: orders, Kind: RelationKindTable}, Lock: LockRowExclusive,
				TxnGroup: 1, OpenedBy: 3, StatementsWindow: 1, Covered: true},
		},
	}

	errors := analysis.Errors()
	require.Len(t, errors, 2)
	assert.Equal(t, "first", errors[0].Message, "errors come back in statement order")
	assert.Equal(t, "second", errors[1].Message)

	onOrders := analysis.EnvelopesOn(orders)
	require.Len(t, onOrders, 2, "a covered envelope is reported like any other")
	assert.Equal(t, 3, onOrders[0].StatementsWindow)
	assert.Empty(t, analysis.EnvelopesOn(helper.FullRelationName{Schema: "public", Table: "absent"}))

	assert.Equal(t, "public.orders AEL over 3 statement(s)", onOrders[0].String())
	assert.Equal(t, "public.orders RE over 1 statement(s), covered", onOrders[1].String())

	// What a roll-up reports is the locks that raised what the transaction was blocking.
	effective := EffectiveEnvelopes(analysis.Envelopes)
	require.Len(t, effective, 2)
	assert.Equal(t, orders, effective[0].Relation.Name)
	assert.Equal(t, users, effective[1].Relation.Name)
	assert.Empty(t, EffectiveEnvelopes(nil))
}

func TestMigrationAnalysisSerialization(t *testing.T) {
	t.Parallel()

	analysis := MigrationAnalysis{
		Statements: []StatementAnalysis{{
			RawSQL:   "VACUUM FULL orders",
			TxnGroup: 1,
			Command:  "VACUUM",
			Findings: []Finding{{
				Code: "V-04", Severity: SeverityWarn, Level: LevelHigh,
				Message: "a full rewrite under ACCESS EXCLUSIVE",
			}},
		}},
		Envelopes: []LockEnvelope{{
			Relation: NewRelation("public", "orders", RelationKindTable),
			Lock:     LockAccessExclusive, TxnGroup: 1, OpenedBy: 0, StatementsWindow: 1,
		}},
	}

	asJSON, err := json.Marshal(analysis)
	require.NoError(t, err)

	var fromJSON MigrationAnalysis
	require.NoError(t, json.Unmarshal(asJSON, &fromJSON))
	assert.Equal(t, analysis, fromJSON)

	asYAML, err := yaml.Marshal(analysis)
	require.NoError(t, err)

	var fromYAML MigrationAnalysis
	require.NoError(t, yaml.Unmarshal(asYAML, &fromYAML))
	assert.Equal(t, analysis, fromYAML)

	bare, err := json.Marshal(MigrationAnalysis{Statements: []StatementAnalysis{{RawSQL: "SELECT 1"}}})
	require.NoError(t, err)
	assert.NotContains(t, string(bare), "envelopes")
}

func TestError(t *testing.T) {
	t.Parallel()

	versioned := Error{
		Code:     "G-03",
		Message:  "CHECK ... NOT ENFORCED is not supported",
		Versions: AtLeast(Version18),
	}
	assert.Equal(t, "G-03: CHECK ... NOT ENFORCED is not supported (valid on 18+)", versioned.Error())

	plain := Error{Code: "V-02", Message: "NOT ENFORCED requires PostgreSQL 18, production runs 16"}
	assert.Equal(t, "V-02: NOT ENFORCED requires PostgreSQL 18, production runs 16", plain.Error())

	analysis := StatementAnalysis{Errors: []Error{plain}}
	assert.True(t, analysis.HasErrors())
}

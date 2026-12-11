package pgclassify_test

import (
	"testing"

	"apercu-cli/internal/pgclassify"
	"apercu-cli/internal/pgclassify/classifytest"
	"apercu-cli/internal/pgcontract"
	"apercu-cli/internal/pgparse"

	"github.com/stretchr/testify/assert"
)

func TestEventRows(t *testing.T) {
	t.Parallel()

	failed := func(event pgcontract.QueryEvent) pgcontract.QueryEvent {
		event.Error = "boom"
		return event
	}
	tests := []struct {
		name  string
		event pgcontract.QueryEvent
		rows  []int64
	}{
		{"one statement", classifytest.EventTags("UPDATE t SET a = 1", "UPDATE 3"), []int64{3}},
		{"each statement its own rows",
			classifytest.EventTags("BEGIN; ALTER TABLE t ADD COLUMN b int; UPDATE t SET b = a; INSERT INTO u SELECT * FROM t; DELETE FROM v; COMMIT",
				"BEGIN", "ALTER TABLE", "UPDATE 42", "INSERT 0 7", "DELETE 0", "COMMIT"),
			[]int64{-1, -1, 42, 7, 0, -1}},
		{"select, copy and merge",
			classifytest.EventTags("SELECT * FROM t FOR UPDATE; COPY t FROM STDIN; MERGE INTO t USING u ON t.a = u.a WHEN MATCHED THEN DELETE",
				"SELECT 5", "COPY 9", "MERGE 2"),
			[]int64{5, 9, 2}},
		{"create table as reports a select",
			classifytest.EventTags("CREATE TABLE c AS SELECT * FROM t; CREATE TABLE d AS SELECT * FROM t WITH NO DATA",
				"SELECT 12", "CREATE TABLE AS"),
			[]int64{12, -1}},
		{"execute is not checked", classifytest.EventTags("EXECUTE p; UPDATE t SET a = 1", "UPDATE 8", "UPDATE 3"), []int64{-1, 3}},
		{"stopped by an error", failed(classifytest.EventTags("UPDATE t SET a = 1; ALTER TABLE nope ADD COLUMN a int; DELETE FROM t", "UPDATE 3")),
			[]int64{3, -1, -1}},
		{"error on the only statement", failed(classifytest.Event("UPDATE nope SET a = 1")), []int64{-1}},
		{"no results", classifytest.Event("UPDATE t SET a = 1; DELETE FROM t"), []int64{-1, -1}},
		{"result missing without an error", classifytest.EventTags("UPDATE t SET a = 1; DELETE FROM t", "UPDATE 3"), []int64{-1, -1}},
		{"failing statement has a result", failed(classifytest.EventTags("UPDATE t SET a = 1", "UPDATE 3")), []int64{-1}},
		{"too many results", classifytest.EventTags("UPDATE t SET a = 1", "UPDATE 3", "DELETE 1"), []int64{-1}},
		{"tag of another command", classifytest.EventTags("UPDATE t SET a = 1; DELETE FROM t", "UPDATE 3", "UPDATE 4"), []int64{-1, -1}},
		{"count on a command reporting none", classifytest.EventTags("ALTER TABLE t ADD COLUMN b int; UPDATE t SET b = 1", "UPDATE 3", "UPDATE 4"),
			[]int64{-1, -1}},
		{"results out of line", classifytest.EventTags("ALTER TABLE t ADD COLUMN b int; UPDATE t SET b = 1", "UPDATE 3", "ALTER TABLE"),
			[]int64{-1, -1}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, test.rows, pgclassify.EventRows(pgparse.Parse(test.event.SQL), test.event))
		})
	}
}

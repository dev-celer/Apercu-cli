package rules_test

import (
	"testing"

	"apercu-cli/internal/pgcatalog"
	"apercu-cli/internal/pgclassify/classifytest"
	"apercu-cli/internal/pgcontract"

	"github.com/stretchr/testify/assert"
)

// TestRecommendations checks that only the blocking form of a clause recommends a safer one, and only where
// production would accept it.
func TestRecommendations(t *testing.T) {
	t.Parallel()

	unknown := classifytest.Catalog(t)
	on17 := classifytest.CatalogOn(t, pgcontract.Version17)
	on18 := classifytest.CatalogOn(t, pgcontract.Version18)
	// Holds readings, a partitioned table with no default partition.
	readings := classifytest.NullableKeyCatalog(t)

	cases := []struct {
		name    string
		catalog *pgcatalog.Catalog
		sql     string
		code    pgcontract.Code
		// recommends is a part of the expected recommendation, empty when there must be none.
		recommends string
	}{
		{"a plain index build", unknown, "CREATE INDEX i ON orders (status)", "R-IX-CREATE", "CREATE INDEX CONCURRENTLY"},
		{"a build on a partitioned table goes partition by partition", unknown, "CREATE INDEX i ON events (at)", "R-IX-CREATE", "on each partition"},
		{"ON ONLY builds nothing", unknown, "CREATE INDEX i ON ONLY events (at)", "R-IX-CREATE", ""},
		{"a concurrent build", unknown, "CREATE INDEX CONCURRENTLY i ON orders (status)", "R-IX-CREATE-CONC", ""},

		{"a plain index drop", unknown, "DROP INDEX orders_open_idx", "R-IX-DROP", "DROP INDEX CONCURRENTLY"},
		{"a partitioned index cannot be dropped concurrently", unknown, "DROP INDEX events_at_idx", "R-IX-DROP", ""},
		{"a concurrent drop", unknown, "DROP INDEX CONCURRENTLY orders_open_idx", "R-IX-DROP-CONC", ""},

		{"a table reindex", unknown, "REINDEX TABLE orders", "R-IX-REINDEX", "REINDEX … CONCURRENTLY"},
		{"an index reindex", unknown, "REINDEX INDEX orders_pkey", "R-IX-REINDEX", "REINDEX … CONCURRENTLY"},
		{"a concurrent reindex", unknown, "REINDEX TABLE CONCURRENTLY orders", "R-IX-REINDEX-CONC", ""},
		{"a schema reindex is not in the list", unknown, "REINDEX SCHEMA apercu_snapshot_test", "R-IX-REINDEX-WIDE", ""},

		{"a plain refresh", unknown, "REFRESH MATERIALIZED VIEW order_totals", "R-OB-REFRESHMV", "REFRESH MATERIALIZED VIEW CONCURRENTLY"},
		{"a concurrent refresh", unknown, "REFRESH MATERIALIZED VIEW CONCURRENTLY order_totals", "R-OB-REFRESHMV-CONC", ""},

		{"a detach without a default partition", readings, "ALTER TABLE readings DETACH PARTITION rd_plain", "R-AT-DETACH", "DETACH PARTITION … CONCURRENTLY"},
		{"a default partition forbids a concurrent detach", unknown, "ALTER TABLE events DETACH PARTITION events_2025", "R-AT-DETACH", ""},
		{"a concurrent detach", readings, "ALTER TABLE readings DETACH PARTITION rd_plain CONCURRENTLY", "R-AT-DETACH-CONC", ""},

		{"a CHECK proved against every row", unknown, "ALTER TABLE orders ADD CONSTRAINT c CHECK (total >= 0)", "R-AT-ADDCHECK", "NOT VALID"},
		{"a NOT VALID CHECK", unknown, "ALTER TABLE orders ADD CONSTRAINT c CHECK (total >= 0) NOT VALID", "R-AT-ADDCHECK-NV", ""},

		{"a foreign key proved against every row", unknown, "ALTER TABLE orders ADD CONSTRAINT fk FOREIGN KEY (user_id) REFERENCES users (id)", "R-AT-ADDFK", "NOT VALID"},
		{"a NOT VALID foreign key", unknown, "ALTER TABLE orders ADD CONSTRAINT fk FOREIGN KEY (user_id) REFERENCES users (id) NOT VALID", "R-AT-ADDFK-NV", ""},
		{"a partitioned table takes a NOT VALID key on 18", on18, "ALTER TABLE metrics ADD CONSTRAINT fk FOREIGN KEY (user_id) REFERENCES users (id)", "R-AT-ADDFK", "NOT VALID"},
		{"but not on 17", on17, "ALTER TABLE metrics ADD CONSTRAINT fk FOREIGN KEY (user_id) REFERENCES users (id)", "R-AT-ADDFK", ""},
		{"nor on an unknown version", unknown, "ALTER TABLE metrics ADD CONSTRAINT fk FOREIGN KEY (user_id) REFERENCES users (id)", "R-AT-ADDFK", ""},

		{"a SET NOT NULL that scans", unknown, "ALTER TABLE orders ALTER COLUMN code SET NOT NULL", "R-AT-SETNOTNULL", "CHECK (code IS NOT NULL) NOT VALID"},
		{"a SET NOT NULL a CHECK already proves", unknown, "ALTER TABLE orders ALTER COLUMN status SET NOT NULL", "R-AT-SETNOTNULL", ""},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			finding := classifytest.FindingOf(t, classifytest.Single(t, testCase.catalog, testCase.sql), testCase.code)
			if testCase.recommends == "" {
				assert.Empty(t, finding.Recommendation)
				return
			}
			assert.Contains(t, finding.Recommendation, testCase.recommends)
		})
	}
}

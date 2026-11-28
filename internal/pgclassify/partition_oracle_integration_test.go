//go:build integration

package pgclassify_test

import (
	"apercu-cli/internal/pgclassify/classifytest"
	"apercu-cli/internal/pgcontract"
)

// oracleTreeDDL is the partition half of the lock oracle's fixture: a two-level tree whose
// DEFAULT is itself partitioned, tables waiting to be attached, keys on partitioned tables,
// foreign keys out of and into a partitioned table, and a classic parent with two children.
// These are the shapes where a lock travels below a relation the statement never names.
const oracleTreeDDL = `
SET search_path TO ` + classifytest.OracleSchema + `;

CREATE TABLE m (id bigint NOT NULL, k int NOT NULL, v text, uid bigint) PARTITION BY RANGE (k);
CREATE TABLE m_1 PARTITION OF m FOR VALUES FROM (0) TO (100) PARTITION BY HASH (id);
CREATE TABLE m_1a PARTITION OF m_1 FOR VALUES WITH (MODULUS 2, REMAINDER 0);
CREATE TABLE m_1b PARTITION OF m_1 FOR VALUES WITH (MODULUS 2, REMAINDER 1);
CREATE TABLE m_2 PARTITION OF m FOR VALUES FROM (100) TO (200);
CREATE TABLE m_def PARTITION OF m DEFAULT PARTITION BY LIST (v);
CREATE TABLE m_def_x PARTITION OF m_def FOR VALUES IN ('x');
CREATE TABLE m_def_d PARTITION OF m_def DEFAULT;
CREATE INDEX m_v_idx ON m (v);
ALTER TABLE m ADD CONSTRAINT m_k_nv CHECK (k >= 0) NOT VALID;
-- m_2 proves uid is never null on its own, which spares it the scan SET NOT NULL does everywhere else.
ALTER TABLE m_2 ADD CONSTRAINT m_2_uid_nn CHECK (uid IS NOT NULL);
CREATE TRIGGER m_row BEFORE UPDATE ON m FOR EACH ROW EXECUTE FUNCTION bump();
CREATE TRIGGER m_stmt AFTER UPDATE ON m FOR EACH STATEMENT EXECUTE FUNCTION bump();

-- Waiting to be attached: a plain table, one whose CHECK already proves its bound, a partitioned one.
CREATE TABLE m_new (id bigint NOT NULL, k int NOT NULL, v text, uid bigint, CONSTRAINT m_k_nv CHECK (k >= 0));
CREATE TABLE m_new2 (id bigint NOT NULL, k int NOT NULL, v text, uid bigint, CONSTRAINT m_k_nv CHECK (k >= 0),
    CONSTRAINT m_new2_bound CHECK (k IS NOT NULL AND k >= 500 AND k < 600));
-- m_new2 already has the index the parent's index tree asks for, so attaching it builds nothing.
CREATE INDEX m_new2_v_idx ON m_new2 (v);
CREATE TABLE m_new_p (id bigint NOT NULL, k int NOT NULL, v text, uid bigint, CONSTRAINT m_k_nv CHECK (k >= 0))
    PARTITION BY LIST (v);
CREATE TABLE m_new_p_a PARTITION OF m_new_p FOR VALUES IN ('a');

-- Keys on a partitioned table: pk_nn's key columns are NOT NULL already, pk_nl's id is not.
CREATE TABLE pk_nn (id bigint NOT NULL, k int NOT NULL) PARTITION BY RANGE (k);
CREATE TABLE pk_nn_1 PARTITION OF pk_nn FOR VALUES FROM (0) TO (100);
CREATE TABLE pk_nn_2 PARTITION OF pk_nn FOR VALUES FROM (100) TO (200) PARTITION BY RANGE (k);
CREATE TABLE pk_nn_2a PARTITION OF pk_nn_2 FOR VALUES FROM (100) TO (150);
CREATE TABLE pk_nl (id bigint, k int NOT NULL) PARTITION BY RANGE (k);
CREATE TABLE pk_nl_1 PARTITION OF pk_nl FOR VALUES FROM (0) TO (100);

-- A partitioned table holding a foreign key, and one a foreign key points into.
CREATE TABLE fkp (id bigint NOT NULL, uid bigint REFERENCES users(id)) PARTITION BY RANGE (id);
CREATE TABLE fkp_1 PARTITION OF fkp FOR VALUES FROM (0) TO (100);
CREATE TABLE fkp_2 PARTITION OF fkp FOR VALUES FROM (100) TO (200);
CREATE TABLE fkp_new (id bigint NOT NULL, uid bigint);
CREATE TABLE refd (id bigint NOT NULL PRIMARY KEY) PARTITION BY RANGE (id);
CREATE TABLE refd_1 PARTITION OF refd FOR VALUES FROM (0) TO (100);
CREATE TABLE refd_2 PARTITION OF refd FOR VALUES FROM (100) TO (200);
CREATE TABLE refing (id bigint PRIMARY KEY, rid bigint REFERENCES refd(id), rid2 bigint);
CREATE TABLE refd_new (id bigint NOT NULL PRIMARY KEY);
ALTER TABLE refing ADD CONSTRAINT refing_nv FOREIGN KEY (rid2) REFERENCES refd(id) NOT VALID;

-- Classic inheritance with two children.
CREATE TABLE inh (id bigint NOT NULL, uid bigint, v text);
CREATE TABLE inh_c1 () INHERITS (inh);
CREATE TABLE inh_c2 () INHERITS (inh);
CREATE TRIGGER inh_row BEFORE UPDATE ON inh FOR EACH ROW EXECUTE FUNCTION bump();
CREATE RULE inh_rule AS ON DELETE TO inh DO ALSO NOTHING;
CREATE PUBLICATION oracle_pub_empty;

-- The scenarios' own tables: each one is changed for good by its setup, so nothing else touches them.
CREATE TABLE sc_t1 (id bigint NOT NULL, k int NOT NULL, uid bigint);
CREATE TABLE sc_p2 (id bigint NOT NULL, k int NOT NULL, uid bigint) PARTITION BY RANGE (k);
CREATE TABLE sc_p2_1 PARTITION OF sc_p2 FOR VALUES FROM (0) TO (100);
CREATE TABLE sc_t2 (id bigint NOT NULL, k int NOT NULL, uid bigint);
CREATE TABLE sc_p3 (id bigint NOT NULL, k int NOT NULL, uid bigint) PARTITION BY RANGE (k);
CREATE TABLE sc_p3_1 PARTITION OF sc_p3 FOR VALUES FROM (0) TO (100);
CREATE TABLE sc_p3_2 PARTITION OF sc_p3 FOR VALUES FROM (100) TO (200);
CREATE TABLE sc_t4 (id bigint NOT NULL, k int NOT NULL, uid bigint);
CREATE TABLE sc_p5 (id bigint, k int NOT NULL) PARTITION BY RANGE (k);
CREATE TABLE sc_p5_1 PARTITION OF sc_p5 FOR VALUES FROM (0) TO (100);
CREATE TABLE sc_c1 (id bigint, code text);
CREATE TABLE sc_c2 (id bigint, code text);
CREATE TABLE sc_c3 (id bigint, code text);
CREATE TABLE sc_c4 (id bigint, code text);
CREATE TABLE sc_c5 (id bigint, code text);
CREATE TABLE sc_c6 (id bigint, code text);
CREATE TABLE sc_i1 (id bigint, code text);
CREATE TABLE sc_i2 (id bigint, code text);
CREATE INDEX sc_i2_code_idx ON sc_i2 (code);
CREATE TABLE sc_ip1 (id bigint, k int NOT NULL) PARTITION BY RANGE (k);
CREATE TABLE sc_ip1_1 PARTITION OF sc_ip1 FOR VALUES FROM (0) TO (100);
CREATE TABLE sc_ip2 (id bigint, k int NOT NULL) PARTITION BY RANGE (k);
CREATE TABLE sc_ip2_1 PARTITION OF sc_ip2 FOR VALUES FROM (0) TO (100);
CREATE INDEX sc_ip2_id_idx ON sc_ip2 (id);
CREATE TABLE sc_it2 (id bigint, k int NOT NULL);
CREATE TABLE sc_ip3 (id bigint, k int NOT NULL) PARTITION BY RANGE (k);
CREATE TABLE sc_ip3_1 PARTITION OF sc_ip3 FOR VALUES FROM (0) TO (100);
CREATE TABLE sc_ip3_2 PARTITION OF sc_ip3 FOR VALUES FROM (100) TO (200);
CREATE INDEX sc_ip3_id_idx ON sc_ip3 (id);
CREATE TABLE sc_k1 (id bigint, code text);
CREATE TABLE sc_k2 (id bigint, code text);
CREATE TABLE sc_k3 (id bigint PRIMARY KEY, code text);
CREATE TABLE sc_k4 (id bigint, code text);
CREATE TABLE sc_k5 (id bigint, code text);
CREATE TABLE sc_k6 (id bigint, code text);
CREATE UNIQUE INDEX sc_k6_code_idx ON sc_k6 (code);
CREATE TABLE sc_k7 (id bigint PRIMARY KEY, code text);
CREATE TABLE sc_k8 (id bigint PRIMARY KEY, code text);
CREATE TABLE sc_k9 (id bigint, code text UNIQUE);
CREATE TABLE sc_kp1 (id bigint NOT NULL, k int NOT NULL) PARTITION BY RANGE (k);
CREATE TABLE sc_kp1_1 PARTITION OF sc_kp1 FOR VALUES FROM (0) TO (100) PARTITION BY RANGE (k);
CREATE TABLE sc_kp1_1a PARTITION OF sc_kp1_1 FOR VALUES FROM (0) TO (50);
CREATE TABLE sc_kp2 (id bigint NOT NULL, k int NOT NULL, PRIMARY KEY (id, k)) PARTITION BY RANGE (k);
CREATE TABLE sc_kp2_1 PARTITION OF sc_kp2 FOR VALUES FROM (0) TO (100);
CREATE TABLE sc_kt2 (id bigint NOT NULL, k int NOT NULL);
CREATE TABLE sc_tg1 (id bigint, k int NOT NULL) PARTITION BY RANGE (k);
CREATE TABLE sc_tg1_1 PARTITION OF sc_tg1 FOR VALUES FROM (0) TO (100);
CREATE TABLE sc_tg2 (id bigint, k int NOT NULL) PARTITION BY RANGE (k);
CREATE TABLE sc_tg2_1 PARTITION OF sc_tg2 FOR VALUES FROM (0) TO (100);
CREATE TABLE sc_tg3 (id bigint, k int NOT NULL) PARTITION BY RANGE (k);
CREATE TABLE sc_tg3_1 PARTITION OF sc_tg3 FOR VALUES FROM (0) TO (100);
CREATE TRIGGER sc_tg3_t AFTER UPDATE ON sc_tg3 FOR EACH STATEMENT EXECUTE FUNCTION bump();
CREATE TABLE sc_s1 (id serial, v text);
CREATE TABLE sc_s2 (id int GENERATED ALWAYS AS IDENTITY, v text);
CREATE TABLE sc_s3 (id serial, v text);
CREATE TABLE sc_s4 (id int, v text);
CREATE SEQUENCE sc_s4_seq;
CREATE TABLE sc_v1 (id int, a int);
CREATE VIEW sc_v1_v AS SELECT id FROM sc_v1;
CREATE MATERIALIZED VIEW sc_v1_m AS SELECT id FROM sc_v1_v;
CREATE TABLE sc_v2 (id int);
CREATE TABLE sc_v2b (id int);
CREATE VIEW sc_v2_v AS SELECT id FROM sc_v2;
CREATE TABLE sc_v3 (id int);
CREATE TABLE sc_v4 (id int);
CREATE VIEW sc_v4_v AS SELECT id FROM sc_v4;
CREATE TABLE sc_v5 (id int, a int, b int);
CREATE VIEW sc_v5_v AS SELECT id, a FROM sc_v5;
CREATE MATERIALIZED VIEW sc_v5_m AS SELECT id FROM sc_v5_v;
CREATE TABLE sc_v6 (id int, a int, b int);
CREATE VIEW sc_v6_v AS SELECT id, a FROM sc_v6;

INSERT INTO m SELECT i, i % 200, CASE WHEN i % 3 = 0 THEN 'x' ELSE 'y' END, (i % 200) + 1 FROM generate_series(1, 400) i;
-- The default partition holds rows outside every bound the scripts attach, so it is never in the way.
INSERT INTO m VALUES (1001, 700, 'x', 1), (1002, 701, 'y', 2);
INSERT INTO m_new VALUES (1, 250, 'zz', 1);
INSERT INTO m_new_p VALUES (1, 350, 'a', 1);
INSERT INTO m_new2 VALUES (1, 550, 'z', 1);
INSERT INTO pk_nn SELECT i, i % 150 FROM generate_series(1, 300) i;
INSERT INTO pk_nl SELECT i, i % 100 FROM generate_series(1, 300) i;
INSERT INTO fkp SELECT i, (i % 200) + 1 FROM generate_series(0, 199) i;
INSERT INTO refd SELECT generate_series(0, 199);
INSERT INTO refing SELECT i, 100 + (i % 100), 100 + (i % 100) FROM generate_series(0, 199) i;
INSERT INTO inh_c1 VALUES (1, 1, 'a');
INSERT INTO inh_c2 VALUES (2, 2, 'b');
INSERT INTO sc_t1 VALUES (1, 10, 1);
INSERT INTO sc_p2 VALUES (1, 10, 1);
INSERT INTO sc_t2 VALUES (1, 150, 1);
INSERT INTO sc_p3 VALUES (1, 10, 1), (2, 150, 2);
INSERT INTO sc_t4 VALUES (1, 10, 1);
INSERT INTO sc_p5 VALUES (1, 10);
INSERT INTO sc_c1 VALUES (1, 'a');
INSERT INTO sc_c2 VALUES (1, 'a');
INSERT INTO sc_c3 VALUES (1, 'a');
INSERT INTO sc_c4 VALUES (1, 'a');
INSERT INTO sc_c5 VALUES (1, 'a');
INSERT INTO sc_c6 VALUES (1, 'a');
INSERT INTO sc_i1 VALUES (1, 'a');
INSERT INTO sc_i2 VALUES (1, 'a');
INSERT INTO sc_ip1 VALUES (1, 10);
INSERT INTO sc_ip2 VALUES (1, 10);
INSERT INTO sc_it2 VALUES (1, 150);
INSERT INTO sc_ip3 VALUES (1, 10), (2, 150);
INSERT INTO sc_k1 VALUES (1, 'a');
INSERT INTO sc_k2 VALUES (1, 'a');
INSERT INTO sc_k3 VALUES (1, 'a');
INSERT INTO sc_k4 VALUES (1, 'a');
INSERT INTO sc_k5 VALUES (1, 'a');
INSERT INTO sc_k6 VALUES (1, 'a');
INSERT INTO sc_k7 VALUES (1, 'a');
INSERT INTO sc_k8 VALUES (1, 'a');
INSERT INTO sc_k9 VALUES (1, 'a');
INSERT INTO sc_kp1 VALUES (1, 10);
INSERT INTO sc_kp2 VALUES (1, 10);
INSERT INTO sc_kt2 VALUES (1, 150);
INSERT INTO sc_tg1 VALUES (1, 10);
INSERT INTO sc_tg2 VALUES (1, 10);
INSERT INTO sc_tg3 VALUES (1, 10);
INSERT INTO sc_s1 (v) VALUES ('a');
INSERT INTO sc_s2 (v) VALUES ('a');
INSERT INTO sc_s3 (v) VALUES ('a');
INSERT INTO sc_s4 VALUES (1, 'a');
INSERT INTO sc_v1 VALUES (1, 1);
INSERT INTO sc_v2 VALUES (1);
INSERT INTO sc_v2b VALUES (1);
INSERT INTO sc_v3 VALUES (1);
INSERT INTO sc_v4 VALUES (1);
INSERT INTO sc_v5 VALUES (1, 1, 1);
INSERT INTO sc_v6 VALUES (1, 1, 1);
ANALYZE;
`

// The gaps a script can still be tagged with. Every other gap the 2026-10-26 audit measured is closed,
// and its script now has to match the server.
const (
	gapInlinedDefault = "a VOLATILE SQL function inlined into a constant default does not rewrite the table"
)

var upTo16 = []pgcontract.Version{15, 16}

// partitionScripts are the 2026-10-26 audit probes, on the oracle's own tree.
var partitionScripts = []lockScript{
	// recursion through a two-level tree.
	{sql: "ALTER TABLE m ADD COLUMN z int"},
	{sql: "ALTER TABLE m ADD COLUMN z text DEFAULT gen_random_uuid()::text"},
	{sql: "ALTER TABLE m ALTER COLUMN uid TYPE int"},
	{sql: "ALTER TABLE m ALTER COLUMN uid SET NOT NULL"},
	{sql: "ALTER TABLE m ADD CONSTRAINT m_ck CHECK (k >= 0)"},
	{sql: "ALTER TABLE m VALIDATE CONSTRAINT m_k_nv"},
	{sql: "ALTER TABLE m ALTER COLUMN uid SET STATISTICS 100"},
	{sql: "ALTER TABLE m ALTER COLUMN uid SET (n_distinct = 5)"},
	{sql: "ALTER TABLE m DROP COLUMN uid"},
	{sql: "ALTER TABLE m RENAME COLUMN uid TO uid2"},
	{sql: "ALTER TABLE m REPLICA IDENTITY FULL"},
	{sql: "ALTER TABLE m OWNER TO apercu_lock_oracle_owner"},
	{sql: "ALTER TABLE m SET ACCESS METHOD heap", refusedOn: upTo16},
	{sql: "ALTER TABLE m ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY"},
	{sql: "ALTER TABLE inh ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY"},
	{sql: "ALTER TABLE m ALTER COLUMN k TYPE bigint", refusedOn: onEveryVersion, leftToServer: true},
	{sql: "ALTER TABLE m_2 ADD COLUMN z int", refusedOn: onEveryVersion, leftToServer: true},
	{sql: "ALTER TABLE m_2 ALTER COLUMN uid SET NOT NULL"},

	// keys on partitioned tables and on a classic parent.
	{sql: "ALTER TABLE pk_nn ADD PRIMARY KEY (id, k)"},
	{sql: "ALTER TABLE pk_nl ADD PRIMARY KEY (id, k)"},
	{sql: "ALTER TABLE pk_nn ADD CONSTRAINT pk_nn_u UNIQUE (id, k)"},
	{sql: "ALTER TABLE pk_nn ADD CONSTRAINT pk_nn_ex EXCLUDE USING btree (id WITH =, k WITH =)", refusedOn: upTo16},
	{sql: "ALTER TABLE inh ADD PRIMARY KEY (id)"},
	{sql: "ALTER TABLE inh ADD PRIMARY KEY (uid)"},
	{sql: "ALTER TABLE inh ADD CONSTRAINT inh_u UNIQUE (id)"},

	// foreign keys out of and into a partitioned table.
	{sql: "ALTER TABLE m ADD CONSTRAINT m_fk FOREIGN KEY (uid) REFERENCES users (id)"},
	{sql: "ALTER TABLE inh ADD CONSTRAINT inh_fk FOREIGN KEY (uid) REFERENCES users (id)"},
	{sql: "ALTER TABLE refing ADD CONSTRAINT refing_fk2 FOREIGN KEY (rid) REFERENCES refd (id)"},
	{sql: "ALTER TABLE refing VALIDATE CONSTRAINT refing_nv"},
	{sql: "ALTER TABLE refing DROP CONSTRAINT refing_rid_fkey"},
	{sql: "ALTER TABLE fkp DROP CONSTRAINT fkp_uid_fkey"},

	// triggers and rules.
	{sql: "ALTER TABLE m DISABLE TRIGGER m_row"},
	{sql: "ALTER TABLE m DISABLE TRIGGER m_stmt"},
	{sql: "ALTER TABLE m DISABLE TRIGGER ALL"},
	{sql: "ALTER TABLE inh DISABLE TRIGGER inh_row"},
	{sql: "ALTER TABLE inh DISABLE RULE inh_rule"},
	{sql: "CREATE TRIGGER m_stmt2 AFTER INSERT ON m FOR EACH STATEMENT EXECUTE FUNCTION bump()"},
	{sql: "CREATE TRIGGER m_row2 BEFORE INSERT ON m FOR EACH ROW EXECUTE FUNCTION bump()"},
	{sql: "DROP TRIGGER m_stmt ON m"},
	{sql: "DROP TRIGGER m_row ON m"},
	{sql: "ALTER TRIGGER m_row ON m RENAME TO m_row_renamed"},
	{sql: "ALTER TRIGGER m_stmt ON m RENAME TO m_stmt_renamed"},
	{sql: "ALTER TRIGGER inh_row ON inh RENAME TO inh_row_renamed"},

	// attach, detach, partition of.
	{sql: "ALTER TABLE m ATTACH PARTITION m_new FOR VALUES FROM (200) TO (300)"},
	{sql: "ALTER TABLE m ATTACH PARTITION m_new_p FOR VALUES FROM (300) TO (400)"},
	{sql: "ALTER TABLE m ATTACH PARTITION m_new2 FOR VALUES FROM (500) TO (600)"},
	{sql: "ALTER TABLE fkp ATTACH PARTITION fkp_new FOR VALUES FROM (200) TO (300)"},
	{sql: "ALTER TABLE refd ATTACH PARTITION refd_new FOR VALUES FROM (200) TO (300)"},
	{sql: "ALTER TABLE m_def ATTACH PARTITION m_new FOR VALUES IN ('zz')"},
	{sql: "ALTER TABLE m DETACH PARTITION m_2"},
	{sql: "ALTER TABLE m DETACH PARTITION m_1"},
	{sql: "ALTER TABLE m DETACH PARTITION m_def"},
	{sql: "ALTER TABLE m_1 DETACH PARTITION m_1a"},
	{sql: "ALTER TABLE refd DETACH PARTITION refd_1"},
	{sql: "ALTER TABLE fkp DETACH PARTITION fkp_1"},
	{sql: "CREATE TABLE m_3 PARTITION OF m FOR VALUES FROM (400) TO (500)"},
	{sql: "CREATE TABLE m_def_y PARTITION OF m_def FOR VALUES IN ('w')"},
	{sql: "CREATE TABLE fkp_3 PARTITION OF fkp FOR VALUES FROM (200) TO (300)"},
	{sql: "CREATE TABLE refd_3 PARTITION OF refd FOR VALUES FROM (200) TO (300)"},

	// drop and truncate.
	{sql: "DROP TABLE m_2"},
	{sql: "DROP TABLE m_1a"},
	{sql: "DROP TABLE m_def_x"},
	{sql: "DROP TABLE refd_1", refusedOn: onEveryVersion, leftToServer: true},
	{sql: "DROP TABLE fkp_1"},
	{sql: "DROP TABLE inh_c1"},
	{sql: "DROP TABLE m"},
	{sql: "DROP TABLE inh CASCADE"},
	{sql: "TRUNCATE m"},
	{sql: "TRUNCATE ONLY m", refusedOn: onEveryVersion, leftToServer: true},
	{sql: "TRUNCATE refd CASCADE"},
	{sql: "TRUNCATE inh"},

	// indexes.
	{sql: "CREATE INDEX oracle_m_uid_idx ON m (uid)"},
	{sql: "CREATE INDEX oracle_users_only_idx ON ONLY users (id)"},
	{sql: "CREATE INDEX oracle_inh_only_idx ON ONLY inh (id)"},
	{sql: "CREATE INDEX oracle_inh_v_idx ON inh (v)"},
	{sql: "ALTER INDEX m_v_idx RENAME TO m_v_idx2"},
	{sql: "DROP INDEX m_v_idx"},
	{sql: "REINDEX INDEX m_v_idx", outsideTransaction: true},

	// everything else that names a partitioned table.
	{sql: "ALTER PUBLICATION oracle_pub_empty ADD TABLE m"},
	{sql: "ALTER PUBLICATION oracle_pub_empty ADD TABLE inh"},
	{sql: "LOCK TABLE m IN SHARE MODE"},
	{sql: "SELECT * FROM m FOR UPDATE"},
	{sql: "UPDATE m SET v = v"},
	{sql: "INSERT INTO m SELECT * FROM m"},
	{sql: "DELETE FROM inh WHERE id = 1"},
	{sql: "COPY m TO PROGRAM 'cat > /dev/null'", refusedOn: onEveryVersion, leftToServer: true},
	{sql: "ANALYZE m"},
	{sql: "COMMENT ON TABLE m IS 'x'"},
	{sql: "GRANT SELECT ON m TO apercu_lock_oracle_owner"},
}

// lockScenario is a migration whose last statement depends on what the earlier ones did to the catalog.
type lockScenario struct {
	// setup runs and commits first, one statement at a time.
	setup []string
	// sql is the statement whose locks are compared.
	sql string
	gap string
}

var lockScenarios = []lockScenario{
	// An index the setup created belongs to its table, and one it dropped is gone: a table left without an index has
	// nothing for REINDEX to read.
	{
		setup: []string{"CREATE INDEX sc_i1_code_idx ON sc_i1 (code)"},
		sql:   "REINDEX INDEX sc_i1_code_idx",
	},
	{
		setup: []string{"DROP INDEX sc_i2_code_idx"},
		sql:   "REINDEX TABLE sc_i2",
	},
	// An index built through a partitioned table, or one a partition joined, is a tree: dropping its root reaches the
	// partitions' indexes and their tables, and no longer a partition the setup detached.
	{
		setup: []string{"CREATE INDEX sc_ip1_id_idx ON sc_ip1 (id)"},
		sql:   "DROP INDEX sc_ip1_id_idx",
	},
	{
		setup: []string{"ALTER TABLE sc_ip2 ATTACH PARTITION sc_it2 FOR VALUES FROM (100) TO (200)"},
		sql:   "DROP INDEX sc_ip2_id_idx",
	},
	{
		setup: []string{"ALTER TABLE sc_ip3 DETACH PARTITION sc_ip3_2"},
		sql:   "DROP INDEX sc_ip3_id_idx",
	},
	// The index behind a constraint the setup added is a relation of its table, under the constraint's name, and goes
	// with the constraint: a table left without one has nothing for REINDEX to read.
	{
		setup: []string{"ALTER TABLE sc_k1 ADD CONSTRAINT sc_k1_code_key UNIQUE (code)"},
		sql:   "REINDEX INDEX sc_k1_code_key",
	},
	{
		setup: []string{
			"ALTER TABLE sc_k2 ADD CONSTRAINT sc_k2_k UNIQUE (code)",
			"ALTER TABLE sc_k2 RENAME CONSTRAINT sc_k2_k TO sc_k2_k2",
		},
		sql: "REINDEX INDEX sc_k2_k2",
	},
	{
		setup: []string{"ALTER TABLE sc_k3 DROP CONSTRAINT sc_k3_pkey"},
		sql:   "REINDEX TABLE sc_k3",
	},
	// The server names the index of a key it generates a name for, for each kind of key.
	{
		setup: []string{"ALTER TABLE sc_k4 ADD PRIMARY KEY (id)"},
		sql:   "REINDEX INDEX sc_k4_pkey",
	},
	{
		setup: []string{"ALTER TABLE sc_k5 ADD EXCLUDE USING btree (code WITH =)"},
		sql:   "REINDEX INDEX sc_k5_code_excl",
	},
	// USING INDEX hands an existing index the constraint's name.
	{
		setup: []string{"ALTER TABLE sc_k6 ADD CONSTRAINT sc_k6_code_key UNIQUE USING INDEX sc_k6_code_idx"},
		sql:   "REINDEX INDEX sc_k6_code_key",
	},
	// Renaming the index renames its constraint, and renaming a snapshot constraint renames its index.
	{
		setup: []string{
			"ALTER INDEX sc_k7_pkey RENAME TO sc_k7_pk",
			"ALTER TABLE sc_k7 DROP CONSTRAINT sc_k7_pk",
		},
		sql: "REINDEX TABLE sc_k7",
	},
	{
		setup: []string{"ALTER TABLE sc_k8 RENAME CONSTRAINT sc_k8_pkey TO sc_k8_pk"},
		sql:   "REINDEX INDEX sc_k8_pk",
	},
	// Dropping a key's column drops the key, with its index.
	{
		setup: []string{"ALTER TABLE sc_k9 DROP COLUMN code"},
		sql:   "REINDEX TABLE sc_k9",
	},
	// A key on a partitioned table builds an index on every partition below it, a partition attached later included.
	{
		setup: []string{"ALTER TABLE sc_kp1 ADD PRIMARY KEY (id, k)"},
		sql:   "REINDEX TABLE sc_kp1_1a",
	},
	{
		setup: []string{"ALTER TABLE sc_kp2 ATTACH PARTITION sc_kt2 FOR VALUES FROM (100) TO (200)"},
		sql:   "REINDEX TABLE sc_kt2",
	},
	// A trigger reaches the partitions when it fires per row, as the setup left it: a statement trigger it created,
	// or created and renamed, has no clone to reach, and one it turned into a row trigger has.
	{
		setup: []string{"CREATE TRIGGER sc_tg1_s AFTER UPDATE ON sc_tg1 FOR EACH STATEMENT EXECUTE FUNCTION bump()"},
		sql:   "DROP TRIGGER sc_tg1_s ON sc_tg1",
	},
	{
		setup: []string{
			"CREATE TRIGGER sc_tg2_s AFTER UPDATE ON sc_tg2 FOR EACH STATEMENT EXECUTE FUNCTION bump()",
			"ALTER TRIGGER sc_tg2_s ON sc_tg2 RENAME TO sc_tg2_s2",
		},
		sql: "ALTER TABLE sc_tg2 DISABLE TRIGGER sc_tg2_s2",
	},
	{
		setup: []string{
			"DROP TRIGGER sc_tg3_t ON sc_tg3",
			"CREATE TRIGGER sc_tg3_t BEFORE UPDATE ON sc_tg3 FOR EACH ROW EXECUTE FUNCTION bump()",
		},
		sql: "ALTER TABLE sc_tg3 DISABLE TRIGGER sc_tg3_t",
	},
	// RESTART IDENTITY resets the sequences the table's columns own as the setup left them: none once OWNED BY NONE,
	// DROP IDENTITY or DROP COLUMN took them away, and one OWNED BY gave it.
	{
		setup: []string{"ALTER SEQUENCE sc_s1_id_seq OWNED BY NONE"},
		sql:   "TRUNCATE sc_s1 RESTART IDENTITY",
	},
	{
		setup: []string{"ALTER TABLE sc_s2 ALTER COLUMN id DROP IDENTITY"},
		sql:   "TRUNCATE sc_s2 RESTART IDENTITY",
	},
	{
		setup: []string{"ALTER TABLE sc_s3 DROP COLUMN id"},
		sql:   "TRUNCATE sc_s3 RESTART IDENTITY",
	},
	{
		setup: []string{"ALTER SEQUENCE sc_s4_seq OWNED BY sc_s4.id"},
		sql:   "TRUNCATE sc_s4 RESTART IDENTITY",
	},
	// A CASCADE takes the views built on what it drops, through other views too, as the setup left them: not one a
	// CREATE OR REPLACE took off the table or one already dropped. REFRESH reads what the setup's matview reads.
	{
		sql: "DROP TABLE sc_v1 CASCADE",
	},
	{
		setup: []string{"CREATE OR REPLACE VIEW sc_v2_v AS SELECT id FROM sc_v2b"},
		sql:   "DROP TABLE sc_v2 CASCADE",
	},
	{
		setup: []string{"CREATE MATERIALIZED VIEW sc_v3_m AS SELECT id FROM sc_v3"},
		sql:   "REFRESH MATERIALIZED VIEW sc_v3_m",
	},
	{
		setup: []string{"DROP VIEW sc_v4_v"},
		sql:   "DROP TABLE sc_v4 CASCADE",
	},
	{
		sql: "ALTER TABLE sc_v5 DROP COLUMN a CASCADE",
	},
	{
		setup: []string{"CREATE OR REPLACE VIEW sc_v6_v AS SELECT id, b AS a FROM sc_v6"},
		sql:   "ALTER TABLE sc_v6 DROP COLUMN a CASCADE",
	},
	// The column rules read the column as the setup left it: a second retype compares with the first's type, an
	// added column has the type and NOT NULL it was added with.
	{
		setup: []string{"ALTER TABLE sc_c1 ALTER COLUMN code TYPE varchar(10)"},
		sql:   "ALTER TABLE sc_c1 ALTER COLUMN code TYPE varchar(20)",
	},
	{
		setup: []string{"ALTER TABLE sc_c2 ADD COLUMN ref varchar(10)"},
		sql:   "ALTER TABLE sc_c2 ALTER COLUMN ref TYPE varchar(20)",
	},
	{
		setup: []string{"ALTER TABLE sc_c3 ADD COLUMN ref int NOT NULL DEFAULT 0"},
		sql:   "ALTER TABLE sc_c3 ALTER COLUMN ref SET NOT NULL",
	},
	// SET NOT NULL skips its scan on a CHECK the setup added or validated, not on one that proves nothing.
	{
		setup: []string{"ALTER TABLE sc_c4 ADD CONSTRAINT sc_c4_nn CHECK (code IS NOT NULL)"},
		sql:   "ALTER TABLE sc_c4 ALTER COLUMN code SET NOT NULL",
	},
	{
		setup: []string{"ALTER TABLE sc_c5 ADD CONSTRAINT sc_c5_nn CHECK (code IS NOT NULL OR id > 0)"},
		sql:   "ALTER TABLE sc_c5 ALTER COLUMN code SET NOT NULL",
	},
	{
		setup: []string{
			"ALTER TABLE sc_c6 ADD CONSTRAINT sc_c6_nn CHECK (code IS NOT NULL) NOT VALID",
			"ALTER TABLE sc_c6 VALIDATE CONSTRAINT sc_c6_nn",
		},
		sql: "ALTER TABLE sc_c6 ALTER COLUMN code SET NOT NULL",
	},
	{
		// A partitioned parent is built around an existing table, then rewritten through the parent.
		setup: []string{
			"CREATE TABLE sc_np1 (id bigint NOT NULL, k int NOT NULL, uid bigint) PARTITION BY RANGE (k)",
			"ALTER TABLE sc_np1 ATTACH PARTITION sc_t1 FOR VALUES FROM (0) TO (1000)",
		},
		sql: "ALTER TABLE sc_np1 ADD COLUMN z text DEFAULT gen_random_uuid()::text",
	},
	{
		// An existing table attached to an existing parent, then rewritten through it.
		setup: []string{"ALTER TABLE sc_p2 ATTACH PARTITION sc_t2 FOR VALUES FROM (100) TO (200)"},
		sql:   "ALTER TABLE sc_p2 ADD COLUMN z text DEFAULT gen_random_uuid()::text",
	},
	{
		// A partition detached, then the parent rewritten: the detached table is no longer reached.
		setup: []string{"ALTER TABLE sc_p3 DETACH PARTITION sc_p3_2"},
		sql:   "ALTER TABLE sc_p3 ADD COLUMN z text DEFAULT gen_random_uuid()::text",
	},
	{
		// A new parent, an attached table, then an index built through the parent.
		setup: []string{
			"CREATE TABLE sc_np4 (id bigint NOT NULL, k int NOT NULL, uid bigint) PARTITION BY RANGE (k)",
			"ALTER TABLE sc_np4 ATTACH PARTITION sc_t4 FOR VALUES FROM (0) TO (1000)",
		},
		sql: "CREATE INDEX sc_np4_uid_idx ON sc_np4 (uid)",
	},
	{
		// G-07: the key column made NOT NULL first, so 15-17 hold the partitions at SHARE for the key, 18 at ACCESS EXCLUSIVE.
		setup: []string{"ALTER TABLE sc_p5 ALTER COLUMN id SET NOT NULL"},
		sql:   "ALTER TABLE sc_p5 ADD PRIMARY KEY (id, k)",
	},
}

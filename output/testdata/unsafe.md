<!-- apercu:report -->
## Aperçu &nbsp;![Not safe to merge](https://img.shields.io/badge/Not_safe_to_merge-cf222e?style=for-the-badge) ![Improvement available](https://img.shields.io/badge/Improvement_available-0969da?style=for-the-badge)

- ⛔ **6 High warnings are open**, 3 of them new in this run
- 🐘 PostgreSQL **16.4** · 2 migrations · 15 statements
- 📦 Database size **+840.0 MiB** on the preview, ≈ **+4.5 GiB** on production
- 📝 WAL generated **1.2 GiB** on the preview, ≈ **6.6 GiB** on production
- 🆕 **9** new &nbsp;·&nbsp; ⏳ **4** still open &nbsp;·&nbsp; ✅ **2** fixed this run &nbsp;·&nbsp; 🙈 **2** ignored

### 🆕 New in this run · 9

<sub>Tick a box to ignore that warning from the next run on, untick it to stop ignoring it.</sub>

- [ ] 🔴 **High** · `V-08.public.orders` · #3 `UPDATE orders SET status = 'paid'`<br>the transaction keeps an ACCESS EXCLUSIVE lock while this statement updates the table<br>💡 *Commit before the long statement, then run it in batches* <!-- apercu:w=V-08.public.orders -->
- [ ] 🔴 **High** · `V-01.public.customers` · #10 `ALTER TABLE invoices ADD CONSTRAINT fk FOREIGN KEY (custome…`<br>no lock_timeout is set, so this statement can wait indefinitely for its locks<br>💡 *Start the migration with `SET lock_timeout`* <!-- apercu:w=V-01.public.customers -->
- [ ] 🔴 **High** · `V-02.public.invoices` · #12 `ALTER TABLE invoices ALTER COLUMN total SET EXPRESSION AS (…`<br>SET EXPRESSION AS requires PostgreSQL 17, production runs 16 <!-- apercu:w=V-02.public.invoices -->
- [ ] 🟠 **Medium** · `R-IX-CREATE.public.orders` · #4 `CREATE INDEX orders_status_idx ON orders (status)`<br>every row is read to build the index, and writes wait for the whole build<br>💡 *Use the `CONCURRENTLY` form, outside a transaction* <!-- apercu:w=R-IX-CREATE.public.orders -->
- [ ] 🟠 **Medium** · `R-AT-ADDFK.public.invoices` · #10 `ALTER TABLE invoices ADD CONSTRAINT fk FOREIGN KEY (custome…`<br>every existing row is read and matched against the referenced table<br>💡 *Add it `NOT VALID`, then `VALIDATE CONSTRAINT` in a later transaction* <!-- apercu:w=R-AT-ADDFK.public.invoices -->
- [ ] 🟠 **Medium** · `EXPL_QUERY_BRICKED.queries_exports.sql.243bb78c` · query plan `SELECT id, legacy_ref FROM invoices WHERE created_at > now(…`<br>Query fails after the migration: column "legacy_ref" does not exist <!-- apercu:w=EXPL_QUERY_BRICKED.queries_exports.sql.243bb78c -->
- [ ] 🟠 **Medium** · `EXPL_QUERY_PLAN_SCAN_REGR.invoices` · query plan `SELECT count(*) FROM invoices WHERE customer_id = $1 AND st…`<br>Plan scan regression on invoices: Index Only Scan -> Seq Scan <!-- apercu:w=EXPL_QUERY_PLAN_SCAN_REGR.invoices -->
- [ ] 🔵 **Low** · `R-IX-DROP.public.invoices` · #11 `DROP INDEX invoices_status_idx`<br>the index and the table behind it are both held at ACCESS EXCLUSIVE<br>💡 *Use the `CONCURRENTLY` form, outside a transaction* <!-- apercu:w=R-IX-DROP.public.invoices -->
- [ ] 🔵 **Low** · `R-IX-DROP.public.invoices_status_idx` · #11 `DROP INDEX invoices_status_idx`<br>the index and the table behind it are both held at ACCESS EXCLUSIVE<br>💡 *Use the `CONCURRENTLY` form, outside a transaction* <!-- apercu:w=R-IX-DROP.public.invoices_status_idx -->

### ⏳ Still open · 4

- [ ] 🔴 **High** · `V-01.public.invoices` · #10–11<br>no lock_timeout is set, so this statement can wait indefinitely for its locks<br>💡 *Start the migration with `SET lock_timeout`* <!-- apercu:w=V-01.public.invoices -->
- [ ] 🔴 **High** · `R-AT-TYPE.public.payments` · carried over · `ALTER TABLE payments ALTER COLUMN amount TYPE numeric(12,2)`<br>integer and numeric(12,2) do not share a representation, so every row is rewritten under ACCESS EXCLUSIVE <!-- apercu:w=R-AT-TYPE.public.payments -->
- [ ] 🔴 **High** · `TABLE_REWRITTEN.public.payments` · carried over<br>Table public.payments was rewritten, in production this table is 6.1 GiB (9.8M rows) <!-- apercu:w=TABLE_REWRITTEN.public.payments -->
- [ ] 🔵 **Low** · `MISSING_ENV_VAR.ANALYTICS_URL` · recurring<br>Missing environment variable used in config (ANALYTICS_URL) <!-- apercu:w=MISSING_ENV_VAR.ANALYTICS_URL -->

### ✅ Fixed · 2

<details>
<summary>2 fixed since the last run</summary>

- [ ] 🟠 **Medium** · `EXPL_QUERY_PLAN_ORDER_REGR.orders.created_at` · fixed · query plan `SELECT * FROM orders ORDER BY created_at DESC LIMIT 20`<br>~~Plan ordering regression: new sort on orders.created_at~~ <!-- apercu:w=EXPL_QUERY_PLAN_ORDER_REGR.orders.created_at -->
- [ ] 🔵 **Low** · `SEED_FILE_NOT_FOUND.seeds_orders.sql` · fixed<br>~~Seed file not found (seeds/orders.sql)~~ <!-- apercu:w=SEED_FILE_NOT_FOUND.seeds_orders.sql -->

</details>

### 🙈 Ignored · 2

<details>
<summary>2 ignored · untick a box, or remove the <code>apercu.yaml</code> entry, to stop ignoring a warning</summary>

- [x] 🔵 **Low** · `R-AT-RENAMECOL.public.users` · #13 `ALTER TABLE users RENAME COLUMN name TO full_name`<br>~~the column is renamed in the catalog~~ <!-- apercu:w=R-AT-RENAMECOL.public.users -->
- 🔵 **Low** · `HIGH_WAL_VOLUME` · ignored in apercu.yaml<br>~~Migration is estimated to generate 6.6 GiB of WAL on production (17% of production database size)~~

</details>

### 🗺️ Impact on database

| Level | Relation | Size | Traffic | Blocked |
|---|---|--:|---|---|
| 🔴 High | `public.customers` | 2.1M rows<br>1.3 GiB | 🌤️ Warm<br>640 scans/s · 12 writes/s | writes in #10 |
| 🔴 High | `public.invoices` | 12.7M rows<br>8.2 GiB | 🔥 Hot<br>310 scans/s · 95 writes/s | reads + writes in #11<br>writes in #10 |
| 🔴 High | `public.orders` | 48.2M rows<br>30.7 GiB | 🔥 Hot<br>1.9K scans/s · 420 writes/s | reads + writes in #2–6<br>writes in #9 |
| 🔴 High | `public.payments` | 9.8M rows<br>6.1 GiB | 🌤️ Warm<br>80 scans/s · 30 writes/s | reads + writes in #14–15 |
| — | `public.users` | unknown | unknown | reads + writes in #13 |

### 🧾 Full analysis

<details>
<summary>11 of 15 statements take or hold a lock that blocks reads or writes, or carry a warning</summary>

| # | Statement | Relation | Lock | Held until | Operation | Warnings |
|--:|---|---|---|---|---|---|
| 2 | `ALTER TABLE orders ADD COLUMN status text` | `public.orders` | ACCESS EXCLUSIVE<br><sub>blocks reads + writes</sub> | #6 `COMMIT` | METADATA |  |
| 3 | `UPDATE orders SET status = 'paid'` | `public.orders` | ROW EXCLUSIVE<br><sub>held: ACCESS EXCLUSIVE from #2</sub> | #6 `COMMIT` | DML | 🔴 V-08 |
| 4 | `CREATE INDEX orders_status_idx ON orders (status)` | `public.orders` | SHARE<br><sub>held: ACCESS EXCLUSIVE from #2</sub> | #6 `COMMIT` | SCAN | 🟠 R-IX-CREATE |
| 5 | `SELECT pg_sleep(1)` | `public.orders` | —<br><sub>held: ACCESS EXCLUSIVE from #2</sub> | #6 `COMMIT` | — |  |
| 9 | `CREATE TRIGGER orders_audit AFTER UPDATE ON orders EXECUTE…` | `public.orders` | SHARE ROW EXCLUSIVE<br><sub>blocks writes</sub> |  | METADATA |  |
| 10 | `ALTER TABLE invoices ADD CONSTRAINT fk FOREIGN KEY (custome…` | `public.invoices` | SHARE ROW EXCLUSIVE<br><sub>blocks writes</sub> |  | SCAN | 🔴 V-01<br>🟠 R-AT-ADDFK |
|  |  | `public.customers` | SHARE ROW EXCLUSIVE<br><sub>blocks writes</sub> |  | SCAN | 🔴 V-01 |
| 11 | `DROP INDEX invoices_status_idx` | `public.invoices_status_idx` | ACCESS EXCLUSIVE<br><sub>blocks reads + writes</sub> |  | METADATA | 🔵 R-IX-DROP |
|  |  | `public.invoices` | ACCESS EXCLUSIVE<br><sub>blocks reads + writes</sub> |  | METADATA | 🔴 V-01<br>🔵 R-IX-DROP |
| 12 | `ALTER TABLE invoices ALTER COLUMN total SET EXPRESSION AS (…` | `public.invoices` | —<br><sub>not analysed, fails on production</sub> |  | — | 🔴 V-02 |
| 13 | `ALTER TABLE users RENAME COLUMN name TO full_name` | `public.users` | ACCESS EXCLUSIVE<br><sub>blocks reads + writes</sub> |  | METADATA |  |
| 14 | `ALTER TABLE payments ADD COLUMN x int` | `public.payments` | ACCESS EXCLUSIVE<br><sub>blocks reads + writes</sub> | #15 | METADATA |  |
| 15 | `UPDATE payments SET x = 1` | `public.payments` | ROW EXCLUSIVE<br><sub>held: ACCESS EXCLUSIVE from #14</sub> | #15 | DML |  |

</details>

### 🗄️ Schema diff

<details>
<summary>1 created, 1 updated</summary>

```diff
public:
invoices (
- 	legacy_ref	character varying(64)
+ 	CONSTRAINT fk FOREIGN KEY (customer_id) REFERENCES customers(id)
)

+ order_events (
+ 	id	bigint NOT NULL
+ )
```

</details>

### 🔎 Query plans

| Query | Source | Change |
|---|---|---|
| `SELECT id, legacy_ref FROM invoices WHERE created_at > now(…` | `queries/exports.sql` | 💥 Bricked |
| `SELECT count(*) FROM invoices WHERE customer_id = $1 AND st…` | `queries/reporting.sql` | 🔻 Regression |
| `SELECT id, total FROM orders WHERE customer_id = $1 AND sta…` | pg_stat_statements | 🟢 Improvement |
| `SELECT * FROM customers WHERE id = $1` | pg_stat_statements | ⚪ Same |

#### Details

<details>
<summary>💥 Bricked · <code>queries/exports.sql</code></summary>

```sql
SELECT id, legacy_ref
FROM invoices
WHERE created_at > now() - interval '1 day'
```

**Before**

```
Index Scan using invoices_created_at_idx on invoices  (cost=0.43..1184.20 rows=4 width=8)
  Index Cond: (created_at > (now() - '1 day'::interval))
```

**After**

```
ERROR:  column "legacy_ref" does not exist
```

</details>

<details>
<summary>🔻 Regression · <code>queries/reporting.sql</code></summary>

```sql
SELECT count(*)
FROM invoices
WHERE customer_id = $1 AND status = 'open'
```

**Before**

```
Index Only Scan using invoices_status_idx on invoices  (cost=0.43..8.45 rows=4 width=8)
  Index Cond: ((customer_id = $1) AND (status = 'open'::text))
```

**After**

```
Seq Scan on invoices  (cost=0.43..412871.59 rows=4 width=8)
```

</details>

### 📜 Logs

<details open>
<summary>Seeding log · 1 failed</summary>

```
seeds/orders.sql: ok
seeds/refunds.sql: ERROR: relation "refunds" does not exist
```

</details>

<!-- apercu:report -->
## Aperçu &nbsp;![Review before merge](https://img.shields.io/badge/Review_before_merge-bf8700?style=for-the-badge)

- ⚠️ **Production unreachable**: locks were not graded against its size and traffic, review the full analysis by hand<br>`failed to get prod database stats age: dial tcp 10.0.0.12:5432: connect: connection refused`
- 🐘 PostgreSQL version unknown, statements checked against 15–18 · 1 migration · 4 statements
- 📦 Database size **+3.1 MiB** on the preview, no production estimate
- 📝 WAL generated **9.2 MiB** on the preview, no production estimate
- 🆕 **1** new &nbsp;·&nbsp; ⏳ **0** still open &nbsp;·&nbsp; ✅ **0** fixed this run &nbsp;·&nbsp; 🙈 **0** ignored

### 🆕 New in this run · 1

<sub>Tick a box to ignore that warning from the next run on, untick it to stop ignoring it.</sub>

- [ ] 🔵 **Low** · `MISSING_ENV_VAR.SENTRY_DSN`<br>Missing environment variable used in config (SENTRY_DSN) <!-- apercu:w=MISSING_ENV_VAR.SENTRY_DSN -->

### 🗺️ Impact on database

| Level | Relation | Size | Traffic | Blocked |
|---|---|--:|---|---|
| — | `public.orders` | unknown | unknown | reads + writes in #&#8288;3–4 |

### 🧾 Full analysis

<details>
<summary>1 of 4 statements take or hold a lock that blocks reads or writes, or carry a warning</summary>

| # | Statement | Relation | Lock | Held until | Operation | Warnings |
|--:|---|---|---|---|---|---|
| 3 | `ALTER TABLE orders ADD COLUMN status text NOT NULL DEFAULT…` | `public.orders` | ACCESS EXCLUSIVE<br><sub>blocks reads + writes</sub> | #&#8288;4 `COMMIT` | METADATA |  |

</details>

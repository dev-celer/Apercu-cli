<!-- apercu:report -->
## Aperçu &nbsp;![Safe to merge](https://img.shields.io/badge/Safe_to_merge-1a7f37?style=for-the-badge)

- ✅ **No warning is open**
- 🐘 PostgreSQL **17.2** · 1 migration · 3 statements
- 📦 Database size **+12.0 MiB** on the preview, ≈ **+64.0 MiB** on production
- 📝 WAL generated **18.0 MiB** on the preview, ≈ **95.0 MiB** on production
- 🆕 **0** new &nbsp;·&nbsp; ⏳ **0** still open &nbsp;·&nbsp; ✅ **2** fixed this run &nbsp;·&nbsp; 🙈 **0** ignored

### ✅ Fixed · 2

<details>
<summary>2 fixed since the last run</summary>

- [ ] 🔴 **High** · `V-01.public.orders` · fixed · `CREATE INDEX orders_status_idx ON orders (status)`<br>~~no lock_timeout is set, so this statement can wait indefinitely for its locks~~ <!-- apercu:w=V-01.public.orders -->
- [ ] 🟠 **Medium** · `R-IX-CREATE.public.orders` · fixed · `CREATE INDEX orders_status_idx ON orders (status)`<br>~~every row is read to build the index, and writes wait for the whole build~~ <!-- apercu:w=R-IX-CREATE.public.orders -->

</details>

### 🗄️ Schema diff

<details>
<summary>1 updated</summary>

```diff
public:
orders (
+ 	INDEX orders_status_idx (status)
)
```

</details>

### 🔎 Query plans

<details>
<summary>1 query explained, none regressed</summary>

| Query | Source | Change |
|---|---|---|
| `SELECT * FROM orders WHERE id = $1` | pg_stat_statements | ⚪ Same |

</details>

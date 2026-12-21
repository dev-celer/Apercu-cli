<!-- apercu:report -->
## Aperçu &nbsp;![Not safe to merge](https://img.shields.io/badge/Not_safe_to_merge-cf222e?style=for-the-badge)

- 💥 **The migration failed**, see the log below
- 🐘 PostgreSQL **16.4** · 1 migration
- 🆕 **0** new &nbsp;·&nbsp; ⏳ **0** still open &nbsp;·&nbsp; ✅ **0** fixed this run &nbsp;·&nbsp; 🙈 **0** ignored

### 📜 Logs

<details open>
<summary>Migration log · failed</summary>

```
Migrating schema "public" to version "44 - unique external id"
ERROR: Migration V44__unique_external_id.sql failed
Message    : ERROR: could not create unique index "customers_external_id_key"
  Detail: Key (external_id)=(cus_8F2k) is duplicated.
```

</details>

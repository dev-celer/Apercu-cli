<!-- apercu:report -->
## Aperçu &nbsp;![Failed](https://img.shields.io/badge/Failed-6e7781?style=for-the-badge) ![Improvement available](https://img.shields.io/badge/Improvement_available-0969da?style=for-the-badge)

- 💥 **The preview failed while creating the preview branch**: `failed to create the preview branch: 409 Conflict: branch limit reached`
- 🆕 **0** new &nbsp;·&nbsp; ⏳ **1** still open &nbsp;·&nbsp; ✅ **0** fixed this run &nbsp;·&nbsp; 🙈 **0** ignored

### ⏳ Still open · 1

- [ ] 🔴 **High** · `V-01.public.orders` · carried over · `CREATE INDEX orders_status_idx ON orders (status)`<br>no lock_timeout is set, so this statement can wait indefinitely for its locks<br>💡 *Start the migration with `SET lock_timeout`* <!-- apercu:w=V-01.public.orders -->

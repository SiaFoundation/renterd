# stores/sql

## OVERVIEW
Dual backend persistence layer, SQLite and MySQL, behind `stores.SQLStore`.

## STRUCTURE
```
stores/sql/
├── database.go      # Database, DatabaseTx, ChainUpdateTx, MetricsDatabase and MetricsDatabaseTx interfaces, the contract
├── main.go          # 3k line shared query impls for objects, slabs, contracts, hosts, peers, wallet
├── chain.go         # shared chain update helpers such as UpdateChainIndex and GetContractState
├── metrics.go       # shared metrics helpers such as RecordContractMetric
├── types.go rows.go # Scanner and Valuer types such as UnixTimeMS and DurationMS, row scanning
├── mysql/           # MainDatabase, MetricsDatabase, Open and migrations/{main,metrics}/*.sql
└── sqlite/          # same plus OpenEphemeral, Backup and migrations/{main,metrics}/*.sql
```

## WHERE TO LOOK
| Task | Location |
|------|----------|
| New store method | add to `DatabaseTx` in database.go, shared impl in main.go, backend override only if SQL differs |
| Backend specific SQL | `mysql/main.go` and `sqlite/main.go`, parallel files of about 1.3k lines each |
| Chain update handling | `chain.go` and `{mysql,sqlite}/chain.go`, which mirror each other |
| Migration registry | `internal/sql/migrations.go` with `MainMigrations`, `MetricsMigrations` |
| Store level tests | parent `stores/` with `sql_test.go` and `bench_test.go`, not here |

## ADDING A MIGRATION
1. Pick the next ID `000NN_snake_name`. Main and metrics have separate sequences.
2. Write BOTH `mysql/migrations/<kind>/migration_000NN_name.sql` and `sqlite/migrations/<kind>/migration_000NN_name.sql`.
3. Update both `schema.sql` files so fresh DBs match a migrated DB.
4. Append the entry to `MainMigrations` or `MetricsMigrations` in `internal/sql/migrations.go`, which calls `performMigration(..., "000NN_name", ...)`.
5. Run tests on both backends, see parent COMMANDS and `RENTERD_DB_*`.

## CONVENTIONS
- MySQL and SQLite embed a common internal tx type. Only divergent SQL is duplicated. Keep the two backends in lockstep.
- Migration files are embedded via `//go:embed all:migrations/*`. Never edit an applied migration, add a new one.
- Timestamps are stored as ms via `UnixTimeMS` and `DurationMS`. Use the types in types.go, not raw ints.
- All methods take `context.Context`. Transactions are callback based, `Transaction(ctx, func(tx) error)`.
- SQLite has FKs on, WAL, busy timeout and incremental auto vacuum, and ephemeral is shared cache in memory. MySQL uses utf8mb4, parseTime and multiStatements.

## ANTI PATTERNS
- `MakeDirsForPathDeprecated` exists only for migration `00008_directories`. Do not call it from new code.
- Duplicate migration IDs `00018_*`, `00019_*` and `00020_*` are historical hotfixes. Never reuse or renumber them.
- `panic` in main.go marks invariant violations such as a missing sector or a dir path without trailing `/`. Return errors for anything caller reachable.
- Do not change SQL in one backend only. Mirror the change in the other backend.

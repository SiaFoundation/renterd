# stores

## OVERVIEW
`SQLStore` is the single store implementation the bus depends on. Domain methods sit over `stores/sql`, see stores/sql/AGENTS.md.

## WHERE TO LOOK
| Concern | File |
|---------|------|
| Construction, prune loops, Close | `sql.go` with `Config`, `NewSQLStore` |
| Objects, buckets, slabs, pruning | `metadata.go`, 721 lines |
| Hosts, blocklist, checks | `hostdb.go` |
| Chain subscriber writes | `chain.go` |
| Wallet, settings, metrics, accounts, peers | `wallet.go`, `settings.go`, `metrics.go`, `accounts.go`, `peers.go` |
| Multipart uploads | `multipart.go` |
| Partial slab buffering on disk | `slabbuffer.go` via `Config.PartialSlabDir` |
| DB wrapper with logging and retries | `internal/sql` with `DB`, `Tx`, `NewDB`, `PerformMigrations` |

## CONVENTIONS
- One `SQLStore` receiver with methods grouped by concern per file. SQL itself lives in `stores/sql`, never inline here.
- Every write goes through `s.db.Transaction(ctx, func(tx sql.DatabaseTx) error {...})`. `internal/sql.DB.Transaction` retries only errors like "database is locked".
- `internal/sql.NewDB` rejects zero long query and long transaction thresholds. Pass real values in tests.
- Tests live in `package stores` and reach unexported state.

## TESTS
- `newTestSQLStore(t, cfg)` in `sql_test.go` builds a store. SQLite by default, MySQL when `RENTERD_DB_URI` is set. MySQL uses random DB names and `persistent` is SQLite only.
- Backend divergent assertions use `ExecDBSpecific(sqliteQuery, mysqlQuery)` and `QueryRowDBSpecific(...)`.
- Fixtures are `addTestObject`, `addTestContracts`, `renewTestContract`, `overrideSlabHealth`, `Count(table)` and `Reopen()`.
- `metadata_test.go` at about 4.9k lines is the main regression net for object and slab logic. Extend it rather than add a new file.
- `bench_test.go` holds DB benchmarks.

## ANTI PATTERNS
- Do not bypass `SQLStore` from bus or worker code to hit the DB directly.
- Do not assume SQLite only behavior in tests. CI also runs every test on MySQL 9.

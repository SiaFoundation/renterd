# PROJECT KNOWLEDGE BASE

## OVERVIEW
renterd is the Sia renter node, module `go.sia.tech/renterd/v2` on Go 1.26. Three services talk over HTTP using jape. The bus holds state, chain, wallet and store. The worker does host RHP4 I/O and serves S3. The autopilot runs maintenance. `cmd/renterd/node.go` wires them together. Storage is SQLite by default with MySQL as an option.

## STRUCTURE
```
renterd/
├── api/            # shared JSON wire and domain types, the most imported package
├── object/         # Object, EncryptionKey, slabs and sectors
├── alerts/         # alert manager
├── config/         # config structs, LoadFile with strict YAML and legacy fallback
├── explorer/       # exchange rate explorer client
├── bus/            # bus service plus bus/client
├── worker/         # worker, worker/s3 gateway, worker/client
├── autopilot/      # maintenance loop plus subpackages
├── stores/         # SQLStore, backends under stores/sql/{mysql,sqlite}
├── internal/       # helpers, test harness under internal/test/{mocks,e2e}
├── cmd/renterd/    # main, flags, env, config loading, node wiring
└── openapi.yml     # route documentation, validated in CI
```

## WHERE TO LOOK
| Task | Location | Notes |
|------|----------|-------|
| Add or change a bus endpoint | `bus/AGENTS.md` | route table in `bus/routes.go` |
| Change persistence or add a migration | `stores/sql/AGENTS.md` | both backends, registry in `internal/sql/migrations.go` |
| SQLStore domain methods, test store helpers | `stores/AGENTS.md` | |
| Upload, download, S3 behavior | `worker/AGENTS.md` | |
| Contract formation, migration, host scanning, pruning | `autopilot/AGENTS.md` | |
| Shared helper packages | `internal/AGENTS.md` | |
| Unit fixtures, mocks, e2e TestCluster | `internal/test/AGENTS.md` | |
| Wire types for any route | `api/` | keep `openapi.yml` in sync |
| Flags, env vars, config precedence | `cmd/renterd/config.go` | |
| Service construction and wiring | `cmd/renterd/node.go` | |
| Legacy config keys | `config/compat.go` | |

## CODE MAP
| Symbol | Type | Location | Refs | Role |
|--------|------|----------|------|------|
| api.ContractMetadata | struct | `api/` | 131 | contract wire type |
| object.EncryptionKey | struct | `object/encryptionkey.go` | 80 | object and slab keys |
| api.Host | struct | `api/host.go` | 60 | host record |
| api.ObjectMetadata | struct | `api/` | 38 | object listing entry |
| api.HostInfo | struct | `api/` | 37 | host info |
| object.SlabSlice | struct | `object/slab.go` | 36 | object to slab span |
| stores.NewSQLStore | func | `stores/sql.go` | daemon, e2e | store constructor |
| `bus.New`, `(*Bus).Handler` | func | `bus/bus.go` | daemon, e2e | bus service and routes |
| worker.New, s3.New | func | `worker/` | daemon, e2e | worker and S3 gateway |
| autopilot.New | func | `autopilot/autopilot.go` | daemon, e2e | maintenance loop |
| internal/utils | pkg | `internal/utils/` | 36 files | shared helpers |

Files over 1k lines are `stores/sql/main.go` 3015, `bus/routes.go` 2126, `stores/sql/mysql/main.go` 1317, `stores/sql/sqlite/main.go` 1310 and `internal/test/e2e/cluster.go` 1176. The largest tests are `stores/metadata_test.go` 4941 and `internal/test/e2e/cluster_test.go` 3108.

## CONVENTIONS
- Constructor injection with narrow interfaces declared in the consuming package. A `*zap.Logger` is passed in.
- JSON and YAML tags are goCamel, enforced by golangci tagliatelle. Deliberate exceptions are the config key `slabBufferCompleionThreshold` with its typo kept, and `enableANSI` under nolint.
- Config precedence is CLI flag, then `RENTERD_*` env, then YAML file. Flags are dotted camelCase such as `autopilot.scannerBatchSize`.
- Every migration ships SQL for both backends, updates each `schema.sql`, and registers in `internal/sql/migrations.go`.
- Tests run against SQLite and MySQL. `RENTERD_DB_URI` selects MySQL.
- Linters in `.golangci.yml` are gocritic, govet, misspell, revive, tagliatelle, unparam, unused and whitespace, plus gofmt.

## ANTI PATTERNS
- Editing an applied migration or reusing a migration ID. The duplicate IDs 00018 to 00020 are historical.
- SQL changes for one backend only, or tests that assume SQLite.
- Calling rhp/v4 `Client.VerifySector`, which panics.
- Using `MakeDirsForPathDeprecated` in new code.
- Lowering `migratorBatchSize`. The MaxInt value works around an infinite loop.
- Renaming a legacy config key without a compat entry in `config/compat.go`.

## UNIQUE STYLES
- `bus/client` and `worker/client` are the HTTP clients other services and the e2e cluster use. Non test code in worker and autopilot never imports the bus package directly.
- Routes are documented in `openapi.yml` at the root rather than generated from code.
- `CHANGELOG.md` is built by knope. The `document-change` workflow in `knope.toml` creates change files and `prepare-release` cuts the release.

## COMMANDS
```bash
go test ./...                                   # SQLite
RENTERD_DB_URI=127.0.0.1:3306 RENTERD_DB_USER=root RENTERD_DB_PASSWORD=test \
  go test -race -timeout=20m -tags=netgo ./...  # MySQL, as CI runs it
golangci-lint run --timeout=30m
go build -tags='netgo timetzdata' ./cmd/renterd # release adds -trimpath -ldflags '-s -w', CGO_ENABLED=1
```

## NOTES
- There is no Makefile. CI lives in `.github/workflows/test.yml` and runs lint, SQLite tests, and MySQL 9 on Go 1.26 and 1.27.
- `cmd/renterd/config.go` has an open TODO because `RENTERD_S3_HOST_BUCKET_BASES` is not handled correctly.

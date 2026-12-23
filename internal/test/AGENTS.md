# internal/test

## OVERVIEW
Test support. Shared fixtures, retry helpers, mocks and the full stack e2e cluster harness of about 8.4k lines. Imported by 23 test files.

## STRUCTURE
```
internal/test/
├── tt.go config.go host.go   # TT wrapper, Retry, default settings fixtures, RandomHostKey, NewHost and NewHosts
├── mocks/                    # in memory fakes for bus, contract/host/object stores, contract locker and S3
└── e2e/                      # TestCluster and integration suites, cluster_test.go is 3.1k lines
```

## WHERE TO LOOK
| Need | Use |
|------|-----|
| Assertions that work for T and B | `test.NewTT(t)` -> `tt.OK(err)`, `tt.OKAll`, `tt.Retry` |
| Default settings | `test.AutopilotConfig`, `GougingSettings`, `RedundancySettings`, `UploadSettings`, `PricePinSettings` |
| Unit test bus and store fakes | `mocks/`, used by worker, upload/download and contractor tests |
| Real bus, worker, autopilot and hosts | `e2e.newTestCluster(t, testClusterOptions{...})` |
| Cluster helpers | `AddHosts(n)`, `AddHostsBlocking(n)`, `MineBlocks`, `MineToRenewWindow`, `WaitForContracts`, `WaitForAccounts`, `Reboot`, `Shutdown*` |
| Cluster config | `testBusCfg`, `testWorkerCfg`, `testApCfg`, `testDBCfg`, `testNetwork` in cluster.go |
| S3 client in tests | `e2e/s3client.go` |

## CONVENTIONS
- e2e picks the DB from env. MySQL when `RENTERD_DB_URI` plus `_USER` and `_PASSWORD` is set, else SQLite.
- Wait on state with `Wait*` helpers or `tt.Retry`. e2e chains are mined explicitly, there is no background block production.
- Add new e2e coverage to the matching domain file such as `uploads_test.go`, `contracts_test.go` or `s3_test.go`. Only cluster wide flows go in cluster_test.go.
- Extend `mocks` when a new interface method breaks compilation. Keep fakes behavior faithful.

## ANTI PATTERNS
- No `time.Sleep` to wait for cluster state. Mine blocks or retry on the condition.
- Do not import `internal/test/e2e` from non test code. It constructs the whole node.
- Unit behavior does not belong in e2e. It is slow, with a CI timeout of 20m under `-race`.

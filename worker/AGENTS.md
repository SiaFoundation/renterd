# worker

## OVERVIEW
Worker service. Talks to hosts over RHP4 for uploads, downloads, sector ops and account funding, and hosts the S3 gateway. Stateless, persists everything through the bus.

## WHERE TO LOOK
| Task | Location |
|------|----------|
| Worker API and orchestration | `worker.go`, 991 lines |
| HTTP routes | `serve.go` |
| Upload entry glue | `upload.go` -> `internal/upload` |
| Download | `internal/download` manager and `internal/download/downloader` per host |
| Upload | `internal/upload` manager with `Parameters` and `With...` options, plus `internal/upload/uploader` |
| Usable host cache | `internal/worker` with `WorkerCache` |
| Contract locking | `contract_lock.go`, bus side locker in `internal/bus` |
| S3 gateway | `s3/` with `s3.New` returning `http.Handler`, `backend.go` and SigV4 auth |
| HTTP client | `worker/client`, embedded by `worker.Client` |

## CONVENTIONS
- `New(cfg, masterKey [32]byte, bus Bus, logger)` takes the bus as an interface. Tests substitute `internal/test/mocks`.
- Upload and download split. The manager orchestrates concurrency, host selection and memory via `internal/memory`. The per host uploader or downloader does the RHP work.
- Upload params use functional options `Option func(*Parameters)`. Add a `With...` func, do not widen `NewManager`.
- `autopilot/migrator` reuses `internal/upload` and `internal/download`. Changes there affect migrations too.
- S3 adapts bus and worker interfaces. It never touches the store directly.

## TESTS
- `worker_test.go` builds a worker over mocks with `newTestWorker`. `upload_test.go` at 724 lines is the upload regression suite.
- Full stack behavior, with real hosts and contracts, belongs in `internal/test/e2e`, not here.

## ANTI PATTERNS
- Do not cache bus state in the worker beyond the `internal/worker` cache. The bus is the source of truth.
- Known S3 gaps are TODOs in `s3/`, namely root dir checks, non atomic checks and end relative ranges. Keep behavior consistent with them when touching nearby code.

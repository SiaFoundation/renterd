# bus

## OVERVIEW
Bus service. Owns chain, wallet, syncer, store, settings, accounts and contracts. Every other component talks to it over HTTP.

## WHERE TO LOOK
| Task | Location |
|------|----------|
| Route table | `bus.go` `(*Bus).Handler`, one `jape.Mux` map of `"METHOD /path": b.handler` |
| Handler bodies | `routes.go`, the 2,126 line route file |
| Dependency interfaces such as Store, ChainManager, Wallet and Syncer | top of `bus.go` |
| Host scanning and pruning endpoints | `scanning.go`, `pruning.go` |
| Persisted settings and defaults | `settings.go`, missing settings fall back to `api` defaults |
| Internal helpers such as contract locker, pin manager, chain subscriber, sectors cache and contract signer | `internal/bus` |
| HTTP client | `bus/client`, one file per endpoint domain |

## ADDING AN ENDPOINT
1. Request and response types in `api/`. JSON tags are goCamel, enforced by tagliatelle.
2. Route entry in the `Handler()` map, handler in `routes.go` taking `jape.Context`.
3. Client method in the matching `bus/client/<domain>.go`.
4. Document the route in root `openapi.yml`. CI validates it.
5. If the store needs it, extend the `Store` interface in bus.go and `stores.SQLStore`.

## CONVENTIONS
- `New` takes injected interfaces, config and `*zap.Logger`. Keep new deps behind narrow interfaces defined in bus.go.
- `bus.Client` embeds `bus/client.Client`. Consumers such as worker, autopilot, cmd and e2e use it, never raw HTTP.
- Option funcs on client calls instead of growing positional params. Examples are `WithAutopilotEnabled`, `WithContractsConfig`, `WithHostsConfig` and the wallet send and redistribute options.
- Handlers decode via `jc.Decode` or `jc.DecodeForm` and report with `jc.Check`. Return `api` errors so clients can match them.

## ANTI PATTERNS
- Do not register routes outside the `Handler()` map. It is the single route table.
- A jape request decoding workaround lives in routes.go, marked TODO. Keep it until jape is fixed.
- Contract batch deletion and UPnP are known TODOs, not missing features to reimplement ad hoc.

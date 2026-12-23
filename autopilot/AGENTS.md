# autopilot

## OVERVIEW
Maintenance loop over the bus and worker. Forms and renews contracts, scans hosts, migrates unhealthy slabs, prunes contracts and maintains the wallet.

## STRUCTURE
```
autopilot/
├── autopilot.go        # New, Run loop, Trigger, state and evaluate handlers
├── client.go           # NewClient with State, Trigger, EvaluateConfig
├── contractor/         # contract maintenance, host scoring and filtering, churn, evaluate, largest at 1k lines in contractor.go
├── migrator/           # slab migration and account funding via internal/upload and internal/download
├── scanner/            # host scanning batches
├── pruner/             # contract pruning
└── walletmaintainer/   # wallet redistribution
```

## WHERE TO LOOK
| Task | Location |
|------|----------|
| Loop order and gating | `autopilot.go` `Run` -> `blockUntilEnabled` / `blockUntilOnline` / `blockUntilSynced` -> `performMaintenance` |
| Host usability and score | `contractor/hostfilter.go`, `contractor/hostscore.go` |
| Config evaluation endpoint | `contractor/evaluate.go`, `EvaluateConfig` |
| Per concern alerts | `alerts.go` in each subpackage |
| Wiring | `cmd/renterd/node.go` calling `autopilot.New(ctx, cancel, bus, c, m, p, s, w, heartbeat, l)` |

## CONVENTIONS
- Each subpackage owns one concern and exposes `Status` and `Shutdown`. `Autopilot` only coordinates through interfaces declared in autopilot.go.
- Subpackages are imported only by autopilot itself and the cmd wiring. Keep them that way.
- Config is `api.AutopilotConfig` stored on the bus. CLI flags use dotted camelCase such as `autopilot.scannerBatchSize`.
- Unit tests stub the bus with local fakes. Loop and integration behavior is tested in `internal/test/e2e/autopilot_test.go`.

## ANTI PATTERNS
- `migratorBatchSize = math.MaxInt` is a workaround for an unfixed infinite loop. Do not lower it without fixing the loop.
- Do not add persistent state here. Persist through the bus.
- `hostfilter.go` has a TODO to switch to `TotalCollateral` after allow height. Not yet safe.

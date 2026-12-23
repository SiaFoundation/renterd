# internal

## OVERVIEW
Flat helper packages organized by capability, shared by bus, worker, autopilot and stores. Cross cutting changes start here. `internal/test` has its own file.

## WHERE TO LOOK
| Package | Role | Main consumers |
|---------|------|----------------|
| `utils` | version cmp, formatting, HTTP helpers, IP/net validation, chain sync, error sets | 36 importing files, widest blast radius |
| `rhp`, `rhp/v4` | fallback dialer and RHP4 client wrapping coreutils, transport pooling, settings validity | bus, worker, autopilot, hosts |
| `bus` imported as `ibus` | ContractLocker, PinManager, ChainSubscriber, sectors cache, contract signer, wallet metrics | bus |
| `sql` imported as `isql` | `DB` and `Tx` wrappers, logged rows, migration registry | stores |
| `accounts` | ephemeral account manager, refill lifecycle, 652 lines | worker, migrator, hosts |
| `hosts`, `host` | host manager and narrow Host/Uploader/Downloader interfaces | worker, upload, download |
| `upload`, `download` | transfer managers, see worker/AGENTS.md | worker, autopilot/migrator |
| `gouging`, `prices` | gouging checker and price table cache | bus, worker, contractor, hosts |
| `memory` | upload and download memory manager | worker, upload, download |
| `contracts` | V2 broadcast element types, spending recorder | bus, stores, worker |
| `locking` | contract lock used by uploader | upload |
| `prometheus` | `Encoder`/`Marshaller`, `Slice`, Prometheus format API responses | api, alerts, bus |

## CONVENTIONS
- Interface, unexported impl and `NewX` constructor, with compile time `var _ I = (*impl)(nil)` assertions in impl files.
- Reuse `api` and `core` types instead of redeclaring them.
- Common aliases are `rhp4`, `ibus` and `isql`. Grep import paths, not names, before changing an internal API.

## ANTI PATTERNS
- `rhp/v4` `Client.VerifySector` panics "not implemented". Never call it.
- `contractlocker.go` TODO says low priority migrations can starve maintenance. Do not rely on fairness.
- `utils/errors.go` lowercases host errors for siad compatibility. Keep it until the TODO is resolved.
- Do not add a new top level helper package when an existing one owns the capability.

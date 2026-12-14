# goblin roadmap

**What this is:** a lightweight, agent-first tool that finds timing bugs in application stacks with seeded faults, invariant checks and shrinking. Design: [`docs/DESIGN.md`](docs/DESIGN.md).

**Definition of v0.1 (finished):** M1–M7 + M10. Someone can install goblin, point it at `examples/buggy-shop`, and have Claude find and minimize the oversell bug through MCP.

---

## Current status

- **v0.1 MVP built (2026-12-13).** Postgres-aware proxy with statement steering (`defer_writes`, `random`, `pct`, `auto`), seeded faults (latency, reset, lost commit ack), HTTP/exec workloads, SQL and response invariants, multi-seed runs, replay with reproduction rates, shrinking, `goblin up` daemon, `doctor`, `init`, MCP server, `examples/buggy-shop`.
- **Measured:** buggy-shop oversell found in 65/100 seeds with `auto` vs 19/100 without steering; the fixed endpoint passes 100/100; an 8-buyer faulted failure shrinks to 2 buyers in 53 runs. On a real Python/Postgres app, a double-submit race was found 30/30 with `defer_writes` vs ~1 in 4 unsteered.
- **Next:** try it on more real stacks; container faults (M9); HTTP-aware faults for third-party mocks; Elle-style history checks; publish to crates.io.

---

## Milestones

Each milestone ends with a checkpoint: a demo or test that must pass before moving on. Estimates assume evenings and weekends.

Status as of v0.1: M1–M8 done (M8 as statement-level steering plus the lost-commit fault), M10 mostly done (no crates.io release or demo GIF yet), M9 not started, M11 (PCT) shipped early because it turned out to be the core of the tool.

| # | Milestone | Rust you'll learn | Distributed-systems idea | Checkpoint | Est. |
|---|---|---|---|---|---|
| **M0** | Setup + warm-up | cargo, modules, `Result`/`?`, async basics | Why timing bugs exist (FoundationDB talk) | `cargo run` prints hello; mini-redis tutorial done | 3–5 days |
| **M1** | Pass-through TCP proxy | `TcpListener`, `tokio::spawn`, `copy_bidirectional`, `clap` | Proxies as an interception point | `psql` and a real app work normally with Postgres traffic through goblin | 1 wk |
| **M2** | Seeded faults | Traits, enums with data, `match`, your own read/write loop, `rand_chacha` | Latency, stalls, resets; seeded fault plans | Same seed → same fault decisions in the log, across runs | 1 wk |
| **M3** | Workload runner + history | `reqwest`, `JoinSet`, channels, `serde` | Concurrency windows, client-observed history | `goblin run buy_race.toml --seed 42` fires the race and writes JSONL history | 1 wk |
| **M4** | Invariants + report | `tokio-postgres`, `anyhow`/`thiserror`, templating | State invariants, "ambiguous success" | **First real demo:** finds the oversell in `examples/buggy-shop`, and finds or rules out one race in a real app stack | 1 wk |
| **M5** | Multi-seed + replay | Plan serialization, ownership of plans | Reproducibility as a measured rate | `--runs 50` stops at first failure; `replay --times 10` reports N/10 | 1 wk |
| **M6** | Shrinking | Algorithm design, `proptest` for the shrinker itself | Delta debugging, shrinking under flakiness | A 10-buyer failure shrinks to 2 buyers + 1 fault | 2 wk |
| **M7** | MCP server | JSON-RPC over stdio, `serde_json::Value` | Agent-shaped interfaces | Claude runs → shrinks → explains a failure end to end | 1 wk |
| **M8** | Postgres-aware faults | `bytes`, protocol parsing, state machines | Commit ambiguity, wire protocols | Delay/fail exactly around `COMMIT`; "ambiguous success" check | 2 wk |
| **M9** | Container faults | `bollard` (Docker API) | Crash-stop vs pause, stranded workflows | Kill a worker mid-task; "every order reaches a terminal state" invariant | 1–2 wk |
| **M10** | Public v0.1 | Release engineering, docs | — | README demo GIF, `buggy-shop` example, crates.io release | 1 wk |
| M11+ | Interleaving steering (PCT) | — | Probabilistic concurrency testing | Finds races that random jitter misses, measurably | stretch |

M4 is the first "this was worth it" moment. M7 is when it becomes a real tool. M10 is when it's open source.

---

## Decisions log

Record settled decisions with a date and a one-line reason.

| Date | Decision | Why |
|---|---|---|
| 2026-12-11 | Name: goblin (binary). Crate name TBD since `goblin` is taken on crates.io | Fun, memorable |
| 2026-12-11 | No full determinism; seed controls workload + fault schedules only | Hermit shows full determinism is a multi-year effort; lightweight is the goal |
| 2026-12-11 | Use serde/tokio/reqwest freely ("boring tech inside") | Novelty belongs in scheduling, checking, shrinking, not plumbing |
| 2026-12-11 | Single crate until a module earns a split | Avoid premature workspace structure |
| 2026-12-11 | App-specific scenarios stay out of the repo | Keep the tool generic |
| 2026-12-13 | Steering statement order is the core feature, not a stretch goal | Proxy faults alone only widen race windows; holding and ordering statements forces the interleaving |
| 2026-12-13 | Published crate `goblin-chaos`, binary `goblin` | `goblin` is taken on crates.io |
| 2026-12-13 | License MIT OR Apache-2.0 | Rust norm |
| 2026-12-13 | Scenario format is pure TOML plus `exec` steps/hooks as the escape hatch | Agent-writable; shell covers the odd setup |
| 2026-12-13 | Default strategy `auto` (half `defer_writes`, quarter `random`, quarter `pct`) | Measured on buggy-shop: defer_writes 60/60, random 22/60, pct 9/60 |
| 2026-12-13 | `goblin up` daemon; other commands forward to it when the ports are taken | The app must stay connected to the proxy between runs |
| 2026-12-13 | Single crate kept | No module has earned a split yet |

### Open

- How much of Elle's anomaly model to adopt, and can reads/writes be inferred from Postgres traffic (M8)?

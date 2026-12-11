# goblin roadmap

**What this is:** a lightweight, agent-first tool that finds timing bugs in application stacks with seeded faults, invariant checks and shrinking. Design: [`docs/DESIGN.md`](docs/DESIGN.md).

**Definition of v0.1 (finished):** M1–M7 + M10. Someone can install goblin, point it at `examples/buggy-shop`, and have Claude find and minimize the oversell bug through MCP.

---

## Current status

- **Current milestone:** M0, setup and Rust warm-up
- **Done:** project planned, repo created (2026-12-11)
- **Next:** M1, pass-through TCP proxy

---

## Milestones

Each milestone ends with a checkpoint: a demo or test that must pass before moving on. Estimates assume evenings and weekends.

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

### Open

- Published crate name (`goblin-chaos`? `goblin-cli`?)
- License: MIT OR Apache-2.0 (Rust norm) vs AGPL
- Scenario format: pure TOML, or TOML plus a scripting escape hatch?
- How much of Elle's anomaly model to adopt, and can reads/writes be inferred from Postgres traffic (M8)?

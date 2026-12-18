# goblin roadmap

**What this is:** a lightweight, agent-first tool that finds timing bugs in application stacks with seeded faults, invariant checks and shrinking. Design: [`docs/DESIGN.md`](docs/DESIGN.md).

**Definition of v0.1 (finished):** M1–M7 + M10. Someone can install goblin, point it at `examples/buggy-shop`, and have Claude find and minimize the oversell bug through MCP.

---

## Current status

- **v0.1 MVP built (2026-12-13).** Postgres-aware proxy with statement steering (`defer_writes`, `random`, `auto`), seeded faults (latency, reset, lost commit ack), HTTP/exec workloads, SQL and response invariants, multi-seed runs, replay with reproduction rates, shrinking, `goblin up` daemon, `doctor`, `init`, MCP server, `examples/buggy-shop`.
- **Review pass (2026-12-14).** One SQL classifier for the whole tool (whole statements, every statement of a batch); Flush-terminated steps serialized; one process owns the proxies and serves the others (progress, cancellation, project check); PCT removed; `{{uuid}}`/`{{token}}` fresh on replay; real TCP resets; lost acks for autocommit writes.
- **HTTP proxy (2026-12-18).** `kind = "http"` with per-route faults (`error`, `timeout`, `delay`, `drop_response`, `duplicate`). buggy-shop's `checkout_retry` (provider reply lost or late, shop retries without an idempotency key) fails 21/30; the idempotent version passes 30/30.
- **Measured (seeds 1000–1099):** buggy-shop oversell found 100/100 with `defer_writes`, 80/100 with `auto`, 39/100 `random`, 9/100 without steering; the fixed endpoint passes 100/100; an 8-buyer faulted failure shrinks to 2 buyers in ~30 runs. On a real Python/Postgres app, a double-submit race was found 30/30 with `defer_writes` vs ~1 in 4 unsteered.
- **Next, in order:**
  1. **Steer only the workload's traffic.** Tag the scenario's requests (a header the app copies into `application_name`, or per-request connection checkout) so background workers, health checks and other developers' traffic pass through untouched.
  2. **Crash and restart faults (M9).** Kill, pause or restart a container or process mid-run: the "commit landed, publish never happened" and stranded-workflow bugs. Invariants run after the service comes back.
  3. **Background jobs as first-class workload.** Actors that enqueue a job and wait for it to finish, and invariants that wait for queues to drain.
  4. **Redis-aware proxy.** Per-command faults and ordering for RESP (locks, counters, idempotency keys kept in Redis).
  5. **History checking (Elle-style).** Infer which transactions read and wrote what from the Postgres traffic and detect isolation anomalies (lost update, write skew) without hand-written invariants.
  6. **Release.** crates.io, prebuilt binaries, a GitHub Action, a demo recording.

---

## Milestones

Each milestone ends with a checkpoint: a demo or test that must pass before moving on. Estimates assume evenings and weekends.

Status as of v0.1: M1–M8 done (M8 as statement-level steering plus the lost-commit fault), M10 mostly done (no crates.io release or demo GIF yet), M9 not started, M11 shipped early as statement steering because it turned out to be the core of the tool; the PCT algorithm itself was tried and removed (see decisions).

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
| 2026-12-13 | Default strategy `auto` | Measured on buggy-shop: defer_writes 60/60, random 22/60, pct 9/60 |
| 2026-12-13 | `goblin up` daemon; other commands forward to it when the ports are taken | The app must stay connected to the proxy between runs |
| 2026-12-14 | Remove PCT; `auto` = `defer_writes` 3/4, `random` 1/4 | PCT was last in every measurement, and its probability bound does not hold here: priorities attach to pooled connections (not requests), and a lone statement is released by timeout regardless of priority. Less code, no false guarantee |
| 2026-12-14 | Whoever binds the proxies (up, run or mcp) also serves the control port; hosts refuse other projects | Removes the three-owners problem: one process owns global scheduler state, every other command is a client |
| 2026-12-18 | HTTP proxy built on hyper (server side) and reqwest (upstream), bodies buffered | Per-route faults need whole requests; buffering keeps `duplicate` and `drop_response` simple. Streaming is not needed for API calls |
| 2026-12-14 | `token`/`uuid`/`run` come from a per-run nonce, not the seed | Replays must not re-send identities the app already stored, or idempotency hides the bug |
| 2026-12-13 | Single crate kept | No module has earned a split yet |

### Open

- How much of Elle's anomaly model to adopt, and can reads/writes be inferred from Postgres traffic (M8)?

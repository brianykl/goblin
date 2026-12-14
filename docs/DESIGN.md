# goblin design

## A lightweight, agent-first bug hunter for distributed application stacks

> Name: goblin. Note: the `goblin` crate on crates.io is already taken (a popular ELF/PE/Mach-O binary parser), so publish under a different crate name such as `goblin-chaos` while keeping the binary named `goblin`.

> **Update 2026-12-13 (v0.1 as built).** The biggest change from this plan: **steering statement order became the core feature** instead of a stretch goal (§12, §13). The postgres proxy holds every statement during a run and releases them one at a time in an order chosen by a strategy (`defer_writes`, `random`, `auto`; PCT was tried and removed on 2026-12-14, see the roadmap's decisions log); seeded faults ride on top. Proxy latency alone only widens race windows; ordering statements forces the interleaving. User docs: [`README.md`](../README.md), [`SETUP.md`](SETUP.md), [`SCENARIOS.md`](SCENARIOS.md). The crate layout stayed a single crate (§10).

Written 2026-12-11. The design reference: what goblin is, how its pieces fit, and why. **Milestones and current status live in [`ROADMAP.md`](../ROADMAP.md); reading lives in [`READING.md`](READING.md).** When this doc and the roadmap disagree, the roadmap wins and this doc gets fixed.

---

## 1. The one-sentence pitch

**A single Rust binary that attacks a running local stack with concurrent workloads and seeded network faults, checks invariants against the real database, shrinks any failure to a minimal reproduction, and hands the result to an agent (Claude) as compact JSON.**

"Jepsen for application stacks, in one binary, built for agents."

Example of the output we want Claude to receive:

```json
{
  "status": "invariant_violated",
  "scenario": "buy_race",
  "seed": 8172,
  "invariant": "sold_qty_le_listed_qty",
  "detail": "listing L-123 qty=1 sold=2",
  "minimal_repro": {
    "requests": ["POST /buy (buyer A)", "POST /buy (buyer B)"],
    "faults": ["postgres: +280ms latency on conn 3 between req 1 commit and req 2 read"]
  },
  "replay": "goblin replay runs/2026-12-11T14-02-11/8172"
}
```

---

## 2. Why this project

- **Learn Rust properly.** Async networking, ownership across tasks, error handling, CLIs, serialization, and later property-based search. All of it is used for real, not as exercises.
- **Learn distributed systems by breaking things.** Message reordering, timeouts, retries, duplicate delivery, partial failure, lost updates, write skew and idempotency all stop being textbook words once you watch them happen to a real app.
- **Directly useful.** The worst bugs in real app stacks are races: oversells, double sends, retries without idempotency, stranded state machines. Today they're found in prod. This tool should find them on a laptop.
- **A real gap.** It's something people want and nobody has packaged lightly. Jepsen is heavy and database-focused, Toxiproxy has no brain, Chaos Mesh needs Kubernetes, and none of them are built to be driven by an agent.
- **Finishable.** Every week ends in a usable tool. Full determinism (the hard, unfinishable part) is explicitly out of scope.

---

## 3. What we are NOT building (and why Hermit died)

The tempting version is an open-source Antithesis: run arbitrary unmodified programs fully deterministically by intercepting every syscall and controlling thread scheduling, so that any bug replays bit-for-bit from a seed.

Meta tried this with **Hermit** (Rust, built on their ptrace library **Reverie**). They archived it around 2023. There's no official post-mortem, but the likely reasons are:

- **Speed.** Determinism came from ptrace interception plus running threads one at a time. Multithreaded programs crawled.
- **The never-ending OS tail.** Every unusual syscall, signal, `rdtsc`, `cpuid` and vDSO path needs special handling. Real programs (Postgres, the JVM, Python with C extensions) hit all of them.
- **No product workflow.** It was a research tool. Meta's efficiency cuts killed a lot of infra research in that period.

**Our takeaway:** full determinism of arbitrary programs is a multi-year, team-sized effort, and it fights the real goal (lightweight and ergonomic). So:

| We give up | We keep |
|---|---|
| Bit-exact CPU/thread determinism | Seeded **workload schedule** and seeded **fault schedule** |
| Syscall interception | A network proxy plus the Docker API (pause, kill, restart) |
| "Replays 100% identically" | "Reproduces the bug most of the time, and we measure how often" |

Most real distributed bugs are triggered by **message ordering and timing at service boundaries**, not by CPU instruction interleaving. Controlling the boundaries gets most of the value at a tiny fraction of the cost.

A deterministic-time shim (fake clocks) may come back later as a stretch goal. See [Stretch ideas](#13-stretch-ideas).

---

## 4. Prior art and the gap

| Tool | What it does | Why it isn't this |
|---|---|---|
| **Jepsen** (Clojure) | Workload + faults + history + checkers (Knossos, Elle) against distributed databases | Heavy: needs a JVM, SSH'd nodes, Clojure test code. Aimed at databases, not app stacks. Not agent-friendly. |
| **Maelstrom** | Jepsen harness for toy nodes over stdin/stdout | Only for toy systems written against its protocol. |
| **Elle** | Checker that finds transactional anomalies in histories | A library inside Jepsen. A great idea to borrow from. |
| **Toxiproxy** (Shopify, Go) | TCP proxy with latency, timeouts and bandwidth limits | Only faults. No workload, no history, no checker, no shrinking, not seeded. |
| **Pumba / Chaos Mesh / Litmus** | Container and k8s chaos | Infra-level, k8s-heavy, no correctness checking. |
| **Hypothesis stateful testing / proptest** | Property-based testing with shrinking | Single process. No network faults, no real multi-service stack. |
| **madsim / turmoil** (Rust) | Deterministic simulation for Rust code | Only for Rust code written against them, not existing stacks. |
| **Antithesis** | Deterministic hypervisor plus fault search for anything | Closed, expensive, heavy. |
| **rr** | Record/replay single Linux processes | A debugger for one process, not multi-service fault search. |

**The gap:** nothing lightweight combines **concurrent workloads, seeded network faults, history recording, invariant checks against the real DB, shrinking, and agent-friendly output** for an ordinary docker-compose or local app stack.

> Do a novelty search before building. Look for "deterministic simulation testing open source", "jepsen for applications", "agent fault injection MCP", and "elle production traces". This space moves fast.

---

## 5. Design principles

1. **Seed every random choice.** One `--seed` drives the workload interleaving, which faults fire, when they fire and how big they are. Use `rand_chacha::ChaCha8Rng`. Never call `thread_rng()`.
2. **Record everything.** Every request, response, fault decision and invariant result goes to an append-only JSONL history. Shrinking and replay depend on it.
3. **JSON first, human second.** Every command has `--json`. The default human output is a pretty-printed view of the same data. Never print anything a machine can't parse in `--json` mode.
4. **Small reports.** A failure report should fit in about 300 tokens. Put the details in files and reference them by path.
5. **One binary, zero required infra.** `cargo install goblin` (or `brew install` later). No JVM, no daemon, no k8s. Docker is optional (only needed for container faults).
6. **Configuration is files an agent can write.** Scenarios, faults and invariants are TOML. An agent should be able to author a new scenario from a sentence.
7. **Measure reproducibility honestly.** `replay` reports "reproduced 9/10" instead of pretending to be deterministic.
8. **Boring tech inside.** tokio, serde, clap, reqwest, tokio-postgres. Save the novelty for scheduling, shrinking and checking.

---

## 6. Architecture

```
                ┌──────────────────────────── goblin (one binary) ───────────────────────────┐
                │                                                                                │
  scenario.toml │  ┌───────────┐   requests   ┌──────────────┐                                   │
 ───────────────┼─▶│ Scheduler │─────────────▶│ Workload     │──HTTP──▶  app (:8000)            │
  --seed 8172   │  │ (seeded)  │              │ runner       │                │                  │
                │  └─────┬─────┘              └──────┬───────┘                │ TCP              │
                │        │ fault plan                │ events                 ▼                  │
                │        ▼                           ▼                ┌──────────────┐           │
                │  ┌───────────┐  decisions   ┌──────────────┐        │ Fault proxy  │──▶ Postgres│
                │  │ Fault     │─────────────▶│ History      │◀───────│ (per target) │──▶ Redis   │
                │  │ planner   │              │ (JSONL)      │        └──────────────┘──▶ queue  │
                │  └───────────┘              └──────┬───────┘                                   │
                │        ▲                           │                                           │
                │        │ smaller plan              ▼                                           │
                │  ┌───────────┐  verdict     ┌──────────────┐  SQL   ┌──────────────┐           │
                │  │ Shrinker  │◀─────────────│ Checkers     │───────▶│ Postgres     │           │
                │  └───────────┘              └──────┬───────┘        └──────────────┘           │
                │                                    ▼                                           │
                │                             report.json ──▶ CLI / MCP ──▶ Claude               │
                └────────────────────────────────────────────────────────────────────────────────┘
```

Data flow for one run:

1. **Scheduler** reads the scenario plus the seed and produces a concrete plan: which requests, which concurrency, which start offsets.
2. **Fault planner** produces a fault plan from the seed: which connection, which fault, when, and how big.
3. **Workload runner** fires the requests. The **fault proxy** applies faults to the app's traffic to its dependencies.
4. Everything is appended to the **history**.
5. **Checkers** run invariants (SQL plus history-based checks) after the run, and optionally during it.
6. On a violation, the **shrinker** re-runs with smaller plans until it finds a minimal failing one.
7. A **report** is written, and the CLI or MCP returns the compact summary.

---

## 7. The pieces in detail

### 7.1 Fault proxy

A TCP proxy per dependency: the app connects to `localhost:15432` instead of `localhost:5432`, and so on.

**Faults (v1):**

| Fault | Effect | Catches |
|---|---|---|
| `latency` | Delay bytes in one direction by a seeded amount | Race windows, timeout-then-retry double execution |
| `stall` | Stop forwarding for N ms, then resume | Lock waits, pool exhaustion, client timeouts |
| `reset` | RST the connection mid-stream | Half-committed work, retries that aren't idempotent |
| `close_after_bytes` | Cut after N bytes | Partial responses, "did my commit land?" ambiguity |
| `blackhole` | Accept but never forward | Hung requests, missing timeouts |
| `bandwidth` | Throttle | Slow-consumer bugs |

**Later:**
- Protocol-aware faults for Postgres (delay *only* the `COMMIT` message, fail *after* commit, before the reply). This is the killer feature: "commit succeeded but client saw an error" is the source of the most real-world double-execution bugs.
- HTTP-aware faults for third-party mocks (duplicate webhook delivery, out-of-order webhooks, 500 after side effect).
- Docker faults: `pause` / `kill` / `restart` a container (a queue worker dies mid-task).

**Per-connection identity:** tag each proxied connection with an id and log open/close events, so the history can say "fault hit conn 3 during request 2".

**Control plane:** the proxy takes its fault plan from the run (in-process), and also exposes a tiny local HTTP control API so it can run standalone (`goblin proxy --listen :15432 --upstream :5432 --seed 42 --latency 50..300ms`).

### 7.2 Scenarios (workloads)

TOML that an agent can write. Example:

```toml
name = "buy_race"
description = "Many buyers try to buy the last ticket of one listing at once."

[setup]
# Optional: SQL or an HTTP call that creates fresh fixtures and returns ids.
sql = "fixtures/buy_race_setup.sql"
capture = { listing_id = "listing_id", event_id = "event_id" }

[[actor]]
name = "buyer"
count = 10                         # 10 concurrent buyers
auth = { kind = "bearer_from_sql", sql = "select token from test_users limit {{count}}" }

[[actor.step]]
method = "POST"
path = "/api/orders"
json = { listing_id = "{{listing_id}}", qty = 1 }
retry = { on = ["timeout", "5xx"], max = 2 }   # retries are where the double-execution bugs hide

[schedule]
start_jitter_ms = [0, 50]          # seeded spread of start times
timeout_ms = 5000

[faults]
targets = ["postgres"]
latency_ms = [0, 300]
reset_probability = 0.02

[[invariant]]
name = "sold_qty_le_listed_qty"
sql = """
select l.uqid, l.qty, count(t.*) as sold
from listing l join transaction t on t.listing_uqid = l.uqid
where l.uqid = '{{listing_id}}'
group by l.uqid, l.qty
having count(t.*) > l.qty
"""
# Rows returned = violation.
```

Actor kinds to support over time: HTTP (v1), webhook sender (to simulate third parties calling us), "ops user" (admin endpoints), and a shell command (escape hatch).

### 7.3 History

Append-only JSONL, one line per event:

```json
{"t":1234,"kind":"req_start","actor":"buyer#3","req":7,"method":"POST","path":"/api/orders"}
{"t":1301,"kind":"fault","target":"postgres","conn":3,"fault":"latency","ms":280}
{"t":1611,"kind":"req_end","req":7,"status":200,"body_digest":"9f2c..."}
{"t":2100,"kind":"invariant","name":"sold_qty_le_listed_qty","ok":false,"rows":1}
```

The history makes three things possible:
- **Replay**: re-issue the same plan.
- **Shrinking**: know which requests and faults were involved.
- **History checkers**: check properties of what clients *observed*, not just the final DB state.

### 7.4 Checkers

Two families:

**State invariants (SQL after the run).** Rows returned mean a violation. These are easy for an agent to write. Examples:
- sold ≤ listed
- every payout has exactly one ledger row
- no transfer sent twice for the same ticket
- every order is in a terminal state after N seconds (catches stranded state machines)

**History checks (from client observations).** Built in:
- `idempotent_retry`: a retried request with the same idempotency key must not create a second effect.
- `no_lost_ack`: a client that got 200 must see its effect in the DB. A client that got an error, and the effect still landed, is flagged as "ambiguous success" (common and important).
- `monotonic_reads`: once a client has seen state X, it never sees older state.
- Later, Elle-style anomaly detection: lost update, write skew, G-single and so on, from request/response pairs annotated with what they read and wrote.

### 7.5 Shrinking

Once a run fails, find the smallest plan that still fails:

1. Remove actors (10 buyers down to 2).
2. Remove faults one at a time.
3. Narrow fault magnitudes (latency 0–300 ms down to the window that matters).
4. Narrow start jitter.

Each candidate re-runs N times (default 5), and a candidate "still fails" if it fails at least k times. That handles non-determinism honestly. This is delta debugging (Zeller) plus property-based shrinking (Hypothesis), adapted to flaky systems. **It's the most interesting algorithmic part of the project.**

### 7.6 Reports

- `report.json`: compact summary (the example at the top).
- `history.jsonl`: everything.
- `plan.json`: the exact plan used, for replay.
- `report.md`: a human-readable story ("buyer#3 and buyer#7 both read qty=1 while the Postgres latency fault held conn 3...").

---

## 8. Agent interface (CLI JSON + MCP)

### CLI

```
goblin init                      # scaffold goblin.toml + scenarios/ + invariants/
goblin proxy  --listen :15432 --upstream :5432 [--seed N] [fault flags]
goblin run    scenarios/buy_race.toml [--seed N] [--runs 20] [--json]
goblin replay runs/<id>/<seed>   [--times 10] [--json]
goblin shrink runs/<id>/<seed>   [--json]
goblin check  invariants/*.toml  [--json]     # just run invariants against current DB
goblin explain runs/<id>/<seed>               # human story of a failure
goblin mcp                                    # start the MCP server on stdio
```

`run --runs 20` tries 20 seeds and stops at the first failure (or reports "20/20 passed").

### MCP tools (for Claude)

| Tool | Purpose |
|---|---|
| `list_scenarios` | What can be run |
| `write_scenario` | Validate and save a scenario TOML the agent wrote |
| `run_scenario` | Run with seed(s) and return the compact report |
| `replay` | Re-run a failure, with the reproduction rate |
| `shrink` | Minimize a failure |
| `explain` | Narrative of a failure plus the relevant history slice |
| `check_invariants` | Run invariants against the current DB state |

**Agent workflow we're designing for:**

> "I just changed the order-creation path. Use goblin to check for races."
> Claude writes `buy_race.toml`, runs 50 seeds, finds seed 8172 oversells, shrinks it to 2 buyers plus one latency fault on COMMIT, reads `explain`, finds the missing `SELECT ... FOR UPDATE`, fixes it, and re-runs 200 seeds green.

---

## 9. First real target: an ordinary app stack

App-specific scenarios (your own tables, endpoints, fixtures) belong in a private folder or in the app's own repo, not in goblin. The public target is `examples/buggy-shop`.

Scenario shapes with the highest expected yield, for any marketplace or order-processing app:

| Scenario | Faults | Invariant | Why it's likely to find something |
|---|---|---|---|
| **Buy race**: N buyers, one qty-1 item | DB latency, reset | sold ≤ stock | The classic oversell |
| **Duplicate checkout retry**: a buyer retries after a timeout | Stall the DB past the client timeout | one order per checkout attempt | Timeout-then-retry double execution |
| **Webhook double-delivery**: a third party retries a webhook | Duplicate or reorder deliveries | one effect per event id | Handlers that aren't idempotent |
| **Cancel vs buy**: at the same moment | Latency | no sale on a cancelled item | Check-then-act across two requests |
| **External side effect, then crash**: a payment call, then the DB write | Kill the worker between them | one charge per order | Ambiguous success around external calls |
| **Stranded state**: any multi-step flow | Reset mid-flow | every order reaches a terminal state within T | Workflows that stop halfway |

Setup notes:
- Run against a local or disposable stack only. Point the app's DB host or port at the goblin proxy via config.
- Mock third-party APIs locally, and fault the app-to-mock connections too.
- Fixtures: a setup SQL that creates fresh rows per run, so runs don't interfere.

---

## 10. Repo layout and starter crates

```
goblin/
├── Cargo.toml              # workspace
├── crates/
│   ├── goblin-cli/      # clap binary: init, proxy, run, replay, shrink, check, explain, mcp
│   ├── goblin-core/     # plan, scheduler, seed handling, history types, report types
│   ├── goblin-proxy/    # TCP proxy + Fault trait + fault impls (later: pg protocol)
│   ├── goblin-workload/ # scenario parsing, actors, HTTP runner
│   ├── goblin-check/    # SQL invariants + history checkers
│   ├── goblin-shrink/   # shrinking algorithms
│   └── goblin-mcp/      # MCP server over stdio
├── examples/
│   └── buggy-shop/         # tiny docker-compose app with a deliberate oversell bug, for demos and CI
├── scenarios/              # example scenarios against buggy-shop
└── docs/
```

Start with **one crate** (`goblin`) and split it only when a module gets big. A workspace on day one is premature.

Starter dependencies:

```toml
[dependencies]
tokio = { version = "1", features = ["full"] }
clap = { version = "4", features = ["derive"] }
serde = { version = "1", features = ["derive"] }
serde_json = "1"
toml = "0.8"
reqwest = { version = "0.12", features = ["json"] }
tokio-postgres = "0.7"
rand = "0.8"
rand_chacha = "0.3"
tracing = "0.1"
tracing-subscriber = "0.3"
anyhow = "1"
thiserror = "1"
bytes = "1"
# later: bollard (docker), proptest (dev), futures
```

The week-1 proxy is about 15 lines of tokio. Write it yourself: it is assignment M1 in `docs/assignments/`.

---

## 11. Risks

| Risk | Mitigation |
|---|---|
| Scope creep toward full determinism | Section 3 is a contract. Deterministic time is a stretch goal only after v0.1. |
| Rust learning curve stalls progress | Stay simple: owned data, clone freely, `anyhow` everywhere. Optimize nothing until milestone 6. |
| Flaky reproduction makes results untrustworthy | Report reproduction rates. Shrinking uses "fails k of N". Never claim determinism. |
| No demo target, so no motivation | `examples/buggy-shop` from week 3 gives a guaranteed bug to find. A real app stack gives a real one. |
| Losing momentum | Each milestone is one week and ends in a demo. Keep a `LOG.md` with one line per session. |
| It already exists | Novelty search before day 1. If something close exists, contribute to it or differentiate (agent-first, app-stack-first). |

**Definition of finished (v0.1):** milestones 1–7 plus 10. Someone can `cargo install` it, point it at `examples/buggy-shop`, and have Claude find and minimize the oversell bug through MCP.

---

## 12. Open questions

- **Crate name.** `goblin` is taken on crates.io (binary parser). Pick a published crate name (`goblin-chaos`, `goblin-cli`) and keep the installed binary as `goblin`.
- **Scenario format.** TOML is agent-friendly and strict. Is there a case for allowing a small scripting escape hatch (Lua via `mlua`, or a Python subprocess) for setups that are hard to express?
- **History checkers.** How much of Elle's model to adopt? It needs requests annotated with what they read and wrote. Can that be inferred from Postgres protocol traffic (milestone 8) instead of from the app?
- **Where faults live.** Proxy only, or also an `LD_PRELOAD` shim for in-process faults (for example, fake `clock_gettime`) as the first step toward deterministic time?
- **Concurrency control.** Should the scheduler actively *steer* interleavings (hold request B until request A reaches the DB, PCT-style), rather than only jittering start times? Steering is far more effective at finding races and is a strong differentiator.
- **License.** MIT/Apache-2.0 dual (the Rust norm) vs AGPL.

---

## 13. Stretch ideas

- **Interleaving steering (PCT).** Probabilistic Concurrency Testing (Burckhardt et al., ASPLOS 2010) picks random priority-change points and finds deep races with provable probability. Apply it at the proxy level: hold or release protocol messages to force specific interleavings. This is the most promising "nobody has this" feature.
- **Deterministic time shim.** `LD_PRELOAD` or seccomp-notify interception of `clock_gettime` / `nanosleep` / `getrandom` for one process, to make timeouts deterministic. The first lesson: the vDSO bypasses syscalls.
- **Production trace checker.** Run the history checkers over OpenTelemetry traces, to find anomalies that actually happened in prod.
- **Coverage-guided fault search.** Bias fault plans toward ones that reach new code paths (read app coverage or new log lines), like AFL but for faults.
- **Shadow-traffic migration diffing.** Replay recorded Postgres traffic against a new schema or shard layout and diff the results.
- **GitHub Action.** Run N seeds per PR against a compose stack and post the minimal repro as a PR comment.

---


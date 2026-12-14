# goblin

**Finds race conditions in your app by choosing the order in which concurrent requests' database statements run.**

goblin sits between your app and Postgres. While a scenario runs, it holds each statement for a moment and decides which connection goes next, so the bad interleaving (both buyers read `stock = 1` before either writes) happens on purpose, not by luck. It also injects seeded faults, checks invariants against your real database, shrinks failures to a minimal reproduction, and reports compact JSON for agents.

One binary. No agents, SDKs or code changes in your app: you point its database URL at goblin.

```
$ goblin run scenarios/buy_race.toml --runs 50
✗ invariant violated  buy_race  seed 1001
  ✗ no_oversell: id=4 orders=2 stock=-1
  buyer POST /buy: 200×2
  db: 2 conns, 8 statements, 6 contended choices, 0 faults, defer_writes steering
  interleaving:
    c1: select stock from items where id = $1  [chosen over c2]
    c2: select stock from items where id = $1  [chosen over c1]
    c2: update items set stock = stock - 1 where id = $1  [chosen over c1]
    c2: insert into orders (item_id, buyer) values ($1, $2)  [chosen over c1]
    c1: update items set stock = stock - 1 where id = $1
    c1: insert into orders (item_id, buyer) values ($1, $2)

$ goblin shrink runs/20261214-045435-buy_rush/3
original: browser×3, buyer×8 (2 steps) + latency 0-15ms + reset p=0.01 + jitter 0-40ms
minimal:  buyer×2 (1 step)  (seed 3, reproduces 10/10)
```

**Status:** v0.1, early. It works on the example app and real Python/Postgres stacks; expect rough edges. See [`ROADMAP.md`](ROADMAP.md).

## Why

The worst production bugs in ordinary web apps are races: oversells, double charges, retries that run twice, "the commit landed but the client saw an error", workflows stranded halfway. They pass code review and tests because the bad timing almost never happens on a laptop.

Most of those races are decided by **the order in which statements from different requests reach the database**. goblin controls exactly that, from outside the app, without a deterministic hypervisor. It's Jepsen for application stacks, built to be driven by an agent.

## Does steering actually help?

Measured on [`examples/buggy-shop`](examples/buggy-shop) (FastAPI + psycopg pool + Postgres 16), two buyers arriving 0–30 ms apart (60–100 seeds per row):

| Setup | Oversell found |
|---|---|
| No steering (`strategy = "off"`, plain timing luck) | 19 / 100 |
| `pct` (Probabilistic Concurrency Testing) | 9 / 60 |
| `random` | 22 / 60 |
| `defer_writes` | **60 / 60** |
| `auto` (the default mix) | **65 / 100** |
| Fixed endpoint (`/buy_safe`), `auto` | 0 / 100 ✓ |

Without steering, the race only shows up when the two requests happen to overlap. With steering, goblin makes them overlap and then picks the losing order.

On a real production Python/Postgres codebase (Falcon + psycopg 3, ~20 statements per request), goblin found a double-submit check-then-act bug (two reservations for one user) in 30/30 seeds with `defer_writes`, against roughly 1 in 4 with timing luck alone. It also found a lost-update counter. Wide races like that counter show up without steering too; steering matters for the narrow ones.

## Quick start (example app)

Needs Docker, [uv](https://docs.astral.sh/uv/) and Rust.

```bash
cargo install --git https://github.com/brianykl/goblin goblin-chaos   # installs `goblin`
git clone https://github.com/brianykl/goblin && cd goblin/examples/buggy-shop

docker compose up -d --wait        # Postgres on 127.0.0.1:54329
goblin up &                        # proxy on 127.0.0.1:15432, passes traffic through between runs
uv run app.py &                    # the app, connected to goblin instead of Postgres
goblin doctor                      # ✓ app traffic: goblin has seen 2 connections

goblin run scenarios/buy_race.toml --runs 50
goblin run scenarios/buy_race_safe.toml --runs 50     # the fixed endpoint passes
goblin run scenarios/double_charge.toml --runs 20     # lost COMMIT ack + client retry = paid twice
goblin run scenarios/buy_rush.toml --runs 20 && goblin shrink runs/<dir>/<seed>
```

## Your own app

```bash
cd your-app
goblin init                        # finds DATABASE_URL in your env or .env, writes goblin.toml
```

1. Point the app's database URL at goblin (`init` prints the URL to use, e.g. `postgres://app:pw@127.0.0.1:15432/app`). Restart the app.
2. `goblin up` in a terminal. Leave it running; with no scenario active it is a plain pass-through.
3. `goblin doctor` confirms traffic is flowing.
4. Write a scenario (or ask Claude to) and `goblin run scenarios/x.toml --runs 50`.

Docker Compose apps, pgbouncer, several databases, Redis and other dependencies, Django/Rails/Node settings: see [`docs/SETUP.md`](docs/SETUP.md).

## Scenarios

A scenario is a TOML file an agent can write from one sentence:

```toml
name = "buy_race"

[[setup]]                      # fresh fixtures each run; columns become {{variables}}
sql = "insert into items (name, stock) values ('race', 1) returning id as item_id"

[[actor]]
name = "buyer"
count = 2

[[actor.step]]
http = { method = "POST", path = "/buy", json = { item_id = "{{item_id|int}}" } }

[[invariant]]                  # any returned row is a violation
name = "no_oversell"
sql = "select id from items where id = {{item_id|int}} and stock < 0"

[[invariant]]                  # or check what clients saw
name = "one_winner"
responses = { actor = "buyer", status = "2xx", max = 1 }
```

Full reference: [`docs/SCENARIOS.md`](docs/SCENARIOS.md).

## How it works

1. **Proxy.** goblin speaks just enough of the Postgres wire protocol to find statement boundaries (`Query`, `Parse/Bind/Execute/Sync`) and the server's `ReadyForQuery`.
2. **Steer.** During a run, every statement is held until the scheduler releases it. Released statements run one at a time, so the database sees exactly the order goblin chose. A lone statement waits up to `gather_ms` when another actor could still send a competing one. A statement blocked on a lock is detected (`stuck_ms`) and stops holding up the others.
3. **Choose.** Strategies: `defer_writes` (reads go before waiting writes, the interleaving behind oversells, lost updates and write skew), `random`, and `pct` (random priorities plus `depth − 1` priority-change points, after Burckhardt et al., ASPLOS 2010). `auto` picks one per run from the seed.
4. **Fault.** Seeded latency and resets on any proxied dependency, plus **lost commit acknowledgements**: the `COMMIT` reaches Postgres but the app's connection is cut before the reply, so the app sees an error for work that actually happened.
5. **Check.** SQL invariants against the real database, and response-count checks on what clients observed.
6. **Shrink.** Remove actors, instances, steps, faults and jitter while the same invariant still fails, then measure the minimal plan's reproduction rate.
7. **Report.** A compact JSON summary (~300 tokens), with `history.jsonl`, `plan.json` and `result.json` saved under `runs/`.

goblin never claims determinism. The seed fixes the workload, the scheduling decisions and the fault decisions; CPU timing still varies. `goblin replay` reports how often a failure reproduces ("9/10").

## Agents (MCP)

```bash
claude mcp add goblin -- goblin -C /path/to/your-app mcp
```

Tools: `list_scenarios`, `write_scenario`, `run_scenario`, `replay`, `shrink`, `explain`, `check_invariants`, `doctor`. The loop it's designed for: *"I changed checkout; check it for races."* Claude writes the scenario, runs 50 seeds, shrinks the failure, reads `explain`, fixes the missing `FOR UPDATE`, and reruns 200 seeds green.

## Commands

```
goblin init [--db URL] [--app URL] [--port 15432]   write goblin.toml + scenarios/example.toml
goblin up                                           keep proxies open; other commands use it
goblin doctor [--json]                              check database, upstreams, app, traffic
goblin run <scenario> [--runs N] [--seed S] [--keep-going] [--json]
goblin replay <run_dir> [--times 10] [--json]
goblin shrink <run_dir> [--tries 5] [--json]
goblin explain <run_dir> [--lines 80]
goblin check <scenario> [--var k=v] [--json]        run SQL invariants against current data
goblin validate <scenario>
goblin scenarios [--json]
goblin mcp                                          MCP server on stdio
```

`run` exits 0 on pass, 1 on an invariant violation and 2 on errors, so it drops into CI.

## Limits (honest)

- **Postgres only** for steering. Other TCP dependencies (Redis, HTTP mocks, queues) get latency and reset faults only.
- **Plaintext only.** goblin refuses TLS from the app (`sslmode=disable` or `prefer`) and connects to the upstream without TLS. Local and CI stacks only.
- **Races decided inside one process** (two threads sharing memory, no database round trip in between) are out of reach.
- **Steering adds latency** (up to `gather_ms` per statement while others could compete). Don't point production traffic at it.
- **Not deterministic.** Measured reproduction rates instead.

## License

MIT OR Apache-2.0.

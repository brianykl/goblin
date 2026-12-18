# goblin

**Finds race conditions in your app by choosing the order in which concurrent requests' database statements run.**

goblin sits between your app and Postgres. While a scenario runs, it holds each statement for a moment and decides which connection goes next, so the bad interleaving (both buyers read `stock = 1` before either writes) happens on purpose, not by luck. It also injects seeded faults, checks invariants against your real database, shrinks failures to a minimal reproduction, and reports compact JSON for agents.

One binary. No agents, SDKs or code changes in your app: you point its database URL at goblin.

```
$ goblin run buy_race --runs 50
✗ invariant violated  buy_race  seed 100
  ✗ no_oversell: id=1853 orders=2 stock=-1
  ✗ one_winner: 2 2xx responses for actor "buyer", expected at most 1
  buyer POST /buy: 2× 200
  db: 2 conns, 8 statements, 6 contended choices, 0 faults, defer_writes steering
  interleaving:
    c4: select stock from items where id = $1  [chosen over c3]
    c3: select stock from items where id = $1  [chosen over c4]
    c4: update items set stock = stock - 1 where id = $1  [chosen over c3]
    c4: insert into orders (item_id, buyer) values ($1, $2)  [chosen over c3]
    c3: update items set stock = stock - 1 where id = $1
    c3: insert into orders (item_id, buyer) values ($1, $2)

$ goblin shrink runs/20261214-083659-buy_rush/7
original: browser×3 (1 step), buyer×8 (2 steps) + latency 0-15ms + reset p=0.01 + jitter 0-40ms + auto steering
minimal:  buyer×2 (1 step) + defer_writes steering  (seed 7, reproduces 6/6)
```

**Status:** v0.1, early. It works on the example app and real Python/Postgres stacks; expect rough edges. See [`ROADMAP.md`](ROADMAP.md).

## Why

The worst production bugs in ordinary web apps are races: oversells, double charges, retries that run twice, "the commit landed but the client saw an error", workflows stranded halfway. They pass code review and tests because the bad timing almost never happens on a laptop.

Most of those races are decided by **the order in which statements from different requests reach the database**. goblin controls exactly that, from outside the app, without a deterministic hypervisor. It's Jepsen for application stacks, built to be driven by an agent.

## Does steering actually help?

Measured on [`examples/buggy-shop`](examples/buggy-shop) (FastAPI + psycopg pool + Postgres 16), two buyers arriving 0–30 ms apart, seeds 1000–1099 for every row:

| Setup | Oversell found |
|---|---|
| No steering (`strategy = "off"`, plain timing luck) | 9 / 100 |
| `random` order | 39 / 100 |
| `defer_writes` (reads before writes) | **100 / 100** |
| `auto` (the default: `defer_writes` 3 seeds in 4, else `random`) | **80 / 100** |
| Fixed endpoint (`/buy_safe`), `auto` | 0 / 100 ✓ |

Without steering, the race only shows up when the two requests happen to overlap. With steering, goblin makes them overlap and then picks the losing order. A "chosen over" mark in the interleaving is a moment where another connection was waiting and goblin decided who went first.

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

goblin run buy_race --runs 50
goblin run buy_race_safe --runs 50       # the fixed endpoint passes
goblin run double_charge --runs 20       # lost COMMIT ack + client retry = paid twice
uv run provider.py &                     # fake payment provider, reached through goblin's http proxy
goblin run checkout_retry --runs 30      # provider's reply lost or late + retry = charged twice
goblin run buy_rush --runs 20            # then: goblin shrink <run dir it prints>
```

## Your own app

```bash
cd your-app
goblin init                        # finds DATABASE_URL in your env or .env, writes goblin.toml
```

1. Point the app's database URL at goblin (`init` prints the URL to use, e.g. `postgres://app:pw@127.0.0.1:15432/app`). Restart the app.
2. `goblin up` in a terminal and leave it running. **Your app now reaches its database through goblin**, so keep it up while you work; with no scenario active it is a plain pass-through.
3. `goblin doctor` confirms traffic is flowing.
4. Write a scenario (or ask Claude to) and `goblin run <name> --runs 50`.

Only one goblin process owns the proxy ports: whichever starts first (`goblin up`, a `run`, or the MCP server). Every other goblin command for the same project sends its work there, with progress, and Ctrl-C cancels it.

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
2. **Steer.** During a run, every statement is held until the scheduler releases it. Released statements run one at a time, so the database sees them in the order goblin chose. A lone statement waits up to `gather_ms` when another actor could still send a competing one. A statement blocked on a lock is detected (`stuck_ms`) and stops holding up the others.
3. **Choose.** `defer_writes` releases waiting reads before waiting writes (and counts a `COMMIT` as a write only if its transaction wrote), so every transaction reads the old state: the interleaving behind oversells, lost updates and write skew. `random` picks any waiting connection, which reaches orders where a write must land between two reads. `auto` picks one per seed.
4. **Fault.** Seeded latency and connection resets on any proxied dependency, plus **lost commit acknowledgements**: the `COMMIT` (or autocommit write) reaches Postgres but the app's connection is cut before the reply, so the app sees an error for work that actually happened. For HTTP services the app calls, per-route rules inject errors, timeouts, late or dropped responses and duplicate delivery: the payment provider charged the card, but the app never heard back.
5. **Check.** SQL invariants against the real database, and response-count checks on what clients observed.
6. **Shrink.** Remove actors, instances, steps, faults and jitter while the same invariant still fails, then measure the minimal plan's reproduction rate.
7. **Report.** A compact JSON summary (~300 tokens), with `history.jsonl`, `plan.json` and `result.json` saved under `runs/`.

goblin never claims determinism. The seed fixes the workload plan and goblin's own choices, but which statements are waiting at a given moment still depends on timing. `goblin replay` reports how often a failure reproduces ("9/10").

## Agents (MCP)

```bash
claude mcp add goblin -- goblin -C /path/to/your-app mcp
```

Tools: `list_scenarios`, `write_scenario`, `run_scenario`, `replay`, `shrink`, `explain`, `check_invariants`, `doctor`. The loop it's designed for: *"I changed checkout; check it for races."* Claude writes the scenario, runs 50 seeds, shrinks the failure, reads `explain`, fixes the missing `FOR UPDATE`, and reruns 200 seeds green.

## Commands

```
goblin init [--db URL] [--app URL] [--port 15432]   write goblin.toml + scenarios/example.toml
goblin up                                           own the proxies; other commands use this one
goblin doctor                                       check database, upstreams, app, traffic
goblin scenarios                                    list and validate scenarios/
goblin run <scenario> [--runs N] [--seed S] [--keep-going]
goblin replay <run_dir> [--times 10]
goblin shrink <run_dir> [--tries 5]
goblin explain <run_dir> [--lines 80]
goblin check <scenario> [--var k=v]                 run SQL invariants against current data
goblin mcp                                          MCP server on stdio
```

`<scenario>` is a path or a name in `scenarios/`. Every command takes `--json` (errors too) and `-C <project dir>`. Exit codes: 0 pass, 1 invariant violated, 2 error, so `run` drops into CI.

## Limits (honest)

- **Postgres only** for steering (choosing order). HTTP services get per-route faults but are not reordered; other TCP dependencies (Redis, queues) get latency and resets only.
- **Plain HTTP/1.1** for http proxies: no HTTPS to real third parties (use a local stub or sandbox), no HTTP/2, bodies are buffered.
- **Plaintext only.** goblin refuses TLS from the app (`sslmode=disable` or `prefer`) and connects to the upstream without TLS. Local and CI stacks only.
- **Races decided inside one process** (two threads sharing memory, no database round trip in between) are out of reach.
- **Steering adds latency** (up to `gather_ms` per statement while others could compete). Don't point production traffic at it.
- **Not deterministic.** Measured reproduction rates instead.
- **Keyword-level SQL knowledge.** goblin classifies statements by keywords (`UPDATE`, `SELECT … FOR UPDATE`…), so a write hidden inside a SQL function call looks like a read to `defer_writes`; `random` still reaches it.
- **Every connection on the proxy is steered during a run**, including background workers and health checks. Use a separate proxy (and `steer.targets`) to leave some traffic alone.

## License

MIT OR Apache-2.0.

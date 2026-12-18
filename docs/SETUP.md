# Setting goblin up for different stacks

goblin needs one thing from your app: **its Postgres connection must go through goblin's proxy.** Everything else (setup SQL, invariants) uses a direct connection that goblin opens itself.

```
app ──► goblin proxy (listen) ──► Postgres (upstream)
goblin ─────────── direct (db.url) ───────────► Postgres     setup + invariants
```

Run `goblin up` once and leave it running: with no scenario active it is a plain pass-through, so your app keeps working normally, and every `goblin run`/`replay`/`shrink` (and the MCP server) sends its work to it. Exactly one goblin process owns the proxy ports, whichever started first; the others reach it on `control.listen` (default `127.0.0.1:15400`) and refuse if it serves a different project. Without `goblin up`, a `run` owns the ports only while it runs, and the app reconnects on the first run (most pools do this automatically, but the first run can be slow).

Two projects at once need different proxy ports *and* different `control.listen` addresses.

`goblin doctor` tells you whether traffic is actually reaching goblin. If a run reports `no database statements passed through goblin`, the app is still talking to Postgres directly.

---

## App runs on your machine, Postgres anywhere local

The default `goblin init` layout:

```toml
[db]
url = "postgres://app:pw@127.0.0.1:5432/app"          # direct

[[proxy]]
name = "postgres"
kind = "postgres"
listen = "127.0.0.1:15432"
upstream = "127.0.0.1:5432"
```

Start the app with `DATABASE_URL=postgres://app:pw@127.0.0.1:15432/app` (same credentials and database, goblin's port).

## App runs in Docker Compose

Containers can't reach the host's `127.0.0.1`. Two options.

**A. goblin on the host (simplest).** Listen on all interfaces and point the container at the host:

```toml
[[proxy]]
name = "postgres"
kind = "postgres"
listen = "0.0.0.0:15432"
upstream = "127.0.0.1:5432"     # Postgres's published port
```

```yaml
# compose.override.yml
services:
  api:
    environment:
      DATABASE_URL: postgres://app:pw@host.docker.internal:15432/app
    extra_hosts:
      - "host.docker.internal:host-gateway"     # needed on Linux
```

**B. Postgres not published to the host.** Publish it (`ports: ["127.0.0.1:5432:5432"]`) so goblin can reach it, then use option A.

## pgbouncer

Put goblin **in front of** pgbouncer (app → goblin → pgbouncer → Postgres). Steering works at the level of the app's own statements, which is what matters. Both session and transaction pooling are fine.

## Several databases or other dependencies

Add one `[[proxy]]` per dependency:

- `kind = "postgres"`: statements are steered; latency, reset and lost-commit faults.
- `kind = "http"`: plain HTTP/1.1 services the app calls (internal services, a local mock of a third-party API). Per-route faults with `[[faults.http]]` (see [`SCENARIOS.md`](SCENARIOS.md)). Point the app's base URL for that service at the proxy. goblin cannot sit inside HTTPS to a real third party; use a local stub or sandbox endpoint over plain HTTP.
- `kind = "tcp"`: anything else (Redis, queues); latency and reset faults only.

```toml
[[proxy]]
name = "orders-db"
kind = "postgres"
listen = "127.0.0.1:15432"
upstream = "127.0.0.1:5432"

[[proxy]]
name = "ledger-db"
kind = "postgres"
listen = "127.0.0.1:15433"
upstream = "127.0.0.1:5433"

[[proxy]]
name = "payments"
kind = "http"
listen = "127.0.0.1:15480"
upstream = "127.0.0.1:8078"     # the provider stub; the app's PAYMENTS_URL → http://127.0.0.1:15480

[[proxy]]
name = "redis"
kind = "tcp"
listen = "127.0.0.1:16379"
upstream = "127.0.0.1:6379"
```

A scenario can limit steering and faults to some of them:

```toml
[steer]
targets = ["orders-db"]

[faults]
targets = ["redis"]
latency_ms = [0, 50]
```

`[db] url` is the database invariants run against. For invariants on another database, run a second scenario with a different project file (`goblin -C other-dir run ...`).

## Background workers (Celery, Hatchet, Sidekiq, cron)

Point the workers' database URL at goblin too. Their statements are steered like any others. If the race is between a request and a worker (rather than two requests), set

```toml
[steer]
active_window_ms = 100     # hold a lone statement while any other connection was active recently
```

and give the workers time to finish before invariants run:

```toml
[schedule]
settle_ms = 2000
```

Actors can also trigger work directly with a shell step: `exec = "python manage.py run_payouts --once"`.

## Framework notes

| Stack | What to set |
|---|---|
| SQLAlchemy / psycopg / asyncpg | `DATABASE_URL` host and port; `sslmode=disable` or `prefer` |
| Django | `DATABASES["default"]["HOST"]`/`PORT`; `OPTIONS: {"sslmode": "prefer"}` |
| Rails | `DATABASE_URL` or `database.yml` host/port; `sslmode: prefer` |
| Node (pg, Prisma, Drizzle) | connection string host/port; Prisma: `?sslmode=prefer` |
| Go (pgx) | connection string host/port; `sslmode=prefer` |

Prepared statements, pipelining and named portals are understood. `COPY` passes through unsteered.

## Configuration values from the environment

Both goblin.toml and scenarios expand `${VAR}` and `${VAR:-default}`. To read a dotenv file:

```toml
env_file = ".env"

[db]
url = "${DATABASE_URL_DIRECT}"
```

## Auth

Put shared headers in goblin.toml (`[app] headers = { Authorization = "Bearer ${TOKEN}" }`), per-step headers in the scenario, or capture a token in setup:

```toml
[[setup]]
http = { method = "POST", path = "/login", json = { user = "test", password = "test" } }
capture = { token = "/access_token" }

[[actor.step]]
http = { method = "POST", path = "/buy", headers = { Authorization = "Bearer {{token}}" }, json = { ... } }
```

## CI

```yaml
- run: docker compose up -d --wait
- run: goblin up &
- run: ./start-app.sh &   # with DATABASE_URL pointing at goblin
- run: goblin run buy_race --runs 100 --json > goblin.json
```

`goblin run` exits 1 when an invariant is violated.

## Safety

goblin is for local and CI stacks. The control address accepts requests (including scenarios with `exec` steps) from any local process, so keep it on `127.0.0.1`. Steering adds latency and faults break connections, so never point production traffic or production databases at it. Setup SQL and invariants run with the credentials in `[db] url`.

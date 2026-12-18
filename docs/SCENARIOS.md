# Scenario reference

A scenario says who does what concurrently, how goblin steers and faults the traffic, and which invariants must hold. Files live in `scenarios/` next to `goblin.toml`. `goblin scenarios` loads and validates all of them; `goblin run <name>` runs `scenarios/<name>.toml`.

```toml
name = "buy_race"                 # required
description = "..."               # optional, shown by `goblin scenarios`
base_url = "http://127.0.0.1:8000"  # optional; overrides [app] base_url
vars = { currency = "usd" }       # optional constant variables
```

## Variables and templates

Strings may contain `{{name}}`. Variables come from:

| Source | Variables |
|---|---|
| Built in | `seed`, `run` (unique per run), and per actor instance: `actor`, `i` (index within the actor), `n` (global index), `token` (random hex), `uuid` (random UUID v4). `token`, `uuid` and `run` are fresh every run, including replays, so the app never sees a replayed request as a duplicate. |
| `vars = {...}` | constants |
| `[[setup]]` | SQL: the columns of the first row returned. HTTP: `capture` JSON pointers. exec: `KEY=VALUE` lines on stdout |
| step `capture` | JSON pointers into that step's response, available to later steps of the same actor instance |

Filters:

- In JSON bodies, a string that is exactly one placeholder can be typed: `"{{qty|int}}"`, `|float`, `|bool`, `|json`.
- In SQL, values are quoted as string literals by default (`{{name}}` → `'o''brien'`). Use `{{id|int}}` for a checked integer or `{{x|raw}}` to paste as-is.

`${VAR}` (environment) is expanded before parsing; `{{var}}` (scenario variables) at run time.

## `[[setup]]` and `[[teardown]]`

Run in order, before the actors and after the invariants. Each hook has exactly one of:

```toml
[[setup]]
sql = "insert into items (name, stock) values ('x', 1) returning id as item_id"

[[setup]]
http = { method = "POST", path = "/admin/items", json = { stock = 1 } }
capture = { item_id = "/id" }

[[setup]]
exec = "./scripts/seed.sh"       # prints ITEM_ID=42 → {{ITEM_ID}}
```

Setup traffic is not steered. Create fresh rows per run (use `{{run}}` in names and keys) so runs don't interfere. Don't use `{{seed}}` for that: replay and shrink re-run the same seed.

## `[[actor]]`

```toml
[[actor]]
name = "buyer"
count = 4                        # concurrent instances

[[actor.step]]
name = "buy"                     # optional label for reports
http = { method = "POST", path = "/buy", json = { item_id = "{{item_id|int}}" }, headers = { X-User = "u{{i}}" } }
capture = { order_id = "/order/id" }
retry = { on = ["timeout", "5xx"], max = 2, backoff_ms = 0 }
timeout_ms = 5000

[[actor.step]]
exec = "curl -s localhost:8000/orders/{{order_id}}"   # exit code 0 = success
```

Steps of one instance run in order; instances run concurrently. `retry.on` accepts `timeout`, `connect`, `error`, `5xx`, `4xx` or an exact status like `409`. Retries are where double-execution bugs hide, so model what your real clients do.

## `[schedule]`

```toml
[schedule]
start_jitter_ms = [0, 30]   # seeded start offset per instance
request_timeout_ms = 10000
timeout_ms = 60000          # whole workload
settle_ms = 0               # wait before invariants (async workers)
```

## `[steer]`

```toml
[steer]
strategy = "auto"        # auto | defer_writes | random | off
gather_ms = 25           # max hold for a lone statement while a competitor may come
stuck_ms = 150           # a released statement slower than this is presumed blocked (lock)
active_window_ms = 0     # >0: also hold while another connection was active this recently
targets = ["postgres"]   # proxies to steer; default: all postgres proxies
```

- **defer_writes**: when reads and writes are both waiting, reads go first. A `COMMIT` counts as a write only if its transaction wrote something. Finds check-then-act races (oversell, double insert, lost update, write skew) quickly.
- **random**: uniform choice among waiting connections at each step. Reaches orders `defer_writes` never tries, such as a write landing between two reads of another transaction.
- **auto** (default): picks per seed, `defer_writes` three times in four, otherwise `random`. `shrink` pins whichever one failed.
- **off**: pass-through; useful as a baseline.

## `[faults]`

```toml
[faults]
latency_ms = [0, 50]            # seeded delay before forwarding a statement, request or tcp chunk
latency_probability = 0.3       # default 1.0 when latency_ms is set
reset_probability = 0.01        # reset the connection (TCP RST) instead of forwarding
lost_commit_probability = 0.2   # postgres: COMMIT (or autocommit write) lands, the app never hears back
targets = ["postgres", "redis"] # default: all proxies
```

### `[[faults.http]]`

Rules for `kind = "http"` proxies, tried in order for each request; the first that fires wins.

```toml
[[faults.http]]
match = "POST /charge"          # "METHOD /path", "/path/*" (any method, prefix) or "*"
action = "drop_response"
probability = 0.5               # default 1
targets = ["payments"]          # default: every http proxy

[[faults.http]]
match = "POST /charge"
action = "delay"
latency_ms = [1200, 1500]       # longer than the app's client timeout
```

| `action` | Reaches the service? | What the app sees |
|---|---|---|
| `error` (`status`, default 503) | no | that status |
| `timeout` (`hang_ms`, default 30000) | no | no answer, then a closed connection |
| `delay` (`latency_ms`) | yes | the real response, late: past its timeout, the work is done but the app gave up |
| `drop_response` | yes | a closed connection instead of the response |
| `duplicate` | yes, twice | one response (at-least-once delivery) |

`delay`, `drop_response` and `duplicate` are the ones that find bugs: the remote side did the work, and the app has to cope without knowing it. Retries without an idempotency key turn them into double charges, double emails, double shipments.

Fault decisions come from their own seeded stream, so adding a fault doesn't change the steering decisions. Each decision draws the same amount of randomness, but which statement receives the n-th decision still depends on arrival order, so fault placement reproduces only as well as the interleaving does.

## `[[invariant]]`

At least one is required. Each has exactly one of `sql` or `responses`.

```toml
[[invariant]]
name = "no_oversell"
description = "optional"
sql = """
select i.id, i.stock, count(o.id) as orders
from items i left join orders o on o.item_id = i.id
where i.id = {{item_id|int}}
group by i.id, i.stock
having count(o.id) > 1 or i.stock < 0
"""                         # any row returned = violation (first 5 rows are reported)

[[invariant]]
name = "one_winner"
responses = { actor = "buyer", step = 0, status = "2xx", max = 1, min = 1 }
```

`status` is `2xx`/`3xx`/`4xx`/`5xx`, `ok` (2xx/3xx or exit 0), `error`, `timeout`, or an exact code.

Good invariants for common bugs:

| Bug | Invariant |
|---|---|
| Oversell | `sold <= stock`, `stock >= 0` |
| Double execution after retry | one row per idempotency key / external id |
| Lost update | final counter equals the number of successful increments (`responses` + SQL) |
| Stranded workflow | no order outside a terminal state after `settle_ms` |
| Ambiguous commit | a client that got an error has no row, or the app reconciles it |

# buggy-shop

A tiny FastAPI shop with two deliberate concurrency bugs, for trying goblin.

| Endpoint | Bug | Scenario |
|---|---|---|
| `POST /buy` | check-then-act: reads stock, then decrements in a separate statement → oversell | `buy_race`, `buy_rush` |
| `POST /buy_safe` | fixed: one atomic `update ... where stock > 0` | `buy_race_safe` |
| `POST /pay` | not idempotent: a lost COMMIT acknowledgement plus a client retry → paid twice | `double_charge` |
| `POST /pay_safe` | fixed: idempotency key checked under an advisory lock | — |

```bash
docker compose up -d --wait        # Postgres 16 on 127.0.0.1:54329
goblin up &                        # proxy 127.0.0.1:15432 → 54329
uv run app.py &                    # app on 127.0.0.1:8077, DATABASE_URL → goblin
goblin doctor

goblin run scenarios/buy_race.toml --runs 50
goblin run scenarios/buy_race_unsteered.toml --runs 50 --keep-going   # baseline: timing luck only
goblin run scenarios/buy_race_safe.toml --runs 50
goblin run scenarios/double_charge.toml --runs 20
goblin run scenarios/buy_rush.toml --runs 20      # then: goblin shrink <run_dir>
```

Stop everything with `docker compose down -v` and Ctrl-C (or `kill %1 %2`).

# buggy-shop

A tiny FastAPI shop with deliberate concurrency and partial-failure bugs, for trying goblin.

| Endpoint | Bug | Scenario |
|---|---|---|
| `POST /buy` | check-then-act: reads stock, then decrements in a separate statement → oversell | `buy_race`, `buy_rush` |
| `POST /buy_safe` | fixed: one atomic `update ... where stock > 0` | `buy_race_safe` |
| `POST /pay` | not idempotent: a lost COMMIT acknowledgement plus a client retry → paid twice | `double_charge` |
| `POST /pay_safe` | fixed: idempotency key checked under an advisory lock | — |
| `POST /checkout` | calls the payment provider and retries on failure with no idempotency key → charged twice when the provider's reply is lost or late | `checkout_retry` |
| `POST /checkout_safe` | fixed: sends an `Idempotency-Key` the provider deduplicates on | `checkout_retry_safe` |

```bash
docker compose up -d --wait        # Postgres 16 on 127.0.0.1:54329
goblin up &                        # postgres proxy :15432 → 54329, http proxy :15480 → 8078
uv run provider.py &               # fake payment provider on 127.0.0.1:8078
uv run app.py &                    # app on 127.0.0.1:8077, database and provider → goblin
goblin doctor

goblin run buy_race --runs 50
goblin run buy_race_unsteered --runs 50 --keep-going   # baseline: timing luck only
goblin run buy_race_safe --runs 50
goblin run double_charge --runs 20
goblin run buy_rush --runs 20      # then: goblin shrink <run_dir>
goblin run checkout_retry --runs 30
goblin run checkout_retry_safe --runs 30
```

Stop everything with `docker compose down -v` and Ctrl-C (or `kill %1 %2 %3`).

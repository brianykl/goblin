# /// script
# requires-python = ">=3.10"
# dependencies = ["fastapi>=0.110", "uvicorn>=0.29", "psycopg[binary]>=3.1"]
# ///
"""A fake payment provider for buggy-shop.

POST /charge records a charge. With an `Idempotency-Key` header, a repeated key returns
the original charge instead of charging again, as real providers (Stripe and others) do.
Charges are written to the provider_charges table so goblin's invariants can count them.
It talks to Postgres directly, not through goblin: it stands in for someone else's system.

Run: uv run provider.py   (port 8078)
"""

import os

import psycopg
import uvicorn
from fastapi import FastAPI, Header
from pydantic import BaseModel

DATABASE_URL = os.environ.get("PROVIDER_DATABASE_URL", "postgresql://shop:shop@127.0.0.1:54329/shop")
PORT = int(os.environ.get("PROVIDER_PORT", "8078"))

app = FastAPI(title="fake payment provider")


class Charge(BaseModel):
    order_key: str
    amount: int


@app.get("/")
def health() -> dict:
    return {"ok": True}


@app.post("/charge")
def charge(req: Charge, idempotency_key: str | None = Header(default=None)) -> dict:
    with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
        if idempotency_key:
            row = conn.execute(
                "insert into provider_charges (order_key, idem_key, amount) values (%s, %s, %s) "
                "on conflict (idem_key) do update set idem_key = excluded.idem_key returning id",
                (req.order_key, idempotency_key, req.amount),
            ).fetchone()
        else:
            row = conn.execute(
                "insert into provider_charges (order_key, amount) values (%s, %s) returning id",
                (req.order_key, req.amount),
            ).fetchone()
    return {"charge_id": row[0]}


if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=PORT, log_level="warning")

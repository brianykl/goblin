# /// script
# requires-python = ">=3.10"
# dependencies = ["fastapi>=0.110", "uvicorn>=0.29", "psycopg[binary,pool]>=3.1"]
# ///
"""buggy-shop: a tiny shop with two classic, deliberate concurrency bugs.

1. POST /buy is check-then-act: it reads stock, then decrements it in a separate
   statement. Two buyers can both read stock=1 and both succeed (an oversell).
   POST /buy_safe does the same thing correctly.

2. POST /pay is not idempotent: if the COMMIT lands but the app never hears back
   (a dropped connection), the client sees a 500, retries, and pays twice.
   POST /pay_safe uses the order key as an idempotency key.

3. POST /checkout calls a payment provider over HTTP and retries when the call fails,
   without an idempotency key. If the provider charged the card but the response was
   lost or slow, the retry charges it again. POST /checkout_safe sends an
   Idempotency-Key so the provider charges once.

Run: uv run app.py   (DATABASE_URL defaults to goblin's proxy on 127.0.0.1:15432,
PROVIDER_URL to goblin's http proxy on 127.0.0.1:15480)
"""

import json
import os
import urllib.error
import urllib.request

import psycopg
import uvicorn
from fastapi import FastAPI, HTTPException
from psycopg_pool import ConnectionPool
from pydantic import BaseModel

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://shop:shop@127.0.0.1:15432/shop?sslmode=disable")
PORT = int(os.environ.get("PORT", "8077"))
PROVIDER_URL = os.environ.get("PROVIDER_URL", "http://127.0.0.1:15480")

pool = ConnectionPool(DATABASE_URL, min_size=2, max_size=20, open=False, check=ConnectionPool.check_connection)
app = FastAPI(title="buggy-shop")


@app.on_event("startup")
def _open_pool() -> None:
    pool.open(wait=False)


class Buy(BaseModel):
    item_id: int
    buyer: str


class Pay(BaseModel):
    order_key: str
    amount: int


@app.get("/")
def health() -> dict:
    return {"ok": True}


@app.post("/buy")
def buy(req: Buy) -> dict:
    # BUG: check-then-act across two statements with nothing stopping a second buyer
    # from reading the same stock in between.
    with pool.connection() as conn:
        conn.autocommit = True
        row = conn.execute("select stock from items where id = %s", (req.item_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "no such item")
        if row[0] < 1:
            raise HTTPException(409, "sold out")
        conn.execute("update items set stock = stock - 1 where id = %s", (req.item_id,))
        conn.execute("insert into orders (item_id, buyer) values (%s, %s)", (req.item_id, req.buyer))
    return {"ok": True}


@app.post("/buy_safe")
def buy_safe(req: Buy) -> dict:
    with pool.connection() as conn:
        with conn.transaction():
            row = conn.execute(
                "update items set stock = stock - 1 where id = %s and stock > 0 returning id", (req.item_id,)
            ).fetchone()
            if row is None:
                raise HTTPException(409, "sold out")
            conn.execute("insert into orders (item_id, buyer) values (%s, %s)", (req.item_id, req.buyer))
    return {"ok": True}


@app.post("/pay")
def pay(req: Pay) -> dict:
    # BUG: no idempotency. If the commit's acknowledgement is lost, the client retries
    # and a second payment row is written.
    try:
        with pool.connection() as conn:
            with conn.transaction():
                conn.execute("insert into payments (order_key, amount) values (%s, %s)", (req.order_key, req.amount))
    except psycopg.OperationalError as e:
        raise HTTPException(500, f"database error: {e}") from e
    return {"ok": True}


@app.post("/pay_safe")
def pay_safe(req: Pay) -> dict:
    try:
        with pool.connection() as conn:
            with conn.transaction():
                conn.execute("select pg_advisory_xact_lock(hashtext(%s))", (req.order_key,))
                done = conn.execute("select 1 from payments where order_key = %s", (req.order_key,)).fetchone()
                if done is None:
                    conn.execute(
                        "insert into payments (order_key, amount) values (%s, %s)", (req.order_key, req.amount)
                    )
    except psycopg.OperationalError as e:
        raise HTTPException(500, f"database error: {e}") from e
    return {"ok": True}


class Checkout(BaseModel):
    order_key: str
    amount: int


def call_provider(body: dict, headers: dict, attempts: int = 3) -> dict:
    """POST /charge with a 1 s timeout, retrying on errors and timeouts."""
    data = json.dumps(body).encode()
    last: Exception | None = None
    for _ in range(attempts):
        req = urllib.request.Request(
            f"{PROVIDER_URL}/charge", data=data, method="POST", headers={"content-type": "application/json", **headers}
        )
        try:
            with urllib.request.urlopen(req, timeout=1.0) as resp:
                return json.loads(resp.read())
        except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
            last = e  # BUG in /checkout: the charge may have gone through anyway
    raise HTTPException(502, f"payment provider failed: {last}")


@app.post("/checkout")
def checkout(req: Checkout) -> dict:
    return call_provider({"order_key": req.order_key, "amount": req.amount}, {})


@app.post("/checkout_safe")
def checkout_safe(req: Checkout) -> dict:
    # Same retries, but the provider can recognise them.
    return call_provider({"order_key": req.order_key, "amount": req.amount}, {"Idempotency-Key": req.order_key})


if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=PORT, log_level="warning")

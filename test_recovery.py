"""Fault injection against the actual FastAPI app with an isolated SQLite DB."""
import asyncio
import os
import secrets
import sqlite3
import sys
import tempfile
from collections import Counter
from contextlib import closing
from unittest.mock import patch

import httpx


async def exercise(db):
    import simulate
    from main import app

    backend = httpx.ASGITransport(app=app)
    faults = set()
    first_event = None
    original = httpx.AsyncClient.__init__

    async def send(req):
        nonlocal first_event
        path = req.url.path
        if path.endswith("/payments/webhook"):
            event = (req.content, req.headers["X-Signature"])
            if first_event is None:
                first_event = event
                faults.add("payment-before")
                raise httpx.ReadError("before submission", request=req)
            assert event == first_event, "Payment changed between attempts"

        response = await backend.handle_async_request(req)
        await response.aread()
        if req.method == "POST" and response.is_success:
            point = path.rsplit("/", 1)[-1]
            if point == "status":
                point = response.json()["status"]
            if point in ("orders", "webhook", "ACCEPTED", "READY", "accept",
                         "PICKED_UP", "DELIVERED") and point not in faults:
                faults.add(point)
                raise httpx.ReadError("after commit", request=req)
        return response

    def local_client(self, *args, **kwargs):
        kwargs.update(transport=httpx.MockTransport(send), base_url="http://test")
        original(self, *args, **kwargs)

    async with app.router.lifespan_context(app):
        with patch.object(httpx.AsyncClient, "__init__", local_client):
            await simulate.simulate(1)
    assert faults == {"payment-before", "orders", "webhook", "ACCEPTED",
                      "READY", "accept", "PICKED_UP", "DELIVERED"}
    with closing(sqlite3.connect(db)) as c:
        assert c.execute("SELECT status, paid FROM orders").fetchall() == [("DELIVERED", 1)]
        assert c.execute("SELECT count(*) FROM payments").fetchone()[0] == 1
        assert c.execute("SELECT count(*) FROM offers WHERE state='WON'").fetchone()[0] == 1

    for code in (401, 409, 422):
        def reject(req):
            return httpx.Response(code, json={"error": {"message": "Rejected"}})

        async with httpx.AsyncClient(transport=httpx.MockTransport(reject),
                                     base_url="http://test") as client:
            stats = Counter()
            try:
                await simulate.resilient(client, "payments/webhook", stats=stats,
                                         **simulate.signed("test"))
            except simulate.ResponseError as exc:
                assert exc.response.status_code == code and not stats
            else:
                raise AssertionError("Definitive failure was swallowed")


if __name__ == "__main__":
    if not __debug__:
        sys.exit("Run without -O")
    with tempfile.TemporaryDirectory() as folder:
        db = os.path.join(folder, "faults.db")
        os.environ.update(DB_PATH=db, ENABLE_EVAL="true",
                          WEBHOOK_SECRET=secrets.token_hex(32),
                          JWT_SECRET=secrets.token_hex(32))
        asyncio.run(exercise(db))
    print("PASS lost responses, identical payment retry, single payment and winner, rejection checks")

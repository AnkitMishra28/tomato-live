"""Default: isolated tests. --live: two synthetic deliveries at BASE_URL."""
import asyncio
import os
import secrets
import sys
import tempfile
import time
from uuid import uuid4
from unittest.mock import patch

import httpx
from simulate import call, signed, headers


async def exercise(c, live=False):
    lat = 10 + secrets.randbelow(1700) / 100
    lng = 74 + secrets.randbelow(700) / 100
    center = dict(lat=lat, lng=lng)
    actors = await call(c, "eval/actors", body=dict(
        riders=1, customers=2, restaurants=2, near=center, rider_capacity=2))
    r = actors["riders"][0]
    shop, other = actors["restaurants"]
    customers = actors["customers"]
    path = "riders/" + r["id"]

    async def transition(oid, actor, status):
        return await call(c, f"orders/{oid}/status", actor, dict(status=status))

    async def ready(offset, customer, restaurant=shop):
        result = await call(c, "orders", customer, dict(
            restaurant_id=restaurant["id"], total=250,
            delivery_location=dict(lat=lat + offset, lng=lng)),
            headers={"Idempotency-Key": uuid4().hex})
        oid = result["id"]
        await call(c, "payments/webhook", **signed(oid))
        await transition(oid, restaurant, "ACCEPTED")
        await transition(oid, restaurant, "READY")
        return oid

    async def take(oid):
        if not live:
            with transaction() as db:
                dispatch(db, oid)
        for _ in range(25):
            offers = (await call(c, path + "/offers", r))["offers"]
            for offer in offers:
                if offer["order_id"] == oid:
                    return await call(c, path + "/offers/" + offer["offer_id"] + "/accept", r, {})
            await asyncio.sleep(0.3)
        raise AssertionError("No matching offer at the test pickup")

    async def routes():
        return (await call(c, path + "/routes", r))["routes"]

    if not live:
        from store import transaction, dispatch, due_jobs

    far = await ready(0.008, customers[0])
    near = await ready(0.004, customers[1])
    await take(far)
    await take(near)
    pairs = await routes()
    assert len(pairs) == 1
    assert [s["order_id"] for s in pairs[0]["stops"]] == [near, far]
    await call(c, path + "/routes", customers[0], expected=[403])
    snapshot = await call(c, "orders/" + far, customers[0])
    assert near not in str(snapshot) and snapshot["eta_seconds"] > 0
    for oid in (near, far):
        await transition(oid, r, "PICKED_UP")
    await transition(near, r, "DELIVERED")
    assert not await routes()
    await transition(far, r, "DELIVERED")
    print("PASS shared pickup, ordered stops, customer isolation and two deliveries")
    if live:
        return

    for offset in (-0.004, 0.03, 0.006):
        first = await ready(0.004, customers[0])
        second = await ready(offset, customers[1])
        await take(first)
        await take(second)
        assert bool(await routes()) == (offset == 0.006)
        await transition(first, shop, "CANCELLED")
        assert not await routes()
        await transition(second, shop, "CANCELLED")

    first = await ready(0.004, customers[0])
    second = await ready(0.006, customers[1])
    for oid in (first, second):
        await take(oid)
    for oid in (first, second):
        await transition(oid, r, "PICKED_UP")
    await call(c, path + "/location", r, dict(lat=lat + 0.006, lng=lng))
    via = await call(c, "orders/" + second, customers[1])
    assert via["eta_seconds"] > 70
    await transition(first, r, "DELIVERED")
    direct = await call(c, "orders/" + second, customers[1])
    assert direct["eta_seconds"] == 1
    await transition(second, r, "DELIVERED")

    ids = [await ready(0.003, customers[0], restaurant)
           for restaurant in (shop, other, shop, shop)]
    with transaction() as db:
        now = time.time()
        for i, oid in enumerate(ids):
            db.execute("UPDATE jobs SET due=? WHERE oid=?", (now - 10 + i, oid))
            db.execute("UPDATE orders SET changed=? WHERE id=?", (now - 20 - i, oid))
        assert due_jobs(db, now - 8) == ids[:3]
        queue = due_jobs(db, now)
        assert queue == [ids[3], ids[1], ids[2], ids[0]]
        for oid in queue:
            dispatch(db, oid)
        reserved = {row[0] for row in db.execute("SELECT oid FROM offers WHERE state='OPEN'")}
        assert reserved == set(queue[:2])
    print("PASS detour and distance limits, cancellation, surge priority and reservations")

    for _ in range(119):  # One earlier location update in this window.
        await call(c, path + "/location", r, center)
    res = await c.post("/api/" + path + "/location", headers=headers(r), json=center)
    assert res.status_code == 429 and 1 <= int(res.headers["Retry-After"]) <= 60
    assert res.json()["error"]["code"] == 429
    from collections import OrderedDict
    from fastapi import HTTPException
    from main import throttle

    # (4.1 + 60) - 60 rounds below 4.1. Test both expiry paths in isolation.
    with patch("main.limits", OrderedDict()), patch("main.time.monotonic", return_value=4.1) as clock:
        throttle("single", 1)
        throttle("multiple", 2)
        clock.return_value = 5.1
        throttle("multiple", 2)
        clock.return_value = 64.099
        for key, limit in (("single", 1), ("multiple", 2)):
            try:
                throttle(key, limit)
            except HTTPException as exc:
                assert exc.status_code == 429 and exc.headers["Retry-After"] == "1"
            else:
                raise AssertionError("Request allowed before the deadline")
        clock.return_value = 4.1 + 60
        throttle("single", 1)
        throttle("multiple", 2)
    print("PASS rate limit, Retry-After and window expiry")


async def run():
    if sys.argv[1:] == ["--live"]:
        url = os.environ["BASE_URL"]
        if not url.startswith("https://"):
            raise ValueError("Expected HTTPS BASE_URL")
        async with httpx.AsyncClient(base_url=url, timeout=15) as c:
            await exercise(c, True)
        return
    if sys.argv[1:]:
        raise SystemExit("Use no arguments or --live")
    with tempfile.TemporaryDirectory() as folder:
        os.environ.update(DB_PATH=os.path.join(folder, "bonus.db"), ENABLE_EVAL="true",
                          JWT_SECRET=secrets.token_hex(32), WEBHOOK_SECRET=secrets.token_hex(32))
        import main
        # No background worker here. Drive each queue step deterministically.
        main.init()
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app),
                                         base_url="http://local") as c:
                await exercise(c)
        finally:
            main.close_idle()


if __name__ == "__main__":
    if not __debug__:
        sys.exit("Run without -O")
    asyncio.run(run())

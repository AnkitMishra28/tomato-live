"""Run against an isolated, empty evaluation deployment."""

import asyncio, json, hmac, os, time, sys, math
from uuid import uuid4
import httpx

base = os.getenv("BASE_URL", "http://127.0.0.1:8000")
near = {"lat": 19.07, "lng": 72.88}


def signed(oid, amount=250, t=None):
    raw = json.dumps(
        dict(
            id=uuid4().hex,
            type="payment.succeeded",
            data=dict(order_id=oid, amount=amount),
        )
    ).encode()
    t = str(t or int(time.time()))
    mac = hmac.digest(
        os.environ["WEBHOOK_SECRET"].encode(), t.encode() + b"." + raw, "sha256"
    ).hex()
    return dict(
        content=raw,
        headers={"Content-Type": "application/json", "X-Signature": f"t={t},v1={mac}"},
    )


def headers(a):
    return {"Authorization": "Bearer " + a["token"]} if a else {}


async def call(c, path, a=None, body=None, expected=(200, 201), **kw):
    h = {**headers(a), **kw.pop("headers", {})}
    r = await c.request(
        "GET" if body is None and "content" not in kw else "POST",
        "/api/" + path,
        json=body,
        headers=h,
        **kw,
    )
    assert r.status_code in expected, (path, r.status_code, r.text[:300])
    return r.json()


async def simulate(n):
    start = time.monotonic()
    async with httpx.AsyncClient(
        base_url=base,
        trust_env=False,
        timeout=30,
        limits=httpx.Limits(max_connections=40, max_keepalive_connections=40),
    ) as c:
        actors = await call(
            c,
            "eval/actors",
            body=dict(
                riders=100, restaurants=5, customers=10, near=near, rider_capacity=2
            ),
        )
        done = set()
        owners = {}
        created = set()
        pings = 0

        async def create(i):
            customer = actors["customers"][i % 10]
            restaurant = actors["restaurants"][i % 5]
            o = await call(
                c,
                "orders",
                customer,
                dict(
                    restaurant_id=restaurant["id"],
                    total=250,
                    delivery_location=dict(lat=19.08, lng=72.89),
                ),
                headers={"Idempotency-Key": uuid4().hex},
            )
            oid = o["id"]
            created.add(oid)
            await call(c, "payments/webhook", **signed(oid))
            for s in ("ACCEPTED", "READY"):
                await call(c, f"orders/{oid}/status", restaurant, dict(status=s))

        async def drive(i, r):
            nonlocal pings
            route = "riders/" + r["id"]
            active = set()
            tick = 0

            async def move():
                nonlocal pings, tick
                while len(done) < n:
                    angle = i + tick / 4
                    await call(
                        c,
                        route + "/location",
                        r,
                        dict(
                            lat=near["lat"] + 0.006 * math.cos(angle),
                            lng=near["lng"] + 0.006 * math.sin(angle),
                        ),
                    )
                    pings += 1
                    tick += 1
                    await asyncio.sleep(5)

            async def deliver(oid):
                await call(c, f"orders/{oid}/status", r, dict(status="PICKED_UP"))
                await asyncio.sleep(5)
                await call(c, f"orders/{oid}/status", r, dict(status="DELIVERED"))
                active.remove(oid)
                done.add(oid)

            async with asyncio.TaskGroup() as group:
                moving = group.create_task(move())
                while len(done) < n:
                    for f in (await call(c, route + "/offers", r))["offers"]:
                        oid = f["order_id"]
                        if oid not in created:
                            continue
                        a = await call(
                            c, route + "/offers/" + f["offer_id"] + "/accept", r, {}
                        )
                        assert a["rider_id"] == r["id"] and oid not in owners
                        owners[oid] = i
                        active.add(oid)
                        assert len(active) <= r["capacity"]
                        group.create_task(deliver(oid))
                    await asyncio.sleep(0.6)
                moving.cancel()

        async with asyncio.timeout(120):
            await asyncio.gather(
                *(drive(i, r) for i, r in enumerate(actors["riders"])),
                *(create(i) for i in range(n)),
            )
        assert created == done == set(owners)
        print(
            f"{len(done)} delivered, 100 riders, {pings} pings, no duplicate winners or observed overloads, {time.monotonic()-start:.2f}s"
        )


if __name__ == "__main__":
    asyncio.run(simulate(int(sys.argv[1]) if len(sys.argv) > 1 else 200))

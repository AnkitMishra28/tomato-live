"""Run against an isolated, empty evaluation deployment."""

import asyncio, json, hmac, os, time, sys, math
from uuid import uuid4
from collections import Counter
import random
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


class ResponseError(RuntimeError):
    def __init__(self, path, response):
        self.response = response
        super().__init__(f"{path} returned {response.status_code}: {response.text[:200]}")


async def resilient(c, path, actor=None, body=None, *, stats, check_state=None, **kw):
    """Only used for reads, replaceable pings, keyed creates and checked writes."""
    for attempt in range(4):
        conflict = None
        try:
            return await call(c, path, actor, body, **kw)
        except ResponseError as exc:
            code = exc.response.status_code
            if code == 409 and check_state and attempt:
                conflict = exc
            elif code not in (502, 503, 504):
                raise
            stats[str(code)] += 1
        except (httpx.NetworkError, httpx.RemoteProtocolError, httpx.TimeoutException) as exc:
            stats[type(exc).__name__] += 1

        # A lost response can follow a committed write. Confirm it via the
        # owning customer's authenticated order view before sending again.
        if check_state:
            confirmed = await check_state()
            if confirmed is not None:
                stats["confirmed"] += 1
                return confirmed
        if conflict:
            raise conflict
        if attempt == 3:
            raise RuntimeError(f"Cannot verify {path} after 4 attempts: {dict(stats)}")
        stats["retries"] += 1
        await asyncio.sleep(random.uniform(0.1, 0.25) * 2**attempt)


async def call(c, path, a=None, body=None, expected=(200, 201), **kw):
    h = {**headers(a), **kw.pop("headers", {})}
    r = await c.request(
        "GET" if body is None and "content" not in kw else "POST",
        "/api/" + path,
        json=body,
        headers=h,
        **kw,
    )
    if r.status_code not in expected:
        raise ResponseError(path, r)
    return r.json()


async def simulate(n):
    start = time.monotonic()
    # Keep test traffic apart from abandoned jobs at other pickup points.
    center = dict(lat=float(os.getenv("SIM_LAT", near["lat"])),
                  lng=float(os.getenv("SIM_LNG", near["lng"])))
    # Polling and creating orders must not starve acceptance or location pings.
    class BoundedClient(httpx.AsyncClient):
        async def request(self, method, url, **kwargs):
            # Queue before entering HTTPX, so hundreds of waiting requests
            # do not contend for its connection pool on every response.
            async with self.slots:
                return await super().request(method, url, **kwargs)

    def client(size):
        pool = BoundedClient(
            base_url=base, trust_env=False, timeout=30,
            limits=httpx.Limits(max_connections=size, max_keepalive_connections=size, keepalive_expiry=4),
        )

        pool.slots = asyncio.Semaphore(size)
        return pool

    async with client(28) as c, client(18) as polls, client(32) as actions:
        actors = await call(
            c,
            "eval/actors",
            body=dict(
                riders=100, restaurants=5, customers=10, near=center, rider_capacity=2
            ),
        )
        stats = Counter()
        customers = {}

        async def send(client, path, actor=None, body=None, **kw):
            return await resilient(client, path, actor, body, stats=stats, **kw)

        def confirm(oid, **fields):
            async def check_state():
                data = await send(c, "orders/" + oid, customers[oid])
                if data["id"] == oid and all(data[k] == v for k, v in fields.items()):
                    return data
                return None
            return check_state

        async def transition(client, oid, actor, status):
            result = await send(client, f"orders/{oid}/status", actor, dict(status=status),
                                check_state=confirm(oid, status=status))
            if result["id"] != oid or result["status"] != status:
                raise RuntimeError(f"Unexpected response for {oid} -> {status}")

        done = set()
        owners = {}
        created = set()
        pings = 0
        stale = 0
        # Leave connection pool room for pings, offers and deliveries during a burst.
        slots = asyncio.Semaphore(28)

        async def submit(i):
            async with slots:
                await create(i)

        def report():
            print(f"{time.monotonic()-start:.1f}s | created {len(created)}/{n} | "
                  f"assigned {len(owners)} | delivered {len(done)} | "
                  f"stale offers {stale} | pings {pings} | network {dict(stats)}", flush=True)

        async def progress():
            while len(done) < n:
                await asyncio.sleep(5)
                report()

        async def create(i):
            customer = actors["customers"][i % 10]
            restaurant = actors["restaurants"][i % 5]
            o = await send(
                c,
                "orders",
                customer,
                dict(
                    restaurant_id=restaurant["id"],
                    total=250,
                    delivery_location=dict(lat=center["lat"] + 0.01, lng=center["lng"] + 0.01),
                ),
                headers={"Idempotency-Key": uuid4().hex},
            )
            oid = o["id"]
            if oid in created:
                raise RuntimeError("Distinct creation keys returned the same order")
            customers[oid] = customer
            created.add(oid)
            # Construct once. Every retry carries identical signed bytes and event ID.
            await send(c, "payments/webhook", check_state=confirm(oid, paid=True, total=250),
                       **signed(oid))
            for s in ("ACCEPTED", "READY"):
                await transition(c, oid, restaurant, s)

        async def drive(i, r):
            nonlocal pings, stale
            route = "riders/" + r["id"]
            active = set()
            tick = 0
            changes = asyncio.Lock()

            async def move():
                nonlocal pings, tick
                due = time.monotonic()
                while len(done) < n:
                    angle = i + tick / 4
                    await send(
                        actions,
                        route + "/location",
                        r,
                        dict(
                            lat=center["lat"] + 0.006 * math.cos(angle),
                            lng=center["lng"] + 0.006 * math.sin(angle),
                        ),
                    )
                    pings += 1
                    tick += 1
                    due += 5
                    if due < time.monotonic():
                        due = time.monotonic() + 5
                    await asyncio.sleep(max(0, due - time.monotonic()))

            async def deliver(oid):
                await transition(actions, oid, r, "PICKED_UP")
                await asyncio.sleep(5)
                # Preserve local response order for the rider capacity assertion.
                async with changes:
                    await transition(actions, oid, r, "DELIVERED")
                    active.remove(oid)
                    done.add(oid)

            async with asyncio.TaskGroup() as group:
                moving = group.create_task(move())
                await asyncio.sleep(i * 0.015)
                while len(done) < n:
                    if len(active) >= r["capacity"]:
                        await asyncio.sleep(0.25)
                        continue
                    for f in (await send(polls, route + "/offers", r))["offers"]:
                        oid = f["order_id"]
                        if oid not in created:
                            continue
                        # Only this specific conflict permits waiting for a new offer.
                        path = route + "/offers/" + f["offer_id"] + "/accept"
                        async with changes:
                            try:
                                a = await send(actions, path, r, {},
                                               check_state=confirm(oid, rider_id=r["id"]))
                            except ResponseError as exc:
                                if (exc.response.status_code == 409 and
                                    exc.response.json().get("error", {}).get("message")
                                    == "Offer expired or closed"):
                                    stale += 1
                                    continue
                                raise
                            if a["id"] != oid or a["rider_id"] != r["id"] or oid in owners:
                                raise RuntimeError(f"Conflicting assignment for {oid}")
                            owners[oid] = i
                            active.add(oid)
                            if len(active) > r["capacity"]:
                                raise RuntimeError("Rider exceeded capacity")
                            group.create_task(deliver(oid))
                    await asyncio.sleep(1.25)
                moving.cancel()

        try:
            # Join or cancel every task before leaving the HTTP client context.
            async with asyncio.timeout_at(asyncio.get_running_loop().time()
                                          + 120 - (time.monotonic() - start)):
                async with asyncio.TaskGroup() as tasks:
                    monitor = tasks.create_task(progress())
                    for i, r in enumerate(actors["riders"]):
                        tasks.create_task(drive(i, r))
                    for i in range(n):
                        tasks.create_task(submit(i))
                    while len(done) < n:
                        await asyncio.sleep(0.1)
                    monitor.cancel()
        except TimeoutError:
            report()
            raise SystemExit("FAIL: 120-second deadline reached")
        if len(done) != n or created != done or done != set(owners):
            raise RuntimeError("Order sets do not match")
        report()
        print(
            f"{len(done)} delivered, 100 riders, {pings} pings, no duplicate winners or observed overloads, {time.monotonic()-start:.2f}s"
        )


if __name__ == "__main__":
    asyncio.run(simulate(int(sys.argv[1]) if len(sys.argv) > 1 else 200))

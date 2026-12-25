"""Run actual HTTP integration tests on a temporary database shared by two processes."""

import multiprocessing, tempfile, asyncio, time, os, secrets, sqlite3, json, socket
from contextlib import closing, contextmanager
from threading import Thread
from simulate import call, signed, near, headers, httpx


async def test(urls):
    async with httpx.AsyncClient(
        base_url=urls[0], trust_env=False
    ) as c, httpx.AsyncClient(base_url=urls[1], trust_env=False) as b:
        for client in (c, b):
            for i in range(100):
                try:
                    if (await client.get("/health")).status_code == 200:
                        break
                except httpx.ConnectError:
                    pass
                await asyncio.sleep(0.1)
            assert (await client.get("/docs")).status_code == 200
            assert (await client.get("/openapi.json")).status_code == 200
        actors = await call(
            c,
            "eval/actors",
            body=dict(
                riders=3, customers=2, restaurants=1, near=near, rider_capacity=1
            ),
        )
        r, s, z = actors["riders"]
        customer, other = actors["customers"]
        shop = actors["restaurants"][0]

        def route(a):
            return "riders/" + a["id"]

        for i, a in enumerate([r, s, z]):
            await call(
                c,
                route(a) + "/location",
                a,
                dict(lat=near["lat"] + 0.001 * i, lng=near["lng"]),
            )

        def sql(stmt, *args):
            with closing(sqlite3.connect(os.environ["DB_PATH"])) as db, db:
                db.execute(stmt, args)

        sql("UPDATE actors SET seen=? WHERE id=?", time.time() - 61, s["id"])
        await call(c, route(r) + "/offers", s, expected=[403])
        await call(c, route(r) + "/offers", expected=[401])
        await call(c, route(r) + "/location", r, dict(lat=91, lng=1), expected=[422])

        async def create(i, key="one", amount=250, code=201):
            return await call(
                [c, b][i % 2],
                "orders",
                customer,
                dict(
                    restaurant_id=shop["id"],
                    total=amount,
                    delivery_location=dict(lat=19.08, lng=72.88),
                ),
                headers={"Idempotency-Key": key},
                expected=[code],
            )

        ids = {o["id"] for o in await asyncio.gather(*(create(i) for i in range(12)))}
        assert len(ids) == 1
        oid = ids.pop()
        await create(0, amount=251, code=409)
        path = "orders/" + oid
        await call(c, path, other, expected=[403])
        await call(c, path + "/track", other, expected=[403])

        async def status(o, a, s, code=200):
            return await call(
                c, "orders/" + o + "/status", a, dict(status=s), expected=[code]
            )

        await status(oid, shop, "ACCEPTED", 409)
        await status(oid, shop, "READY", 409)

        async def pay(payload, code):
            await call(c, "payments/webhook", expected=[code], **payload)

        bad = signed(oid)
        bad["content"] += b" "
        await pay(bad, 401)
        await pay(signed(oid, t=int(time.time()) - 400), 401)
        await pay(signed(oid, 251), 422)
        good = signed(oid)
        await pay(good, 200)
        await pay(good, 409)
        await status(oid, shop, "ACCEPTED")
        await status(oid, shop, "READY")

        async def wait(a):
            for _ in range(50):
                offers = (await call(c, route(a) + "/offers", a))["offers"]
                if offers:
                    return offers[0]["offer_id"]
                await asyncio.sleep(0.1)
            raise AssertionError("missing offer")

        def accept(a, f):
            return route(a) + "/offers/" + f + "/accept"

        from main import token

        admin = dict(token=token("test-operator", "admin"))
        late = dict(question="Why is my order delayed?", order_id=oid)
        f = await wait(r)
        reply = await call(c, "support/ask", customer, late)
        assert reply["order"]["dispatch"] == dict(active_offer=True, expired_offers=0)
        assert reply["delay_reason"] == "awaiting_dispatch"
        assert f not in reply["answer"] and r["id"] not in reply["answer"]
        await call(c, "admin/delays", customer, expected=[403])
        sql("UPDATE offers SET expires=? WHERE id=?", time.time() - 1, f)
        await call(c, accept(r, f), r, {}, expected=[409])
        sql("UPDATE jobs SET due=0 WHERE oid=?", oid)
        g = await wait(z)
        reply = await call(c, "support/ask", customer, late)
        assert "expired without acceptance: 1" in reply["answer"]
        report = await call(c, "admin/delays", admin)
        row = next(item for item in report if item["order_id"] == oid)
        assert row["checkpoint_age_seconds"] >= 0
        assert row["dispatch"] == dict(active_offer=True, expired_offers=1)
        assert row["dispatch"] == reply["order"]["dispatch"]
        assert not (await call(c, route(s) + "/offers", s))["offers"]

        async def race(a, fs):
            results = await asyncio.gather(
                *(
                    [b, c][i % 2].post("/api/" + accept(a, k), headers=headers(a))
                    for i, k in enumerate(fs)
                )
            )
            codes = [p.status_code for p in results]
            assert codes.count(200) == 1 and codes.count(409) == len(fs) - 1, codes

        await race(z, [g] * 16)
        async with c.stream(
            "GET", "/api/" + path + "/track", headers=headers(customer)
        ) as res:
            lines = res.aiter_lines()

            async def event():
                async for line in lines:
                    if line.startswith("data: "):
                        return json.loads(line[6:])

            first = await event()
            assert first["status"] == "READY"
            await status(oid, z, "PICKED_UP")
            await call(b, route(z) + "/location", z, dict(lat=19.079, lng=72.88))
            second = await event()
            if second["location"] == first["location"]:
                second = await event()
            assert (
                second["eta_seconds"] < first["eta_seconds"]
                and second["status"] == "PICKED_UP"
            )
        for q in ("where is my order?", "why is it late?"):
            body = dict(question=q, order_id=oid)
            await call(c, "support/ask", other, body, expected=[403])
            reply = await call(c, "support/ask", customer, body)
            assert "PICKED_UP" in reply["answer"]
            if q.startswith("why"):
                assert reply["delay_reason"] == "in_transit"
        sql("UPDATE actors SET seen=? WHERE id=?", time.time() - 61, z["id"])
        reply = await call(c, "support/ask", customer, late)
        assert reply["delay_reason"] == "rider_signal_lost"
        assert "60 seconds" in reply["answer"]
        assert reply["order"]["eta_seconds"] is None and reply["order"]["location"] is None
        await call(c, route(z) + "/location", z, dict(lat=19.079, lng=72.88))
        await status(oid, z, "DELIVERED")
        await status(oid, shop, "CANCELLED", 409)
        # Force two outstanding offers for the final slot, bypassing normal reservations.
        fs = []
        for key in ("two", "three"):
            o = (await create(0, key))["id"]
            await pay(signed(o), 200)
            await status(o, shop, "ACCEPTED")
            with closing(sqlite3.connect(os.environ["DB_PATH"])) as db, db:
                db.execute("UPDATE orders SET status='READY' WHERE id=?", (o,))
                db.execute(
                    "INSERT INTO offers VALUES(?,?,?,?,'OPEN')",
                    (key, o, r["id"], time.time() + 30),
                )
            fs.append(key)
        await race(r, fs)
        o = (await create(0, "cancel"))["id"]
        await status(o, customer, "CANCELLED")
        await pay(signed(o), 409)


def serve(port, stop):
    import uvicorn

    server = uvicorn.Server(uvicorn.Config("main:app", port=port, log_level="warning"))

    def request_shutdown():
        stop.wait()
        server.should_exit = True

    Thread(target=request_shutdown, daemon=True).start()
    server.run()
    if not server.started:
        raise RuntimeError("Test server failed to start")


@contextmanager
def test_directory():
    tmp = tempfile.TemporaryDirectory()
    try:
        yield tmp.name
    finally:
        # Only retry transient Windows sharing violations, never suppress failures.
        for attempt in range(8):
            try:
                tmp.cleanup()
                break
            except PermissionError as exc:
                if getattr(exc, "winerror", None) != 32 or attempt == 7:
                    raise
                time.sleep(min(0.05 * 2**attempt, 0.5))


if __name__ == "__main__":
    with test_directory() as d:
        os.environ.update(
            DB_PATH=d + "/test.db",
            ENABLE_EVAL="true",
            JWT_SECRET=secrets.token_hex(32),
            WEBHOOK_SECRET=secrets.token_hex(32),
        )
        from store import init

        init()
        ctx = multiprocessing.get_context("spawn")
        stop = ctx.Event()
        servers = []
        urls = []
        try:
            for _ in range(2):
                with socket.socket() as sock:
                    sock.bind(("127.0.0.1", 0))
                    port = sock.getsockname()[1]
                urls.append("http://127.0.0.1:" + str(port))
                process = ctx.Process(target=serve, args=(port, stop))
                process.start()
                servers.append(process)
            asyncio.run(test(urls))
        finally:
            stop.set()
            failed = []
            for process in servers:
                process.join(10)
                if process.is_alive():
                    process.kill()
                    process.join()
                    failed.append("shutdown timed out")
                elif process.exitcode:
                    failed.append(f"exit code {process.exitcode}")
                process.close()
        if failed:
            raise RuntimeError(f"Test server failure: {failed}")
    print(
        "PASS auth, validation, idempotency, payments, transitions, nearest/offline, expiry, two-process races, live SSE/ETA, support, cancellation, cleanup"
    )

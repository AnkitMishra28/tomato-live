"""End-to-end deployment check. Use synthetic data only."""

import asyncio, secrets
from simulate import base, call, signed, headers, httpx, uuid4, json


async def main():
    # Choose a fresh synthetic pickup for each run. Old READY jobs survive
    # restarts, and riders from earlier tests may still have open offers.
    lat = round(8 + secrets.randbelow(150) * 0.12, 4)
    lng = round(74 + secrets.randbelow(90) * 0.12, 4)
    near = dict(lat=lat, lng=lng)
    second = dict(lat=lat + 0.001, lng=lng)
    print(f"Smoke pickup {lat}, {lng}", flush=True)
    async with httpx.AsyncClient(base_url=base, trust_env=False, timeout=15) as c:
        for path in ("/health", "/docs", "/openapi.json"):
            assert (await c.get(path)).status_code == 200
        group = await call(
            c,
            "eval/actors",
            body=dict(
                near=near, riders=2, restaurants=1, customers=1, rider_capacity=2
            ),
        )
        a, b = group["riders"]
        user = group["customers"][0]
        shop = group["restaurants"][0]

        def path(r):
            return "riders/" + r["id"]

        await call(c, path(b) + "/location", b, second)
        o = await call(
            c,
            "orders",
            user,
            dict(
                restaurant_id=shop["id"],
                total=250,
                delivery_location=dict(lat=lat + 0.02, lng=lng),
            ),
            headers={"Idempotency-Key": uuid4().hex},
        )
        oid = o["id"]
        route = "orders/" + oid
        await call(c, "payments/webhook", **signed(oid))

        async def advance(a, status):
            return await call(c, route + "/status", a, dict(status=status))

        await advance(shop, "ACCEPTED")
        await advance(shop, "READY")

        async def offered(r):
            for i in range(30):
                for offer in (await call(c, path(r) + "/offers", r))["offers"]:
                    if offer["order_id"] == oid:
                        return path(r) + "/offers/" + offer["offer_id"] + "/accept"
                await asyncio.sleep(0.3)
            order = await call(c, route, user)
            diagnostics = []
            for name, actor in (("A", a), ("B", b)):
                inbox = (await call(c, path(actor) + "/offers", actor))["offers"]
                matches = sum(item["order_id"] == oid for item in inbox)
                diagnostics.append(f"{name}: matching={matches}, unrelated={len(inbox)-matches}")
            expected = "A" if r is a else "B"
            raise AssertionError(
                f"No offer for {expected}, order={oid}, status={order['status']}, "
                f"paid={order['paid']}, assigned={bool(order['rider_id'])}. "
                + " | ".join(diagnostics)
            )

        f = await offered(a)
        print("Nearest rider received offer. Testing 30-second expiry...", flush=True)
        for i in range(6):
            await asyncio.sleep(5)
            await call(c, path(b) + "/location", b, second)
        late = await call(c, f, a, {}, expected=[409])
        assert late["error"]["message"] == "Offer expired or closed"
        await call(c, await offered(b), b, {})
        async with c.stream(
            "GET", "/api/" + route + "/track", headers=headers(user)
        ) as response:
            assert response.status_code == 200
            lines = response.aiter_lines()

            async def read():
                async for line in lines:
                    if line.startswith("data: "):
                        return json.loads(line[6:])

            before = await read()
            await advance(b, "PICKED_UP")
            await call(c, path(b) + "/location", b, dict(lat=lat + 0.019, lng=lng))
            after = await read()
            if after["location"] == before["location"]:
                after = await read()
            assert after["status"] == "PICKED_UP"
            assert after["location"]["lat"] == lat + 0.019
            assert after["eta_seconds"] < before["eta_seconds"]
        reply = await call(
            c, "support/ask", user, dict(order_id=oid, question="Where is my order?")
        )
        assert "PICKED_UP" in reply["answer"]
        await advance(b, "DELIVERED")
        print(
            "PASS docs, signed payment, real timeout, next rider, SSE, ETA, support and delivery"
        )


if __name__ == "__main__":
    asyncio.run(main())

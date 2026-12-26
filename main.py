import os, time, asyncio, hmac, re, math, json
from collections import deque, OrderedDict
from contextlib import asynccontextmanager, suppress
from typing import Literal
import jwt
from fastapi import FastAPI, Depends, HTTPException, Header, Request
from fastapi.responses import JSONResponse, StreamingResponse, RedirectResponse
from fastapi.security import HTTPBearer
from fastapi.exceptions import RequestValidationError
from starlette.exceptions import HTTPException as StarError
from pydantic import BaseModel, Field, ValidationError
from store import plan_pair, close_idle, transaction, init, worker, ping, uid, load_count, distance
from support import answer, classify_delay

KEY = os.environ["JWT_SECRET"]
SECRET = os.environ["WEBHOOK_SECRET"].encode()
if len(KEY) < 32 or not SECRET or KEY.encode() == SECRET:
    raise RuntimeError("Configure separate signing secrets")


@asynccontextmanager
async def lifespan(app):
    init()
    task = asyncio.create_task(worker())
    try:
        yield
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task
        close_idle()


app = FastAPI(title="Tomato Live", version="1.0", lifespan=lifespan)


@app.get("/", include_in_schema=False)
async def home():
    return RedirectResponse("/docs")


@app.get("/health")
async def health():
    with transaction(False) as c:
        c.execute("SELECT 1 FROM jobs LIMIT 1")
    return {"ok": True}


def check(ok, status, msg):
    if not ok:
        raise HTTPException(status, msg)


@app.exception_handler(StarError)
@app.exception_handler(RequestValidationError)
@app.exception_handler(Exception)
async def error(req, e):
    code, msg = 500, "Internal error"
    if isinstance(e, StarError):
        code, msg = e.status_code, e.detail
    if isinstance(e, RequestValidationError):
        first = e.errors()[0]
        code, msg = 422, ".".join(map(str, first["loc"])) + " " + first["msg"]
    return JSONResponse(
        {"error": {"code": code, "message": msg}},
        status_code=code, headers=getattr(e, "headers", None),
    )


def token(id, role):
    return jwt.encode(
        dict(sub=id, role=role, exp=int(time.time()) + 86400), KEY, algorithm="HS256"
    )


async def auth(b=Depends(HTTPBearer(auto_error=False))):
    check(b, 401, "Bearer token required")
    try:
        p = jwt.decode(
            b.credentials,
            KEY,
            algorithms=["HS256"],
            options={"require": ["sub", "role", "exp"]},
        )
        return p["sub"], p["role"]
    except jwt.InvalidTokenError:
        raise HTTPException(401, "Invalid token")


def rider(id, user):
    check(user == (id, "rider"), 403, "Rider only")


class Point(BaseModel):
    lat: float = Field(ge=-90, le=90, strict=True)
    lng: float = Field(ge=-180, le=180, strict=True)


class Seed(BaseModel):
    riders: int = Field(ge=0, le=1000)
    restaurants: int = Field(ge=0, le=500)
    customers: int = Field(ge=0, le=1000)
    near: Point
    rider_capacity: int = Field(default=2, ge=1, le=20)


limits = OrderedDict()


def throttle(key, n):
    now = time.monotonic()
    # Buckets are ordered by last successful request, oldest first.
    while limits and next(iter(limits.values()))[-1] <= now - 60:
        limits.popitem(last=False)
    q = limits.setdefault(key, deque())
    while q and q[0] <= now - 60:
        q.popleft()
    if len(q) >= n:
        retry = max(1, math.ceil(q[0] + 60 - now))
        raise HTTPException(429, "Rate limit exceeded", headers={"Retry-After": str(retry)})
    limits.move_to_end(key)
    q.append(now)


@app.post("/api/eval/actors")
async def seed(body: Seed, request: Request):
    check(os.getenv("ENABLE_EVAL", "").lower() in ("1", "true"), 404, "Disabled")
    throttle(("eval", request.client.host), 30)
    result = {}
    with transaction() as c:
        for role in ("rider", "restaurant", "customer"):
            bucket = result[role + "s"] = []
            for _ in range(getattr(body, role + "s")):
                id = uid()
                a = dict(id=id, token=token(id, role))
                cap = body.rider_capacity if role == "rider" else 0
                c.execute(
                    "INSERT INTO actors(id,role,lat,lng,capacity) VALUES(?,?,?,?,?)",
                    (id, role, body.near.lat, body.near.lng, cap),
                )
                if cap:
                    a["capacity"] = cap
                    ping(c, id, body.near.lat, body.near.lng)
                bucket.append(a)
    return result


@app.post("/api/riders/{id}/location")
async def location(id: str, p: Point, u=Depends(auth)):
    rider(id, u)
    throttle(("ping", id), 120)
    with transaction() as c:
        ping(c, id, p.lat, p.lng)
    return {"ok": True}


def order(c, id, u=None):
    o = c.execute("SELECT * FROM orders WHERE id=?", (id,)).fetchone()
    check(o, 404, "Unknown order")
    if u:
        check(
            u[1] == "admin"
            or u in [(o[k], k) for k in ("customer", "restaurant", "rider")],
            403,
            "Private order",
        )
    return o


def view(c, o):
    data = {k: o[k] for k in ("id", "status", "total")}
    data.update(
        paid=bool(o["paid"]),
        rider_id=o["rider"],
        restaurant_id=o["restaurant"],
        eta_seconds=None,
        location=None,
    )
    if o["status"] == "DELIVERED":
        data["eta_seconds"] = 0
    elif o["rider"] and o["status"] != "CANCELLED":
        x, y, t = c.execute(
            "SELECT lat,lng,seen FROM actors WHERE id=?", (o["rider"],)
        ).fetchone()
        data["online"] = time.time() - t < 60
        if data["online"]:
            data["location"] = dict(lat=x, lng=y, at=t)
            km = distance(x, y, o["lat"], o["lng"])
            pickup = o["status"] == "READY"
            if pickup:
                a, b = c.execute(
                    "SELECT lat,lng FROM actors WHERE id=?", (o["restaurant"],)
                ).fetchone()
                km = distance(x, y, a, b) + distance(a, b, o["lat"], o["lng"])
            first = c.execute(
                """SELECT o.lat,o.lng,o.status FROM routes r JOIN orders o
                   ON o.id=r.first_id WHERE r.second_id=?""", (o["id"],)
            ).fetchone()
            if first and (pickup or first["status"] == "PICKED_UP"):
                # Never include the other customer's address in the response.
                approach = distance(x, y, a, b) if pickup else 0
                origin = (a, b) if pickup else (x, y)
                stop = (first["lat"], first["lng"])
                km = approach + distance(*origin, *stop) + distance(*stop, o["lat"], o["lng"])
            data["eta_seconds"] = max(1, math.ceil(km * 180) + 120 * pickup)
    return data


class Create(BaseModel):
    restaurant_id: str = Field(min_length=1, max_length=100)
    total: int = Field(gt=0, le=10**12, strict=True)
    delivery_location: Point | None = None


@app.post("/api/orders", status_code=201)
async def create(
    body: Create,
    key: str = Header(alias="Idempotency-Key", min_length=1, max_length=200),
    u=Depends(auth),
):
    check(u[1] == "customer", 403, "Customer only")
    check(key.strip(), 422, "Empty key")
    with transaction() as c:
        existing = c.execute(
            "SELECT * FROM orders WHERE customer=? AND ikey=?", (u[0], key)
        ).fetchone()
        raw = body.model_dump_json()
        if existing:
            check(existing["request"] == raw, 409, "Key reused with different body")
            return view(c, existing)
        r = c.execute(
            "SELECT lat,lng FROM actors WHERE id=? AND role='restaurant'",
            (body.restaurant_id,),
        ).fetchone()
        check(r, 404, "Unknown restaurant")
        p = body.delivery_location or Point(lat=r[0], lng=r[1])
        now = time.time()
        id = uid()
        c.execute(
            """INSERT INTO orders(id,customer,restaurant,total,lat,lng,status,created,changed,ikey,request)
  VALUES(?,?,?,?,?,?,'PLACED',?,?,?,?)""",
            (
                id,
                u[0],
                body.restaurant_id,
                body.total,
                p.lat,
                p.lng,
                now,
                now,
                key,
                raw,
            ),
        )
        return view(c, order(c, id))


@app.get("/api/orders/{id}")
async def get(id: str, u=Depends(auth)):
    with transaction(False) as c:
        return view(c, order(c, id, u))


class Change(BaseModel):
    status: Literal[
        "PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"
    ]


@app.post("/api/orders/{id}/status")
async def change(id: str, body: Change, u=Depends(auth)):
    s = body.status
    with transaction() as c:
        o = order(c, id, u)
        prev = o["status"]
        if s == "CANCELLED":
            check(prev in ("PLACED", "ACCEPTED", "READY"), 409, "Cannot cancel")
            check(
                u[1] in ("admin", "restaurant")
                or (u[1] == "customer" and prev == "PLACED"),
                403,
                "Cannot cancel",
            )
            c.execute("DELETE FROM jobs WHERE oid=?", (id,))
            c.execute(
                "UPDATE offers SET state='VOID' WHERE oid=? AND state='OPEN'", (id,)
            )
        else:
            check(
                dict(
                    PLACED="ACCEPTED",
                    ACCEPTED="READY",
                    READY="PICKED_UP",
                    PICKED_UP="DELIVERED",
                ).get(prev)
                == s,
                409,
                "Illegal transition",
            )
            role = "restaurant" if s in ("ACCEPTED", "READY") else "rider"
            check(u[1] in (role, "admin"), 403, "Wrong role")
            check(o["paid"], 409, "Payment required")
            if role == "rider":
                check(o["rider"], 409, "Assignment required")
            if s == "READY":
                c.execute("INSERT INTO jobs VALUES(?,?)", (id, time.time()))
        if s in ("DELIVERED", "CANCELLED"):
            c.execute("DELETE FROM routes WHERE first_id=? OR second_id=?", (id, id))
        c.execute(
            "UPDATE orders SET status=?,changed=? WHERE id=?", (s, time.time(), id)
        )
        return view(c, order(c, id))


class Data(BaseModel):
    order_id: str
    amount: int = Field(strict=True, gt=0)


class Event(BaseModel):
    id: str = Field(min_length=1, max_length=200)
    type: Literal["payment.succeeded"]
    data: Data


@app.post(
    "/api/payments/webhook",
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {
                "application/json": {
                    "example": {
                        "id": "evt1",
                        "type": "payment.succeeded",
                        "data": {"order_id": "replace", "amount": 250},
                    }
                }
            },
        }
    },
)
async def webhook(request: Request, x_signature: str = Header()):
    raw = await request.body()
    m = re.fullmatch(r"t=(\d{1,12}),\s*v1=([0-9a-fA-F]{64})", x_signature)
    check(
        m and abs(time.time() - int(m[1])) <= 300, 401, "Invalid signature or timestamp"
    )
    mac = hmac.digest(SECRET, m[1].encode() + b"." + raw, "sha256").hex()
    check(hmac.compare_digest(mac, m[2].lower()), 401, "Invalid signature")
    try:
        e = Event.model_validate_json(raw)
    except ValidationError:
        raise HTTPException(422, "Invalid event")
    with transaction() as c:
        o = order(c, e.data.order_id)
        check(
            not o["paid"]
            and o["status"] == "PLACED"
            and not c.execute("SELECT 1 FROM payments WHERE id=?", (e.id,)).fetchone(),
            409,
            "Duplicate or closed payment",
        )
        check(e.data.amount == o["total"], 422, "Amount mismatch")
        c.execute("INSERT INTO payments VALUES(?,?)", (e.id, o["id"]))
        c.execute("UPDATE orders SET paid=1 WHERE id=?", (o["id"],))
    return {"received": True}


@app.get("/api/riders/{id}/offers")
async def offers(id: str, u=Depends(auth)):
    rider(id, u)
    with transaction(False) as c:
        return {
            "offers": [
                dict(r)
                for r in c.execute(
                    "SELECT id AS offer_id,oid AS order_id FROM offers WHERE rider=? AND state='OPEN' AND expires>?",
                    (id, time.time()),
                )
            ]
        }


@app.post("/api/riders/{id}/offers/{offerId}/accept")
async def accept(id: str, offerId: str, u=Depends(auth)):
    rider(id, u)
    with transaction() as c:
        now = time.time()
        f = c.execute(
            "SELECT * FROM offers WHERE id=? AND rider=?", (offerId, id)
        ).fetchone()
        check(f, 404, "Unknown offer")
        check(
            f["state"] == "OPEN" and now < f["expires"], 409, "Offer expired or closed"
        )
        cap, t = c.execute(
            "SELECT capacity,seen FROM actors WHERE id=?", (id,)
        ).fetchone()
        check(t > now - 60 and load_count(c, id) < cap, 409, "Offline or full")
        oid = f["oid"]
        check(
            c.execute(
                "UPDATE orders SET rider=?,changed=? WHERE id=? AND status='READY' AND rider IS NULL",
                (id, now, oid),
            ).rowcount,
            409,
            "Unavailable",
        )
        c.execute("UPDATE offers SET state='WON' WHERE id=?", (offerId,))
        c.execute("DELETE FROM jobs WHERE oid=?", (oid,))
        plan_pair(c, oid)
        return view(c, order(c, oid))


@app.get("/api/riders/{id}/routes")
async def routes(id: str, u=Depends(auth)):
    """Suggested shared pickups and ordered drops for this rider only."""
    rider(id, u)
    with transaction(False) as c:
        pairs = c.execute(
            """SELECT a.restaurant,a.id,a.lat,a.lng,b.id,b.lat,b.lng
               FROM routes r JOIN orders a ON a.id=r.first_id
               JOIN orders b ON b.id=r.second_id
               WHERE a.rider=? AND b.rider=? ORDER BY a.id""", (id, id)
        )
        return {"routes": [
            {"restaurant_id": shop, "stops": [
                {"order_id": one, "lat": x, "lng": y},
                {"order_id": two, "lat": z, "lng": w},
            ]} for shop, one, x, y, two, z, w in pairs
        ]}


@app.get(
    "/api/orders/{id}/track",
    response_class=StreamingResponse,
    responses={200: {"content": {"text/event-stream": {}}}},
)
async def track(id: str, u=Depends(auth)):
    with transaction(False) as c:
        o = order(c, id, u)
        check(u[1] in ("customer", "admin"), 403, "Customer only")

    async def stream():
        last = None
        tick = 0
        while True:
            with transaction(False) as c:
                data = view(c, order(c, id, u))
            if last != data:
                yield "data: " + json.dumps(data) + "\n\n"
                last = data
            elif tick % 30 == 0:
                yield ": heartbeat\n\n"
            if data["status"] in ("DELIVERED", "CANCELLED"):
                break
            await asyncio.sleep(0.5)
            tick += 1

    return StreamingResponse(
        stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


def support_snapshot(c, o):
    data = view(c, o)
    now = time.time()
    if o["status"] == "READY" and not o["rider"]:
        # The worker may not yet have relabelled a timed-out OPEN offer.
        active, expired = c.execute(
            """SELECT count(*) FILTER (WHERE state='OPEN' AND expires>?),
                      count(*) FILTER (WHERE state='EXPIRED'
                                       OR (state='OPEN' AND expires<=?))
               FROM offers WHERE oid=?""",
            (now, now, o["id"]),
        ).fetchone()
        data["dispatch"] = dict(active_offer=bool(active), expired_offers=expired)
    return data, max(0, int(now - o["changed"]))


class Question(BaseModel):
    order_id: str
    question: str = Field(min_length=1, max_length=500)


@app.post("/api/support/ask")
async def ask(q: Question, u=Depends(auth)):
    check(u[1] in ("admin", "customer"), 403, "Customer only")
    throttle(("ask", u[0]), 60)
    with transaction(False) as c:

        def get_order_status():
            o = order(c, q.order_id, u)
            return support_snapshot(c, o)

        return answer(q.question, get_order_status)


@app.get("/api/admin/delays")
async def delays(u=Depends(auth)):
    check(u[1] == "admin", 403, "Admin only")
    with transaction(False) as c:
        rows = []
        for o in c.execute(
            "SELECT * FROM orders WHERE status NOT IN ('DELIVERED','CANCELLED') ORDER BY changed LIMIT 200"
        ):
            data, age = support_snapshot(c, o)
            rows.append(dict(
                order_id=o["id"],
                reason=classify_delay(data, age),
                checkpoint_age_seconds=age,
                dispatch=data.get("dispatch"),
            ))
        return rows


if __name__ == "__main__":
    print(token("operator", "admin"))

import os, sqlite3, time, math, asyncio, logging
from contextlib import contextmanager, closing
from uuid import uuid4
from threading import local

DB = os.getenv("DB_PATH", "tomato.db")
RADIUS = 5


def uid():
    return uuid4().hex


def connect():
    c = sqlite3.connect(DB, isolation_level=None)
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA foreign_keys=ON")
    c.execute("PRAGMA synchronous=NORMAL")
    return c


# All request transactions are synchronous and contain no await. Borrow one
# connection at a time per thread. The dispatch worker owns a separate handle.
_cache = local()


def close_idle():
    c = vars(_cache).pop("idle", None)
    if c is not None:
        c.close()


@contextmanager
def transaction(write=True):
    c = vars(_cache).pop("idle", None) or connect()
    try:
        with c:  # commit on success, roll back on any exception
            c.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield c
    finally:
        if c.in_transaction or hasattr(_cache, "idle"):
            c.close()
        else:
            _cache.idle = c


def init():
    c = connect()
    c.executescript("""
 PRAGMA journal_mode=WAL;
 CREATE TABLE IF NOT EXISTS actors(
 k INTEGER PRIMARY KEY,id TEXT UNIQUE,role TEXT,lat REAL,lng REAL,capacity INTEGER,seen REAL);
 CREATE VIRTUAL TABLE IF NOT EXISTS geo USING rtree(k,minlat,maxlat,minlng,maxlng);
 CREATE TABLE IF NOT EXISTS orders(
 id TEXT PRIMARY KEY,customer TEXT,restaurant TEXT,total INTEGER CHECK(total>0),
 lat REAL,lng REAL,status TEXT,paid INTEGER DEFAULT 0,rider TEXT REFERENCES actors(id),
 created REAL,changed REAL,ikey TEXT,request TEXT,UNIQUE(customer,ikey));
 CREATE INDEX IF NOT EXISTS loads ON orders(rider,status);
 CREATE TABLE IF NOT EXISTS payments(id TEXT PRIMARY KEY,oid TEXT UNIQUE REFERENCES orders(id));
 CREATE TABLE IF NOT EXISTS jobs(oid TEXT PRIMARY KEY REFERENCES orders(id),due REAL);
 CREATE INDEX IF NOT EXISTS due ON jobs(due);
 CREATE TABLE IF NOT EXISTS offers(id TEXT PRIMARY KEY,oid TEXT REFERENCES orders(id),
 rider TEXT REFERENCES actors(id),expires REAL,state TEXT);
 CREATE UNIQUE INDEX IF NOT EXISTS single_offer ON offers(oid) WHERE state='OPEN';
 CREATE UNIQUE INDEX IF NOT EXISTS single_winner ON offers(oid) WHERE state='WON';
 CREATE INDEX IF NOT EXISTS inbox ON offers(rider,state,expires);
 CREATE INDEX IF NOT EXISTS history ON offers(oid,rider,expires);
 CREATE TRIGGER IF NOT EXISTS guard BEFORE UPDATE OF rider ON orders
 WHEN NEW.rider IS NOT NULL BEGIN
 SELECT CASE WHEN OLD.rider IS NOT NULL OR
 (SELECT count(*) FROM orders WHERE rider=NEW.rider AND status IN ('READY','PICKED_UP'))
 >= (SELECT capacity FROM actors WHERE id=NEW.rider)
 THEN RAISE(ABORT,'capacity or duplicate') END;
 END;
 """)
    c.close()


def distance(a, b, x, y):
    h = (
        math.sin(math.radians(x - a) / 2) ** 2
        + math.cos(math.radians(a))
        * math.cos(math.radians(x))
        * math.sin(math.radians(y - b) / 2) ** 2
    )
    return 12742 * math.asin(min(1, math.sqrt(h)))


def ping(c, id, lat, lng):
    k = c.execute(
        "UPDATE actors SET lat=?,lng=?,seen=? WHERE id=? RETURNING rowid",
        (lat, lng, time.time(), id),
    ).fetchone()[0]
    c.execute("INSERT OR REPLACE INTO geo VALUES(?,?,?,?,?)", (k, lat, lat, lng, lng))


def load_count(c, id):
    return c.execute(
        "SELECT count(*) FROM orders WHERE rider=? AND status IN ('READY','PICKED_UP')",
        (id,),
    ).fetchone()[0]


def dispatch(c, oid):
    now = time.time()
    c.execute(
        "UPDATE offers SET state='EXPIRED' WHERE oid=? AND state='OPEN' AND expires<=?",
        (oid, now),
    )
    a, b = c.execute(
        "SELECT a.lat,a.lng FROM orders o JOIN actors a ON o.restaurant=a.id WHERE o.id=?",
        (oid,),
    ).fetchone()
    dy = RADIUS / 110
    dx = dy / max(0.00001, math.cos(math.radians(min(90, abs(a) + dy))))
    if abs(b) + dx >= 180:
        dx = 360
    rows = c.execute(
        """SELECT r.id,r.lat,r.lng FROM geo g CROSS JOIN actors r ON r.rowid=g.k
 WHERE g.maxlat>=? AND g.minlat<=? AND g.maxlng>=? AND g.minlng<=?
 AND r.seen>? AND r.capacity >
 (SELECT count(*) FROM orders WHERE rider=r.id AND status IN ('READY','PICKED_UP'))+
 (SELECT count(*) FROM offers WHERE rider=r.id AND state='OPEN' AND expires>?)
 AND NOT EXISTS(SELECT 1 FROM offers WHERE oid=? AND rider=r.id AND expires>?)""",
        (a - dy, a + dy, b - dx, b + dx, now - 60, now, oid, now - 30),
    )
    d, r = min(
        ((distance(a, b, x, y), i) for i, x, y in rows), default=(math.inf, None)
    )
    due = now + 1
    if d <= RADIUS:
        due = now + 30
        c.execute("INSERT INTO offers VALUES(?,?,?,?,'OPEN')", (uid(), oid, r, due))
    c.execute("UPDATE jobs SET due=? WHERE oid=?", (due, oid))


async def worker():
    # Keep WAL open across requests, but never hold a write lock while sleeping.
    with closing(connect()) as c:
        while True:
            try:
                with c:
                    c.execute("BEGIN IMMEDIATE")
                    batch = c.execute(
                        "SELECT oid FROM jobs WHERE due<=? ORDER BY due LIMIT 12",
                        (time.time(),),
                    ).fetchall()
                    for row in batch:
                        dispatch(c, row[0])
                await asyncio.sleep(0.005 if batch else 0.15)
            except Exception:
                logging.exception("dispatch rolled back")
                await asyncio.sleep(0.5)

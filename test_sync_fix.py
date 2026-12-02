"""No database or network needed. Run: python test_sync_fix.py"""
import io
import json
import re
import urllib.error

import velocity as V

REAL_TIME, REAL_LOG_SYNC = V.time.time, V.log_sync
SLEPT = []
V.time.sleep = SLEPT.append
V.db = lambda: (_ for _ in ()).throw(RuntimeError("no database in this test"))  # the cooldown then lives in this process only
V.brands = lambda: {"B": {}, "K": {"kwikship": "x"}}
V.velocity_brands = lambda: ["B"]
V.velocity_api = lambda b: True


ALL_SQL = []


class Con:
    """Records every statement; `answers` maps a substring of the SQL to the rows it returns."""
    def __init__(self, answers=()):
        self.calls, self.answers = [], list(answers)

    def run(self, sql, **kw):
        self.calls.append((" ".join(sql.split()), kw))
        ALL_SQL.append(sql)
        return next((rows for key, rows in self.answers if key in sql), [])

    def close(self):
        pass

    def sql(self, key):
        return [c for c in self.calls if key in c[0]]


# --- Velocity's rate limiter answers a burst with an HTML 403: the first one starts a shared cooldown, then one retry. ---
def http(code, body):
    return urllib.error.HTTPError("u", code, "x", {}, io.BytesIO(body.encode()))


class Resp(io.BytesIO):
    __enter__ = lambda self: self
    __exit__ = lambda self, *a: None


def with_replies(replies):  # a reply is a payload, or a (code, body) pair to fail with
    it = iter(replies)

    def urlopen(req, timeout=0):
        r = next(it)
        if isinstance(r, tuple):
            raise http(*r)  # a fresh error each time: its body can only be read once
        return Resp(json.dumps(r).encode())
    V.urllib.request.urlopen = urlopen


def fresh():
    V._block.update(until=0.0, read=REAL_TIME() + 1e9)  # never re-read the DB unless a test wants it
    SLEPT.clear()


fresh()
with_replies([(403, "<html><title>403 Forbidden</title></html>"), {"ok": 1}])
assert V.post("shipments", {}, "t", tries=3) == {"ok": 1}
assert V._block["until"] > REAL_TIME() + 50 and max(SLEPT) >= V.BLOCK_SECS, SLEPT  # the retry waited out the cooldown
fresh()
with_replies([(403, '{"error": "bad key"}'), {"ok": 1}])
try:
    V.post("shipments", {}, "t", tries=3)
    raise SystemExit("a JSON 403 must not be retried")
except RuntimeError as e:
    assert "HTTP 403" in str(e) and V._block["until"] == 0.0  # and it starts no cooldown
fresh()
with_replies([(403, "<html>")] * 3)
try:
    V.post("shipments", {}, "t", tries=3)
    raise SystemExit("expected failure after two blocks")
except RuntimeError as e:
    assert "blocked by Velocity's rate limiter" in str(e) and "HTTP 403" in str(e)
fresh()
with_replies([(500, "boom"), (500, "boom"), (500, "boom")])
try:
    V.post("shipments", {}, "t", tries=3)
    raise SystemExit("expected failure")
except RuntimeError as e:
    assert "failed after 3 tries" in str(e) and V._block["until"] == 0.0  # ordinary 5xx: plain retries, no cooldown

# another process's cooldown (in velocity.kv) holds this one back, and a 403 writes one for the others
saved_db = V.db
con = Con([("FROM velocity.kv WHERE k", [(str(REAL_TIME() + 30),)])])
V.db = lambda: con
fresh()
V._block["read"] = 0.0  # due for a DB read
with_replies([{"ok": 1}])
assert V.post("shipments", {}, "t") == {"ok": 1} and max(SLEPT) >= 29, SLEPT
con = Con()
V.db = lambda: con
fresh()
with_replies([(403, "<html>"), {"ok": 1}])
V.post("shipments", {}, "t")
write = con.sql("INSERT INTO velocity.kv")[0]
assert write[1]["k"] == V.BLOCK_KEY and float(write[1]["v"]) > REAL_TIME() + 50 and "excluded.v::float8" in write[0], write
V.db = saved_db

# --- one row per order ---
def ship(sid, st, created, last, ext="E1", items=(("S1", 1),), **kw):
    return dict(sid=sid, st=st, created=created, lastAt=last, ext=ext, oid="#1", awb="A" + sid, carrier="c",
                items=[[s, "n", q, 0, "T"] for s, q in items], **kw)


old = ship("old", "not_picked", "2026-10-26T14:08", "2026-11-17T15:32")  # stale: really cancelled in Velocity
new = ship("new", "delivered", "2026-11-17T15:32", "2026-11-22T18:20")
other = ship("other", "delivered", "2026-10-26", "2026-10-30", ext="E2")
split = [ship("p1", "delivered", "2026-10-26", "2026-10-28", ext="E3", items=(("A", 1),)), ship("p2", "in_transit", "2026-10-26", "2026-10-29", ext="E3", items=(("B", 1),))]
kw = [ship("KW1", "delivered", None, None), ship("KW2", "in_transit", None, None)]
out = V.one_per_order([old, new, other, *split, *kw])
assert [r["sid"] for r in out] == ["new", "other", "p1", "p2", "KW1", "KW2"], [r["sid"] for r in out]
assert [h["sid"] for h in out[0]["hist"]] == ["old"] and out[0]["hist"][0]["awb"] == "Aold" and "hist" not in out[1]  # split order and KwikShip rows stay as they are
both_cancelled = V.one_per_order([ship("a", "cancelled", "2026-10-01", "x"), ship("b", "cancelled", "2026-10-02", "y")])
assert [r["sid"] for r in both_cancelled] == ["b"] and both_cancelled[0]["hist"][0]["sid"] == "a"  # all cancelled: the newest
no_created = V.one_per_order([ship("x", "not_picked", None, "2026-11-01T10:00"), ship("y", "in_transit", None, "2026-11-20T10:00")])
assert [r["sid"] for r in no_created] == ["y"]  # rows stored before `created` existed: latest scan decides

# --- ingest keeps ship_open in step: open rows in, final rows out ---
con = Con()
ships = [dict(sid="s1", st="in_transit", date="2026-11-20T10:00:00Z", oid="#1"), dict(sid="s2", st="delivered", date="2026-11-20T10:00:00Z", oid="#2"),
         dict(sid="s1", st="in_transit", date="2026-11-20T10:00:00Z", oid="#1")]
assert [s["sid"] for s in V.ingest(con, "B", ships)] == ["s1", "s2"]  # duplicates collapse
assert con.sql("INSERT INTO velocity.ship_open")[0][1]["c0"] == ["s1"]
assert con.sql("DELETE FROM velocity.ship_open WHERE sid = ANY")[0][1]["s"] == ["s2"]
con = Con()
V.ingest(con, "K", [dict(sid="x", st="externally_fulfilled", date="2026-11-20T10:00:00Z", oid="#1")])  # KwikShip brand: the mirror row is deleted, not stored
assert len(con.sql("DELETE FROM velocity.shipments")) == 1 and not con.sql("INSERT INTO velocity.shipments")

# --- events unit: reads the last EV_HOURS by event time, no DB connection until the fetch is done ---
seen = []
V.paginate = lambda path, tok, body, threads=2, with_total=False: seen.append((body["date_field"], threads, body["end_time"] - body["start_time"])) or [
    {"attributes": {"unique_id": "e1", "status": "delivered", "order": {"display_id": "#9"}}}]
V.token = lambda b: "t"
V.db = lambda: (seen.append("db"), Con())[1]
r = V.pull_unit("B", "ev@delivered_at")
assert r["rows"] == 1 and seen == [("delivered_at", 1, V.EV_HOURS * 3600), "db"], seen

# --- stale sweep ---
fetched, ingested, logged = [], [], []
V.sweep_fetch = lambda b, ids: fetched.append((b, list(ids))) or [dict(sid="n", st="delivered", oid=ids[0], date="2026-11-01T00:00:00Z")]
V.ingest = lambda con, b, ships: ingested.append((b, [s["sid"] for s in ships]))
V.log_sync = lambda results: logged.extend(results)
open_rows = [("B", f"#{i}", f"sid{i}") for i in range(85)] + [("B", None, "noid"), ("Other", "#1", "x")]
con = Con([("FROM velocity.ship_open WHERE day <=", open_rows), ("k = 'sweep_seed'", [("2000-01-01",)])])  # cursor already past the horizon: seeding is done
out = V.stale_sweep(con)
assert [len(ids) for b, ids in fetched] == [40, 40, 5] and out["batches"] == 3 and out["seed_done"] and out["seeded_days"] == 0, (fetched, out)  # 85 orders = 3 batches; the row with no order id is only marked
assert {s for _, kw in con.sql("UPDATE velocity.ship_open SET synced_at") for s in kw["s"]} >= {"sid0", "sid84", "noid"}  # every row of a batch is marked checked
assert logged[0]["unit"] == "sweep" and logged[0]["rows"] == out["refreshed"]
fetched.clear()
V.sweep_fetch = lambda b, ids: (_ for _ in ()).throw(RuntimeError("shipments -> HTTP 403: <html>"))
con = Con([("FROM velocity.ship_open WHERE day <=", open_rows), ("k = 'sweep_seed'", [("2000-01-01",)])])
out = V.stale_sweep(con)
assert out["batches"] == 0 and len(out["errors"]) == 1 and not con.sql("UPDATE velocity.ship_open SET synced_at"), out  # rate limited: stops at once, marks nothing

# --- seeding: one day per statement, newest first, cursor saved ---
con = Con([("k = 'sweep_seed'", [("2026-11-30",)])])
n, done = V.sweep_seed(con, budget=0.0)
assert n == 0  # out of budget: nothing runs
V.time.time = lambda c=iter(range(0, 1000, 10)): next(c)
con = Con([("k = 'sweep_seed'", [("2026-11-30",)])])
n, done = V.sweep_seed(con, budget=25)
assert n >= 1 and con.sql("INSERT INTO velocity.ship_open")[0][1] == {"d": "2026-11-30"} and con.sql("INTO velocity.kv")[0][1]["v"] == "2026-11-29"

# --- dashboard_data -> lite: a re-shipped order is one row, and `hist` reaches the payload ---
def raw(sid, st, created, last, awb):
    return dict(sid=sid, awb=awb, oid="#7", ext="E7", store="s", date="2026-10-26T14:06:00Z", st=st, sub=st, cod=False, amt=100, carrier="c", zone=None,
                created=created, lastAt=last, items=[["SKU", "Mug", 1, 100.0]], wh={"id": 1, "name": "w"}, zip="110001")


V.product_titles, V.sheet_products, V.pin_zones, V.ship_cost = (lambda con: {("B", "SKU"): "Mug"}), (lambda: {}), (lambda con: {}), (lambda *a: None)
V._kw = (0, {})
rows_json = json.dumps([raw("old", "not_picked", "2026-10-26T14:08:00Z", "2026-11-17T10:02:00Z", "A1"), raw("new", "delivered", "2026-11-17T15:32:00Z", "2026-11-22T12:50:00Z", "A2")])
con = Con([("FROM velocity.pulls", [("B", 2e9)]), ("FROM velocity.shipments WHERE day BETWEEN", [("B", rows_json)]), ("FROM velocity.shopify WHERE day BETWEEN", [])])
data = V.dashboard_data(con, "2026-10-26", "2026-10-26")
assert [r["sid"] for r in data] == ["new"] and [h["awb"] for h in data[0]["hist"]] == ["A1"], data
payload = V.lite(data)
assert payload["rows"][0][payload["cols"].index("hist")][0]["sid"] == "old"

# --- /health shows the last error text per brand and kind of unit ---
V.time.time = lambda: 1000.0
con = Con([("FROM velocity.sync_log", [("B", "shipments", 940.0, 2, 10, "shipments -> HTTP 403: " + "x" * 300, 880.0)]), ("k = 'sweep_seed'", [("2026-11-30",)])])
u = V.health(con)["brands"]["B"]["units"]["shipments"]
assert u["errors_24h"] == 2 and u["last_ok_min_ago"] == 1 and u["last_error_min_ago"] == 2 and u["last_error"].startswith("shipments -> HTTP 403") and len(u["last_error"]) == 240, u

# --- every new SQL statement parses as PostgreSQL (when pglast is installed) ---
V.time.time = REAL_TIME
con = Con([("k = 'sweep_seed'", [("2026-11-30",)])])
V.health(con)
V.db = lambda: con
REAL_LOG_SYNC([{"brand": "B", "unit": "2026-11-20", "rows": 3, "secs": 1}])
try:
    import pglast
except ImportError:
    print("pglast not installed: SQL parse check skipped")
else:
    stmts = [s for s in V.SCHEMA.split(";") if s.strip()] + ALL_SQL
    for sql in stmts:
        pglast.parse_sql(re.sub(r"(?<![:\w]):(\w+)", "$1", sql))
    print("parsed", len(stmts), "statements")
print("ok")

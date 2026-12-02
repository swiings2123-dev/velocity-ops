"""Velocity + Shopify multi-brand ops dashboard. Runs locally or on Vercel (api/index.py). Data in Postgres (schema `velocity`).
  python velocity.py pull [days=7]      refresh the last N days into Postgres
  python velocity.py serve [port=8765]  local dashboard at http://127.0.0.1:8765
Config (env, or local files): DATABASE_URL (.env), BRANDS_JSON (brands.json), ACCESS_KEY (secret link key; unset = open, local only).
brands: {"Brand": {"api_key": "..." | "username"+"password" | "kwikship": {"app_id", "app_secret"}, "shopify": {"domain", "token"}}}
A brand with "kwikship" also ships via GoKwik KwikShip ('kw@YYYY-MM-DD' units); those shipments are mapped into the same row shape
and Velocity's "externally_fulfilled" mirrors of them are skipped.
"""
import csv, gzip, hashlib, hmac, io, json, os, random, sys, time, pathlib, urllib.request, urllib.error, urllib.parse
from datetime import datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
import re
import psycopg

BASE = "https://shazam.velocity.in/custom/api/v1/"
HERE = pathlib.Path(__file__).parent
DAY = 86400
IST = timezone(timedelta(hours=5, minutes=30))
SHOPIFY_API = "2025-01"

for line in (HERE / ".env").read_text().splitlines() if (HERE / ".env").exists() else []:  # local convenience only
    k, _, v = line.partition("=")
    if k.strip() and not k.startswith("#"):
        os.environ.setdefault(k.strip(), v.strip().strip('"'))


def brands():
    return json.loads(os.environ.get("BRANDS_JSON") or (HERE / "brands.json").read_text())


def velocity_api(b):  # has Velocity credentials (a KwikShip-only brand has none)
    return bool(brands()[b].get("api_key") or brands()[b].get("username"))


def velocity_brands():  # every brand we track shipments for (Velocity or KwikShip)
    return [b for b, c in brands().items() if (c.get("api_key") or c.get("username") or c.get("kwikship")) and not c.get("disabled")]


# ---------- database ----------

SCHEMA = """
CREATE SCHEMA IF NOT EXISTS velocity;
CREATE TABLE IF NOT EXISTS velocity.shipments (sid TEXT PRIMARY KEY, brand TEXT, day TEXT, data TEXT);
CREATE INDEX IF NOT EXISTS ship_day ON velocity.shipments(day, brand);
CREATE TABLE IF NOT EXISTS velocity.shopify (brand TEXT, id TEXT, day TEXT, data TEXT, PRIMARY KEY (brand, id));
CREATE INDEX IF NOT EXISTS shop_day ON velocity.shopify(day, brand);
CREATE TABLE IF NOT EXISTS velocity.products (brand TEXT, sku TEXT, title TEXT, PRIMARY KEY (brand, sku));
CREATE TABLE IF NOT EXISTS velocity.actions (at TEXT, brand TEXT, action TEXT, target TEXT, ok BOOLEAN, response TEXT);
CREATE TABLE IF NOT EXISTS velocity.pulls (brand TEXT PRIMARY KEY, at DOUBLE PRECISION);
CREATE TABLE IF NOT EXISTS velocity.hooks (at TEXT, brand TEXT, awbs TEXT, body TEXT);
CREATE TABLE IF NOT EXISTS velocity.remit (awb TEXT PRIMARY KEY, brand TEXT, dlv TEXT, cod DOUBLE PRECISION, rdate TEXT, utr TEXT, checked DOUBLE PRECISION);
CREATE INDEX IF NOT EXISTS remit_rdate ON velocity.remit(rdate);
CREATE TABLE IF NOT EXISTS velocity.remit_state (id INT PRIMARY KEY, at DOUBLE PRECISION, backlog INT);
CREATE TABLE IF NOT EXISTS velocity.zones (zip TEXT PRIMARY KEY, zone TEXT);
CREATE TABLE IF NOT EXISTS velocity.daycache (day TEXT PRIMARY KEY, built BIGINT DEFAULT 0, dirty BIGINT DEFAULT 0, building BIGINT, gz BYTEA);
CREATE TABLE IF NOT EXISTS velocity.kv (k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS velocity.sync_log (at DOUBLE PRECISION, brand TEXT, unit TEXT, n INT, secs DOUBLE PRECISION, error TEXT);
CREATE INDEX IF NOT EXISTS sync_log_at ON velocity.sync_log(at);
CREATE TABLE IF NOT EXISTS velocity.ship_open (sid TEXT PRIMARY KEY, brand TEXT, day TEXT, oid TEXT, synced_at DOUBLE PRECISION);
CREATE INDEX IF NOT EXISTS ship_open_sync ON velocity.ship_open(synced_at NULLS FIRST, day DESC);
"""
TABLES = re.findall(r"CREATE TABLE IF NOT EXISTS (velocity\.\w+)", SCHEMA)
_schema_done = False


class DB:
    """psycopg with prepared statements off, so it works through transaction poolers (Supabase :6543, PgBouncer).
    Keeps the `run(sql, **named)` call style; `:name` placeholders become psycopg's `%(name)s`."""
    def __init__(self, url):
        self.con = psycopg.connect(url, autocommit=True, prepare_threshold=None, connect_timeout=30)

    def run(self, sql, **kw):
        t0 = time.time()
        with self.con.cursor() as cur:
            # literal % (e.g. LIKE 'KW%') must be doubled once psycopg sees params
            cur.execute(re.sub(r"(?<![:\w]):(\w+)", r"%(\1)s", sql.replace("%", "%%")) if kw else sql, kw or None)
            rows = cur.fetchall() if cur.description else []
        if time.time() - t0 > 1:  # shows in the Vercel runtime logs: which statements are slow (or queueing for a pooler slot)
            print(f"SLOW {time.time() - t0:.1f}s {' '.join(sql.split())[:100]}", file=sys.stderr, flush=True)
        return rows

    def close(self):
        self.con.close()


def db():
    global _schema_done
    con = DB(os.environ.get("SUPABASE_DB_URL") or os.environ["DATABASE_URL"])
    if not _schema_done:
        # Even when the index exists, CREATE INDEX IF NOT EXISTS waits for a SHARE lock on its table: behind every write in flight, and
        # it blocks the writes queued after it. With webhooks writing all day, each cold start (every instance after a deploy) stalled
        # the whole app and piled up connections. So the DDL only runs when a table is actually missing.
        missing = [t for t, ok in con.run("SELECT t, to_regclass(t) IS NOT NULL FROM unnest(CAST(:t AS text[])) t", t=TABLES) if not ok]
        if missing:  # only the statements of the missing tables: re-running the hot tables' CREATE INDEX is exactly the stall described above
            for stmt in filter(str.strip, SCHEMA.split(";")):
                if "CREATE SCHEMA" in stmt or any(re.search(re.escape(t) + r"\b(?!_)", stmt) for t in missing):
                    con.run(stmt)
        _schema_done = True
    return con


# Fake orders kept out of the DB for good: Velocity can't delete them, so every sync would store them again.
# Shipment sid or Shopify order id. SI589568 (Swiings): 136,331 × Guard Tape = ₹5.44 Cr, rejected / voided.
HIDDEN = {"SHIQRWAW3IH5R", "7643529642175"}


def upsert(con, table, cols, key, rows):
    """Bulk upsert via unnest (one round trip per 2000 rows); every column is TEXT. Rows identical to what is stored are left alone
    (no heap / WAL write): a sync re-sends the last days in full every few minutes and almost nothing has changed, so writing it
    all back kept the database busy for minutes. Only days that really changed are marked dirty for the cache."""
    idx = [cols.index(k) for k in key]  # Postgres rejects a key twice in one statement (e.g. SKU shared by variants): last wins
    rows = list({tuple(r[i] for i in idx): r for r in rows if not HIDDEN.intersection(r[i] for i in idx)}.values())
    rest = [c for c in cols if c not in key]
    upd = ", ".join(f"{c}=excluded.{c}" for c in rest)
    changed = f"({', '.join(f'velocity.{table}.{c}' for c in rest)}) IS DISTINCT FROM ({', '.join(f'excluded.{c}' for c in rest)})"
    arrays = ", ".join(f"CAST(:c{i} AS text[])" for i in range(len(cols)))
    dated = table in ("shipments", "shopify")
    sql = (f"INSERT INTO velocity.{table} ({', '.join(cols)}) SELECT * FROM unnest({arrays}) "
           f"ON CONFLICT ({', '.join(key)}) DO UPDATE SET {upd} WHERE {changed}" + (" RETURNING day" if dated else ""))
    days = set()
    for i in range(0, len(rows), 2000):
        chunk = rows[i:i + 2000]
        days.update(d for (d,) in con.run(sql, **{f"c{j}": [r[j] for r in chunk] for j in range(len(cols))}))
    if dated:
        mark_dirty(con, days)


def ist_day(iso):
    return datetime.fromisoformat(iso.replace("Z", "+00:00")).astimezone(IST).strftime("%Y-%m-%d") if iso else ""


# ---------- HTTP helpers ----------

# Every Velocity call leaves from the same Vercel IPs, and Velocity's rate limiter answers a burst with an HTML 403. Retrying alone made it
# worse (all units kept knocking, so the block never expired). So the first 403 puts a shared cooldown in velocity.kv: every unit, in
# every function instance, pauses until it is over, spread out by a random delay so they don't all come back in the same second.
BLOCK_KEY, BLOCK_SECS = "velocity_block_until", 60
_block = {"until": 0.0, "read": 0.0}


def block_left():
    """Seconds left of the shared cooldown (0 = free to call). The DB is read at most every 5 s per process; no DB = local value only."""
    now = time.time()
    if now - _block["read"] > 5:
        _block["read"] = now
        try:
            con = db()
            try:
                r = con.run("SELECT v FROM velocity.kv WHERE k = :k", k=BLOCK_KEY)
            finally:
                con.close()
            if r:
                _block["until"] = max(_block["until"], float(r[0][0]))
        except Exception:
            pass
    return max(0.0, _block["until"] - now)


def block_set(secs=BLOCK_SECS):
    until = time.time() + secs
    _block["until"] = max(_block["until"], until)
    try:
        con = db()
        try:
            con.run("INSERT INTO velocity.kv VALUES (:k, :v) ON CONFLICT (k) DO UPDATE SET v = excluded.v WHERE velocity.kv.v::float8 < excluded.v::float8",
                    k=BLOCK_KEY, v=str(until))
        finally:
            con.close()
    except Exception:
        pass


def post(path, body, token=None, tries=3):
    req = urllib.request.Request(BASE + path, json.dumps(body).encode(), method="POST",
                                 headers={"Content-Type": "application/json", **({"Authorization": token} if token else {})})
    waf_hits = 0
    for i in range(tries):
        left = block_left()
        if left:
            time.sleep(left + random.uniform(0, 10))
        time.sleep(random.uniform(0, 0.3))
        pause = 3 * (i + 1)
        try:
            with urllib.request.urlopen(req, timeout=90) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            body = e.read()[:400].decode(errors="replace")
            waf = e.code == 403 and body.lstrip().startswith("<")  # the rate limiter's HTML page; auth errors are JSON
            if e.code < 500 and e.code != 429 and not waf:
                raise RuntimeError(f"{path} -> HTTP {e.code}: {body}")
            err = e
            if waf:
                block_set()
                waf_hits += 1
                if waf_hits >= 2:
                    raise RuntimeError(f"{path} blocked by Velocity's rate limiter (HTTP 403) twice; all syncs pause {BLOCK_SECS}s") from None
                continue  # the next round waits for the cooldown
        except (urllib.error.URLError, TimeoutError) as e:
            err = e
        if i < tries - 1:
            time.sleep(pause)
    raise RuntimeError(f"{path} failed after {tries} tries: {err}")


_tokens = {}


def token(brand):
    cfg = brands()[brand]
    if cfg.get("api_key"):  # dashboard API key (Settings → API Keys) beats the deprecated password login
        return "Bearer " + cfg["api_key"]
    tok, exp = _tokens.get(brand, (None, 0))
    if time.time() > exp:  # login tokens live 24h; refresh an hour early
        tok = post("auth-token", {"username": cfg["username"], "password": cfg["password"]})["token"]
        _tokens[brand] = (tok, time.time() + 23 * 3600)
    return tok


_shop_tokens = {}


def shopify_token(brand):
    """Static Admin token, or for Dev Dashboard apps (client_id + client_secret) a 24h token from the client-credentials grant."""
    s = brands()[brand]["shopify"]
    if s.get("token"):
        return s["token"]
    tok, exp = _shop_tokens.get(brand, (None, 0))
    if time.time() > exp:
        body = urllib.parse.urlencode({"grant_type": "client_credentials", "client_id": s["client_id"], "client_secret": s["client_secret"]}).encode()
        req = urllib.request.Request(f"https://{s['domain']}/admin/oauth/access_token", body,
                                     headers={"Content-Type": "application/x-www-form-urlencoded", "Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=30) as r:
            d = json.load(r)
        tok = d["access_token"]
        _shop_tokens[brand] = (tok, time.time() + d.get("expires_in", 86400) - 3600)  # refresh an hour early
    return tok


def shopify(brand, query, variables=None):
    s = brands()[brand]["shopify"]
    req = urllib.request.Request(f"https://{s['domain']}/admin/api/{SHOPIFY_API}/graphql.json",
                                 json.dumps({"query": query, "variables": variables or {}}).encode(), method="POST",
                                 headers={"Content-Type": "application/json", "X-Shopify-Access-Token": shopify_token(brand)})
    for i in range(5):
        with urllib.request.urlopen(req, timeout=90) as r:
            res = json.load(r)
        if any(e.get("extensions", {}).get("code") == "THROTTLED" for e in res.get("errors", [])):
            time.sleep(2 * (i + 1))
            continue
        if res.get("errors"):
            raise RuntimeError(f"shopify {brand}: {res['errors']}")
        return res["data"]
    raise RuntimeError(f"shopify {brand}: throttled")


def shopify_pages(brand, query, key, variables=None):
    after, out = None, []
    while True:
        page = shopify(brand, query, {**(variables or {}), "after": after})[key]
        out += page["nodes"]
        if not page["pageInfo"]["hasNextPage"]:
            return out
        after = page["pageInfo"]["endCursor"]


# ---------- KwikShip (GoKwik) ----------

KWIK = "https://api.gokwik.co/kwikship/api/v1/"


def kwik(brand, path, method="GET", body=None, **q):
    k = brands()[brand]["kwikship"]
    url = KWIK + path + ("?" + urllib.parse.urlencode(q) if q else "")
    req = urllib.request.Request(url, json.dumps(body).encode() if body is not None else None, method=method, headers={
        "gk-app-id": k["app_id"], "gk-app-secret": k["app_secret"], "Content-Type": "application/json",
        "User-Agent": "Mozilla/5.0 velocity-ops"})  # Cloudflare blocks urllib's default UA (error 1010)
    for i in range(3):
        try:
            with urllib.request.urlopen(req, timeout=90) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            if e.code < 500 and e.code != 429:
                raise RuntimeError(f"kwikship {path} -> HTTP {e.code}: {e.read()[:400].decode(errors='replace')}")
            err = e
        except (urllib.error.URLError, TimeoutError) as e:
            err = e
        time.sleep(3 * (i + 1))
    raise RuntimeError(f"kwikship {path} failed after 3 tries: {err}")


def kwik_pages(brand, path, size_key, **q):
    first = kwik(brand, path, page=1, **{size_key: 100}, **q)
    pages = (first.get("meta") or {}).get("total_pages", 1)
    with ThreadPoolExecutor(3) as ex:
        rest = ex.map(lambda pg: kwik(brand, path, page=pg, **{size_key: 100}, **q).get("data") or [], range(2, pages + 1))
        return (first.get("data") or []) + [x for page in rest for x in page]


# KwikShip internal / display statuses -> the Velocity vocabulary the dashboard understands
KWIK_ST = {
    **dict.fromkeys(["new", "cancellation_requested"], "pending"),
    **dict.fromkeys(["to_be_picked", "picklist_generated", "label_generated", "packing_exempted", "packing_on_hold", "pickup_ready",
                     "ready_for_pickup", "manifestated", "out_for_pickup", "pickup_exemption", "pickup_rescheduled", "ready_to_ship",
                     "pickup_scheduled"], "ready_for_pickup"),
    **dict.fromkeys(["pickup_failed", "pickup_error"], "not_picked"),
    **dict.fromkeys(["pickup_completed", "in_transit", "reached_destination_hub", "reached_source_hub", "reached_at_destination_center",
                     "reached_at_seller_city", "delayed", "delivery_on_hold", "misrouted", "delivery_unattempted"], "in_transit"),  # panel counts unattempted as In Transit
    **dict.fromkeys(["undelivered", "delivery_attempted", "ndr_attempt_1", "ndr_attempt_2", "ndr_attempt_3"], "ndr_raised"),
    **dict.fromkeys(["rto_initiated", "return_initiated"], "rto_initiated"),
    **dict.fromkeys(["rto_out_of_delivery", "rto_out_for_delivery"], "rto_out_for_delivery"),
    **dict.fromkeys(["rto_ndr", "rto_delivery_error"], "rto_need_attention"),
    **dict.fromkeys(["lost", "damaged", "destroyed"], "lost"),
    **dict.fromkeys(["cancelled", "cancellation_initiated"], "cancelled"),
    "rto_cancelled": "rto_in_transit",
}


def kwik_day(con, brand, day):
    """One UTC day of KwikShip shipments as dashboard rows: shipments list (status, customer, EDD) +
    bulk tracking (products, last update) + NDR list (attempts), joined on AWB."""
    lo, hi = f"{day}T00:00:00.000Z", f"{day}T23:59:59.999Z"
    ships = {x["awb"]: x for x in kwik_pages(brand, "shipments", "per_page", **{"from": lo, "to": hi})}
    trk = {x["awb"]: x for x in kwik_pages(brand, "tracking/shipments/bulk", "limit", start_date=day, end_date=day)}
    ndr = {x["awb"]: x for x in kwik_pages(brand, "ndr", "per_page", **{"from": lo, "to": hi})}
    exts = list({(ships.get(a) or {}).get("order_id") or (trk.get(a) or {}).get("channel_order_id") for a in {*ships, *trk}} - {None})
    shop = {i: json.loads(d) for i, d in con.run("SELECT id, data FROM velocity.shopify WHERE brand=:b AND id = ANY(:i)", b=brand, i=exts)}
    names = {i: o["name"] for i, o in shop.items()}
    store = brands()[brand].get("shopify", {}).get("domain", "").replace(".myshopify.com", "")
    rows = []
    for awb in {*ships, *trk}:
        sh, t, n = ships.get(awb) or {}, trk.get(awb) or {}, ndr.get(awb) or {}
        raw = sh.get("status") or (t.get("current_order_shipment_status") or "").strip().lower().replace(" ", "_")
        st = KWIK_ST.get(raw, raw.replace("_", " ").strip().replace(" ", "_") or "pending")
        created, ext = sh.get("creation_datetime") or t.get("shipment_created_at"), sh.get("order_id") or t.get("channel_order_id")
        # ponytail: KwikShip only reports failed attempts (NDR); a delivered shipment counts one more. Upgrade via shipments/:awb history if exact counts matter.
        att = (n.get("ndr_attempt") or 0) + (st == "delivered")
        rows.append({
            # date = shipment creation: KwikShip's panel buckets by "Created On"
            "sid": f"KW{awb}", "awb": awb, "oid": names.get(ext) or ext, "ext": ext, "store": store, "date": created, "st": st, "sub": raw,
            "cod": (sh.get("payment_mode") or t.get("payment_method")) == "COD", "amt": float(t.get("order_total") or sh.get("total_amount") or 0),
            "carrier": sh.get("courier_name") or t.get("courier_name"), "zone": None, "att": att,
            "ndr": (n.get("reason") or f"NDR {n['ndr_status'].lower()}") if n else None, "rto": None,
            "reatt": n.get("ndr_status") in ("PENDING", "ACTION_FAILED"),
            "label": created,  # ponytail: no label time in KwikShip; AWB is created with the shipment, so "stuck" ages from creation
            "rto_awb": None, "edd": sh.get("estimated_delivery_date"), "dlv": t.get("shipment_updated_at") if st == "delivered" else None,
            "last": t.get("current_order_shipment_status"), "lastAt": t.get("shipment_updated_at"), "lastLoc": None,
            "name": sh.get("customer_name"), "phone": sh.get("customer_phone"), "email": None, "street": None, "city": None, "state": None,
            "zip": t.get("destination_pincode"),
            "items": [[x.get("sku"), x.get("product_name"), x.get("quantity") or 1, float(x.get("selling_price") or 0)] for x in t.get("products") or []],
            "wt": float(sh.get("weight") or 0), "wh": {}, "src": "kwikship",
        })
    return rows


# ---------- pull (unit of work = one brand × one UTC day, or a brand's Shopify orders/products) ----------

def paginate(path, tok, body, threads=2, with_total=False):
    # API caps a query at 10000 rows, so callers keep each window (one day) well under that
    first = post(path, {**body, "page": 1, "per_page": 100}, tok)
    total = first.get("meta", {}).get("total", 0)
    with ThreadPoolExecutor(threads) as ex:
        rest = ex.map(lambda p: post(path, {**body, "page": p, "per_page": 100}, tok).get("data", []), range(2, -(-total // 100) + 1))
        rows = first.get("data", []) + [r for page in rest for r in page]
    return (rows, total) if with_total else rows


def slim(a):
    ms = {m["milestone"]: m["milestone_at"] for m in a.get("shipment_milestones") or []}
    last = max(a.get("tracking_details") or [{}], key=lambda t: t.get("event_date_time") or "")
    o, addr = a.get("order") or {}, a.get("shipping_address") or {}
    wh = (a.get("pickup_warehouse") or {}).get("attributes") or {}
    pa = wh.get("pickup_address") or {}
    return {
        "sid": a.get("unique_id"), "awb": a.get("tracking_number"), "oid": o.get("display_id"), "ext": o.get("external_id"), "created": a.get("created_at"),
        "store": o.get("store_name"), "date": o.get("order_date"), "st": a.get("status"), "sub": a.get("sub_status"),
        "cod": a.get("is_cod"), "amt": float(a.get("total_price") or 0), "carrier": ((a.get("carrier") or {}).get("name") or "").strip() or None,
        "zone": a.get("zone"), "att": a.get("attempt_count"), "ndr": a.get("ndr_reason"), "rto": a.get("rto_reason"),
        "reatt": a.get("reattempt_allowed"), "label": a.get("label_download_time"), "rto_awb": a.get("rto_awb"),
        "edd": ms.get("expected_delivery_date") or ms.get("original_expected_delivery_date"), "dlv": ms.get("delivered"),
        "last": last.get("description"), "lastAt": last.get("event_date_time"), "lastLoc": last.get("last_location"),
        "name": addr.get("name"), "phone": addr.get("phone"), "email": addr.get("email"), "street": addr.get("street_address"),
        "city": addr.get("city"), "state": addr.get("state"), "zip": addr.get("zip"),
        "items": [[i.get("sku"), i.get("name"), i.get("quantity"), float(i.get("final_price") or i.get("price") or 0)] for i in a.get("items") or []],
        "wt": float((a.get("applicable_weight") or {}).get("value") or 0),
        "wh": {"id": wh.get("unique_id"), "name": wh.get("name"), "phone": wh.get("phone_number"),
               "street_address": pa.get("street_address"), "city": pa.get("city"), "state": pa.get("state"), "zip": pa.get("zip")},
    }


ORDERS_Q = """query($q: String!, $after: String) {
  orders(first: 250, after: $after, query: $q) {
    pageInfo { hasNextPage endCursor }
    nodes { legacyResourceId name createdAt cancelledAt displayFinancialStatus displayFulfillmentStatus tags
            totalPriceSet { shopMoney { amount } }
            fulfillments(first: 5) { trackingInfo { number } } }
  }
}"""
PRODUCTS_Q = """query($after: String) { productVariants(first: 250, after: $after) {
  pageInfo { hasNextPage endCursor } nodes { sku title legacyResourceId product { title } } } }"""


def utc_days(days):
    today = datetime.now(timezone.utc).date()
    return [(today - timedelta(d)).isoformat() for d in range(days)]


def ist_days(days):  # Velocity's panel buckets orders by IST order date, so Velocity day units do too
    today = datetime.now(IST).date()
    return [(today - timedelta(d)).isoformat() for d in range(days)]


ORDER_LI_Q = """query($ids: [ID!]!) { nodes(ids: $ids) { ... on Order { legacyResourceId
  lineItems(first: 10) { nodes { title variantTitle sku currentQuantity } } } } }"""


def attach_order_items(con, brand, orders, limit=200):
    """Line items of Shopify orders still waiting to ship (o["li"] = [[sku, "Product — Variant", qty]]). Those are the "not on Velocity"
    rows, which Velocity has never heard of and so can't name. Fetched once per order (25 per call, `limit` new orders per sync, so a
    backlog fills over a few syncs) and carried over from the stored row on later pulls, since a pull rewrites the whole order."""
    open_ = [o for o in orders if o["fs"] != "FULFILLED"]
    if not open_:
        return
    by_id = {o["id"]: o for o in open_}
    for i, li in con.run("SELECT id, (data::json)->>'li' FROM velocity.shopify WHERE brand=:b AND id = ANY(:i)", b=brand, i=list(by_id)):
        if li is not None:
            by_id[i]["li"] = json.loads(li)
    need = [o for o in open_ if "li" not in o][:limit]
    for k in range(0, len(need), 25):
        chunk = {o["id"]: o for o in need[k:k + 25]}
        try:
            nodes = shopify(brand, ORDER_LI_Q, {"ids": [f"gid://shopify/Order/{i}" for i in chunk]})["nodes"]
        except Exception:
            return  # next sync retries
        for n in nodes or []:
            if n and n.get("legacyResourceId") in chunk:
                chunk[n["legacyResourceId"]]["li"] = [
                    [li.get("sku"), li["title"] + ("" if not li.get("variantTitle") or li["variantTitle"] == "Default Title" else f" — {li['variantTitle']}"), li["currentQuantity"]]
                    for li in n["lineItems"]["nodes"] if li["currentQuantity"]]


TERMINAL = ("delivered", "rto_delivered", "cancelled", "lost", "rejected", "externally_fulfilled")
EV_FIELDS = ("ready_for_pickup_at", "in_transit_at", "delivered_at", "ndr_raised_at", "rto_initiated_at", "rto_delivered_at", "cancelled_at")
EV_HOURS = 2  # each events run re-reads the last 2 h (runs every 10 min), so a missed run or two costs nothing


def sync_open(con, brand, ships):
    """ship_open = the stored shipments that are not in a final state: the stale sweep's work list. Kept in step by every writer
    (pulls, events, webhook, sweep). Its own table because a column on `shipments` would mean a lock on the hottest table and
    a rewrite of every row; synced_at is only ever written by the sweep, so a sync never rewrites unchanged rows."""
    live = [(x["sid"], brand, ist_day(x["date"]), x.get("oid")) for x in ships if x["st"] not in TERMINAL]
    if live:
        upsert(con, "ship_open", ["sid", "brand", "day", "oid"], ["sid"], live)
    done = [x["sid"] for x in ships if x["st"] in TERMINAL]
    if done:
        con.run("DELETE FROM velocity.ship_open WHERE sid = ANY(:s)", s=done)


def ingest(con, brand, ships):
    """Stores Velocity shipments (the one place that does it) and returns what was stored."""
    ships = list({x["sid"]: x for x in ships if x["sid"]}.values())
    if brands()[brand].get("kwikship"):  # these orders actually shipped on KwikShip; the kw@ unit has the real row
        gone = [x["sid"] for x in ships if x["st"] == "externally_fulfilled"]
        if gone:  # it may have been stored earlier while still "pending" in Velocity
            con.run("DELETE FROM velocity.shipments WHERE sid = ANY(:s)", s=gone)
            con.run("DELETE FROM velocity.ship_open WHERE sid = ANY(:s)", s=gone)
        ships = [x for x in ships if x["st"] != "externally_fulfilled"]
    attach_shop_items(con, brand, ships)
    upsert(con, "shipments", ["sid", "brand", "day", "data"], ["sid"],
           [(s["sid"], brand, ist_day(s["date"]), json.dumps(s, ensure_ascii=False)) for s in ships])
    sync_open(con, brand, ships)
    return ships


def pull_unit(brand, unit, days=7):
    """unit: 'YYYY-MM-DD' (Velocity shipments of that IST order day) | 'ev@<date_field>' (shipments whose delivered_at, cancelled_at...
    fell in the last EV_HOURS, whatever their order date) | 'kw@YYYY-MM-DD' | 'shopify' (orders, last `days`) | 'shopify@YYYY-MM-DD' | 'products'.
    The slow Velocity/Shopify fetch comes first and the DB connection only after it: holding one of the pooler's ~15 slots
    through a 20-200 s fetch starved everything else."""
    t, con = time.time(), None
    try:
        if unit.startswith("kw@"):
            con = db()
            ships = kwik_day(con, brand, unit[3:])
            attach_shop_items(con, brand, ships)
            upsert(con, "shipments", ["sid", "brand", "day", "data"], ["sid"],
                   [(x["sid"], brand, ist_day(x["date"]), json.dumps(x, ensure_ascii=False)) for x in ships])
            n = len(ships)
        elif unit == "products":
            variants = shopify_pages(brand, PRODUCTS_Q, "productVariants")
            con = db()
            upsert(con, "products", ["brand", "sku", "title"], ["brand", "sku"],
                   # SKU-less variants are kept too (keyed "#<variant id>") so courier item names can be matched to Shopify titles
                   [(brand, v.get("sku") or f"#{v['legacyResourceId']}", v["product"]["title"] + ("" if v["title"] == "Default Title" else f" — {v['title']}"))
                    for v in variants])
            n = len(variants)
        elif unit.startswith("shopify"):  # 'shopify' = last `days`; 'shopify@YYYY-MM-DD' = that UTC day (backfills of big stores)
            day = unit.partition("@")[2]
            since = f"{day or utc_days(days)[-1]}T00:00:00Z"
            until = f" created_at:<{(datetime.fromisoformat(day) + timedelta(1)).date()}T00:00:00Z" if day else ""
            orders = [{"id": o["legacyResourceId"], "name": o["name"], "created": o["createdAt"], "can": o["cancelledAt"],
                       "fin": o["displayFinancialStatus"], "fs": o["displayFulfillmentStatus"], "tags": o["tags"],
                       "amt": float(o["totalPriceSet"]["shopMoney"]["amount"]),
                       "trk": [x["number"] for f in o["fulfillments"] for x in f["trackingInfo"] if x["number"]]}
                      for o in shopify_pages(brand, ORDERS_Q, "orders", {"q": f"created_at:>={since}{until}"})]
            con = db()
            attach_order_items(con, brand, orders)
            upsert(con, "shopify", ["brand", "id", "day", "data"], ["brand", "id"],
                   [(brand, o["id"], ist_day(o["created"]), json.dumps(o, ensure_ascii=False)) for o in orders])
            n = len(orders)
        elif unit.startswith("ev@"):
            now = int(time.time())
            raw = paginate("shipments", token(brand), {"date_field": unit[3:], "start_time": now - EV_HOURS * 3600, "end_time": now}, threads=1)
            con = db()
            n = len(ingest(con, brand, [slim(r["attributes"]) for r in raw]))
        else:
            start = int(datetime.fromisoformat(unit).replace(tzinfo=IST).timestamp())
            raw, total = paginate("shipments", token(brand), {"date_field": "order_date", "start_time": start, "end_time": start + DAY - 1}, with_total=True)
            con = db()
            ships = ingest(con, brand, [slim(r["attributes"]) for r in raw])
            n = len(ships)
            # drop rows Velocity no longer has for this day — only for a complete fetch of a settled (not today's) day,
            # since today's list keeps shifting under pagination as new orders arrive
            if 0 < total <= len(raw) and unit < datetime.now(IST).date().isoformat():  # a 0 total (e.g. auth trouble) never wipes a day
                keep = [x["sid"] for x in ships]
                con.run("DELETE FROM velocity.shipments WHERE brand=:b AND day=:d AND sid NOT LIKE 'KW%' AND NOT (sid = ANY(:s))", b=brand, d=unit, s=keep)
                con.run("DELETE FROM velocity.ship_open WHERE brand=:b AND day=:d AND NOT (sid = ANY(:s))", b=brand, d=unit, s=keep)
                mark_dirty(con, [unit])
    finally:
        if con:
            con.close()
    return {"brand": brand, "unit": unit, "rows": n, "secs": round(time.time() - t)}


def units(days, skip=0, kw_only=False):
    """skip > 0 = only re-pull older days (status refresh of days skip..days-1): shipments + that day's Shopify orders, no products.
    kw_only = just the KwikShip units (KwikShip has no webhooks, so its statuses need their own frequent refresh)."""
    out = []
    for b in velocity_brands():
        cfg = brands()[b]
        if kw_only:
            out += [(b, "kw@" + d) for d in utc_days(days)[skip:]] if cfg.get("kwikship") else []
            continue
        if cfg.get("api_key") or cfg.get("username"):
            out += [(b, d) for d in ist_days(days)[skip:]]
        if cfg.get("kwikship"):
            out += [(b, "kw@" + d) for d in utc_days(days)[skip:]]
        orders = "shopify" in cfg and not cfg["shopify"].get("skip_orders")  # skip_orders: app lacks read_orders scope
        if orders and skip:  # older windows: refresh those days' Shopify orders day by day
            out += [(b, "shopify@" + d) for d in utc_days(days)[skip:]]
        if orders and not skip:
            out += [(b, "shopify")]
        if "shopify" in cfg and not skip and days > 2:  # catalogue changes rarely; skip it in fast syncs
            out += [(b, "products")]
    return out


def mark_pulled(results):
    # event units re-read old orders by event time: they say nothing about how complete the order list is
    results = [r for r in results if not r["unit"].startswith("ev@")]
    ok_brands = {r["brand"] for r in results if "error" not in r} - {r["brand"] for r in results if "error" in r}
    con = db()
    try:
        for b in ok_brands:
            con.run("INSERT INTO velocity.pulls VALUES (:b, :t) ON CONFLICT (brand) DO UPDATE SET at=excluded.at", b=b, t=time.time())
        if ok_brands:  # a day's payload shows "not on Velocity" orders older than the last pull, so the newest days must notice a new pull time
            mark_dirty(con, ist_days(2))
    finally:
        con.close()


def log_sync(results):
    """One velocity.sync_log row per unit (14 days kept). run_units swallows every unit's exception into its result, so without this
    a failing sync leaves no trace at all. Never raises: logging must not break a sync."""
    if not results:
        return
    now = time.time()
    rows = [{"at": now, "brand": r["brand"], "unit": r["unit"], "n": r.get("rows"), "secs": r.get("secs"), "error": r.get("error")} for r in results]
    try:
        con = db()
        try:
            con.run("""INSERT INTO velocity.sync_log SELECT (x->>'at')::float8, x->>'brand', x->>'unit', (x->>'n')::int, (x->>'secs')::float8, x->>'error'
                FROM jsonb_array_elements(CAST(:j AS jsonb)) x""", j=json.dumps(rows))
            con.run("DELETE FROM velocity.sync_log WHERE at < :c", c=now - 14 * 86400)
        finally:
            con.close()
    except Exception as e:
        print(f"sync_log failed: {e}", file=sys.stderr, flush=True)


def run_units(fn, todo, workers):
    def safe(u):
        try:
            return fn(u)
        except Exception as e:  # one unit failing shouldn't stop the rest
            return {"brand": u[0], "unit": u[1], "error": str(e)[:300]}
    with ThreadPoolExecutor(workers) as ex:
        results = list(ex.map(safe, todo))
    mark_pulled(results)
    log_sync(results)
    return results


def pull(days):
    for r in run_units(lambda u: pull_unit(*u, days=days), units(days), 4):
        print(r, flush=True)


# ---------- dashboard data ----------

_titles = (0, {})


def product_titles(con):
    global _titles
    if time.time() - _titles[0] > 600:  # product catalogue barely changes; cache 10 min per process
        _titles = (time.time(), {(b, s): t for b, s, t in con.run("SELECT brand, sku, title FROM velocity.products")})
    return _titles[1]


_norm = lambda t: re.sub(r"[^a-z0-9]+", " ", (t or "").lower()).strip()
_by_name = (None, {})


def _name_match(cand, name):
    n = _norm(name)
    if len(n) < 8:
        return None
    if n in cand:
        return cand[n]
    # courier names are truncated/reworded: take the longest Shopify title it starts with (or that starts with it)
    hits = [k for k in cand if len(k) >= 8 and (n.startswith(k) or k.startswith(n))]
    return cand[max(hits, key=len)] if hits else None


def shop_title(titles, brand, sku, name, shop_items=None):
    """Product name from Shopify only: catalogue by SKU, then the Shopify order's own line items, then the catalogue
    matched by name. None if Shopify doesn't know it — the courier/invoice name is never used for display."""
    global _by_name
    if (brand, sku) in titles:
        return titles[(brand, sku)]
    if shop_items:
        by_sku = {i[0]: i[1] for i in shop_items if i[0]}
        if sku in by_sku:
            return by_sku[sku]
        hit = _name_match({_norm(i[1]): i[1] for i in shop_items}, name)
        if hit or len(shop_items) == 1:
            return hit or shop_items[0][1]
    if _by_name[0] is not titles:
        idx = {}
        for (b, _), t in titles.items():
            idx.setdefault(b, {}).setdefault(_norm(t), t)  # full "Product — Variant" first, so size/colour survive
            idx[b].setdefault(_norm(t.split(" — ")[0]), t.split(" — ")[0])
        _by_name = (titles, idx)
    return _name_match(_by_name[1].get(brand, {}), name)


def shopify_name(titles, brand, sku, name, shop_items=None):
    return shop_title(titles, brand, sku, name, shop_items) or ("Not in Shopify" + (f" · SKU {sku}" if sku else ""))


ORDER_ITEMS_Q = """query($ids: [ID!]!) { nodes(ids: $ids) { ... on Order { legacyResourceId
  lineItems(first: 20) { nodes { title variantTitle sku } } } } }"""


def attach_shop_items(con, brand, ships, limit=300):
    """For shipments whose items Shopify's catalogue can't name, store that order's Shopify line items on the row
    (r["shop_items"] = [[sku, "Product — Variant"], ...]). Only the unresolved few are looked up, 25 orders per call."""
    cfg = brands()[brand].get("shopify") or {}
    if not cfg or cfg.get("skip_orders"):
        return
    titles = product_titles(con)
    need = [r for r in ships if r.get("ext") and str(r["ext"]).isdigit()
            and any(shop_title(titles, brand, i[0], i[1]) is None for i in r.get("items") or [])][:limit]
    for k in range(0, len(need), 25):
        chunk = {str(r["ext"]): r for r in need[k:k + 25]}
        try:
            nodes = shopify(brand, ORDER_ITEMS_Q, {"ids": [f"gid://shopify/Order/{e}" for e in chunk]})["nodes"]
        except Exception:
            return  # names fall back to "Not in Shopify" this round; next sync retries
        for o in nodes or []:
            if o and o.get("legacyResourceId") in chunk:
                chunk[o["legacyResourceId"]]["shop_items"] = [
                    [li.get("sku"), li["title"] + ("" if not li.get("variantTitle") or li["variantTitle"] == "Default Title" else f" — {li['variantTitle']}")]
                    for li in o["lineItems"]["nodes"]]


def one_per_order(ships):
    """A re-shipped order has several Velocity shipments: the old AWB (cancelled in Velocity, but a stale row may still say otherwise)
    and the new one that is moving. Keep the newest live one as the order's row and hang the others on it as `hist`, so every count,
    queue and export sees the order once. Grouped by order AND items: a split order (two parcels, different products) stays two rows."""
    groups = {}
    for r in ships:
        key = None if str(r.get("sid", "")).startswith("KW") or not (r.get("ext") or r.get("oid")) else \
            (r.get("ext") or r.get("oid"), tuple(sorted((str(i[0]), i[2]) for i in r.get("items") or [])))
        groups.setdefault(key or r["sid"], []).append(r)
    out = []
    for g in groups.values():
        if len(g) > 1:
            g.sort(key=lambda r: (r["st"] not in ("cancelled", "rejected"), r.get("created") or "", r.get("lastAt") or ""))  # newest live last
            *old, top = g
            top["hist"] = [{k: o.get(k) for k in ("sid", "awb", "carrier", "st", "created", "lastAt")} for o in reversed(old)]
            g = [top]
        out += g
    return out


def dashboard_data(con, start, end):
    """Rows for orders placed start..end (IST dates, inclusive), with Shopify state + product titles joined."""
    titles, sheet, zones = product_titles(con), sheet_products(), pin_zones(con)
    pulls = dict(con.run("SELECT brand, at FROM velocity.pulls"))
    agg = lambda table: {b: json.loads(d) for b, d in con.run(
        f"SELECT brand, '[' || string_agg(data, ',') || ']' FROM velocity.{table} WHERE day BETWEEN :s AND :e GROUP BY brand", s=start, e=end)}
    all_ships, all_shop = agg("shipments"), agg("shopify")
    rows = []
    for brand in set(all_ships) | set(all_shop):
        ships, shop = all_ships.get(brand, []), {o["id"]: o for o in all_shop.get(brand, [])}
        seen = set()
        for r in ships:
            r["b"] = brand
            o = shop.get(r["ext"])
            r["sh"] = o and {"fs": o["fs"], "fin": o["fin"], "can": bool(o["can"]), "tags": o["tags"]}
            r["items"] = [i + [shopify_name(titles, brand, i[0], i[1], r.get("shop_items"))] for i in r["items"]]
            r["wh"] = {"id": (r.get("wh") or {}).get("id"), "name": (r.get("wh") or {}).get("name")}
            if r.get("src") == "kwikship" and not r.get("zone"):  # KwikShip reports no zone: use the one Velocity gives that pincode
                r["zone"] = zones.get(r.get("zip"))
            r["cost"] = ship_cost(r, sheet, zones)
            seen.add(r["ext"])
        ships = one_per_order(ships)
        store = brands().get(brand, {}).get("shopify", {}).get("domain", "").replace(".myshopify.com", "")
        # Shopify orders Velocity never received — only those placed before this brand's last pull
        cutoff = datetime.fromtimestamp(pulls.get(brand, 0), timezone.utc).isoformat()
        ships += [{"b": brand, "st": "not_on_velocity", "oid": o["name"], "ext": o["id"], "store": store, "date": o["created"],
                   "amt": o["amt"], "cod": o["fin"] in ("PENDING", "PARTIALLY_PAID"),
                   "items": [[s, t, q, 0, titles.get((brand, s)) or t] for s, t, q in o.get("li") or []],
                   "sh": {"fs": o["fs"], "fin": o["fin"], "can": bool(o["can"]), "tags": o["tags"]}}
                  for o in shop.values() if o["id"] not in seen and o["created"].replace("Z", "+00:00") < cutoff]
        if brand in (last := kwik_last_day(con)):
            ships = drop_kwik_mirrors(ships, last[brand])
        rows += ships
    return rows


_kw = (0, {})


def kwik_last_day(con):
    """Last day each brand had a KwikShip shipment stored (cached 10 min). Brands that stopped using KwikShip are Velocity-only after it."""
    global _kw
    if time.time() - _kw[0] > 600:
        _kw = (time.time(), dict(con.run("SELECT brand, max(day) FROM velocity.shipments WHERE sid >= 'KW' AND sid < 'KX' GROUP BY brand")))
    return _kw[1]


def drop_kwik_mirrors(ships, last):
    """While a brand shipped via KwikShip, its orders also sat in Velocity as pending/rejected/cancelled and never shipped there, so only
    Velocity shipments that actually moved are kept (KwikShip has the real ones). Orders after `last` were Velocity-only: all real."""
    return [r for r in ships if r.get("src") == "kwikship" or r["st"] not in ("pending", "cancelled", "rejected") or ist_day(r["date"]) > last]


def full_rows(con, sids):
    """Full rows (customer, scans, reasons…) for the shipments on screen; same shape as dashboard_data rows."""
    titles = product_titles(con)
    ships = [dict(json.loads(d), b=b) for b, d in con.run("SELECT brand, data FROM velocity.shipments WHERE sid = ANY(:s)", s=list(sids))]
    shop = {(b, i): json.loads(d) for b, i, d in con.run(  # brand first: the key is (brand, id), so id alone is a full table scan
        "SELECT brand, id, data FROM velocity.shopify WHERE brand = ANY(:b) AND id = ANY(:e)",
        b=list({r["b"] for r in ships}), e=[r["ext"] for r in ships if r.get("ext")])}
    for r in ships:
        o = shop.get((r["b"], r.get("ext")))
        r["sh"] = o and {"fs": o["fs"], "fin": o["fin"], "can": bool(o["can"]), "tags": o["tags"]}
        r["items"] = [i + [shopify_name(titles, r["b"], i[0], i[1], r.get("shop_items"))] for i in r["items"]]
        r["wh"] = {"id": (r.get("wh") or {}).get("id"), "name": (r.get("wh") or {}).get("name")}
    return ships


# Compact rows for the browser: 90 days is ~500k shipments, far too much as full JSON objects.
# Strings that repeat are dictionary-coded, timestamps are epoch minutes; the dashboard decodes these
# back into row objects and fetches full_rows() only for the rows it actually shows.
LITE = ["sid", "b", "st", "date", "amt", "cod", "carrier", "label", "lastAt", "edd", "dlv", "reatt", "att", "ndr",
        "awb", "ext", "oid", "store", "sh", "whid", "phone", "items", "zip", "city", "state", "zone", "cost", "hist"]
DICT = {"b", "st", "carrier", "store", "sh", "whid", "ndr", "city", "state", "zone"}
TIME = {"date", "label", "lastAt", "edd", "dlv"}


def lite(rows):
    dicts = {k: {} for k in [*DICT, "sku", "t"]}
    code = lambda k, v: None if v is None else dicts[k].setdefault(v, len(dicts[k]))

    def mins(t):
        try:
            return int(datetime.fromisoformat(t.replace("Z", "+00:00")).timestamp() // 60) if t else None
        except ValueError:
            return None

    def cell(r, k):
        v = r.get(k)
        if k == "sh":
            return code(k, json.dumps(v, sort_keys=True)) if v else None
        if k == "whid":
            return code(k, (r.get("wh") or {}).get("id"))
        if k == "items":
            return [[code("sku", i[0]), i[2], code("t", i[4])] for i in v or []]
        if k in TIME:
            return mins(v)
        return code(k, v) if k in DICT else v
    out = [[cell(r, k) for k in LITE] for r in rows]
    return {"cols": LITE, "dicts": {k: list(d) for k, d in dicts.items()}, "rows": out}


# ---------- day cache: each IST day's /data payload, built ahead and stored gzipped ----------
# Building a day from the raw rows takes 3–8 s; serving the stored payload takes a few hundred ms. Writes mark their day
# dirty (upsert, webhook, deletes); /cache-sync rebuilds dirty days every minute, so the dashboard never waits on them.

CACHE_VERSION = "4"  # bump when lite() / dashboard_data() output changes: every cached day gets rebuilt
CACHE_DAYS = 90
now_ms = lambda: int(time.time() * 1000)


def mark_dirty(con, days):
    days = sorted(d for d in set(days) if d)
    if days:
        # A day that is already dirty and not yet claimed by a build keeps its flag: the build starts after this write, so it will include
        # it. Without this every webhook (~5/s) rewrote the same row and queued on its lock. UPDATE ... WHERE and ON CONFLICT DO NOTHING
        # lock nothing they skip (ON CONFLICT DO UPDATE would lock the row even when its WHERE is false, serialising every webhook).
        con.run("""WITH u AS (UPDATE velocity.daycache SET dirty = :t WHERE day = ANY(CAST(:d AS text[]))
              AND NOT (dirty > built AND building IS NULL) RETURNING day)
            INSERT INTO velocity.daycache (day, built, dirty) SELECT d, 0, :t FROM unnest(CAST(:d AS text[])) AS d ON CONFLICT (day) DO NOTHING""",
            d=days, t=now_ms())


def build_day(con, day):
    """Builds and stores one day's gzipped payload. `built` is the start time, so a write during the build keeps it dirty."""
    t = now_ms()
    gz = gzip.compress(json.dumps(lite(dashboard_data(con, day, day)), ensure_ascii=False).encode(), 6)
    con.run("""INSERT INTO velocity.daycache (day, built, dirty, building, gz) VALUES (:d, :t, 0, NULL, :g)
        ON CONFLICT (day) DO UPDATE SET built = excluded.built, building = NULL, gz = excluded.gz""", d=day, t=t, g=gz)
    return t, gz


def cache_fingerprint(con):
    """Changes when every day's payload must be rebuilt: new code, product names, the pincode map or sheet weights."""
    prod = con.run("SELECT md5(string_agg(brand || sku || title, ',' ORDER BY brand, sku)) FROM velocity.products")[0][0]
    pins = con.run("SELECT count(*) FROM velocity.zones")[0][0]
    return hashlib.md5(f"{CACHE_VERSION}|{prod}|{pins}|{json.dumps(sheet_products(), sort_keys=True)}".encode()).hexdigest()


def cache_sync(con, build, workers=3):  # same reason: each build is one long read; steady state is 1-2 days
    """Every minute: rebuild the last CACHE_DAYS IST days that are new or changed (all of them when the fingerprint
    moves), newest first. `build(day)` runs one day in its own function call."""
    t0, want = now_ms(), ist_days(CACHE_DAYS)
    fp = cache_fingerprint(con)
    if (con.run("SELECT v FROM velocity.kv WHERE k = 'cache_fp'") or [[None]])[0][0] != fp:
        mark_dirty(con, want)
        con.run("INSERT INTO velocity.kv VALUES ('cache_fp', :v) ON CONFLICT (k) DO UPDATE SET v = excluded.v", v=fp)
    mark_dirty(con, set(want) - {d for (d,) in con.run("SELECT day FROM velocity.daycache WHERE day = ANY(:d)", d=want)})
    # claim the work so an overlapping run (previous minute still busy) doesn't build the same days twice
    # today rebuilds every minute; webhooks keep touching older days too (yesterday included), so those rebuild at most every 10 min.
    # Each build reads a whole day of shipments (the heaviest query there is): a second "live" day doubled that load for little freshness.
    todo = sorted((d for (d,) in con.run("""UPDATE velocity.daycache SET building = :t WHERE day = ANY(:d)
        AND (gz IS NULL OR (dirty > built AND (day >= :live OR built < :settled))) AND (building IS NULL OR building < :stale)
        RETURNING day""", d=want, t=t0, live=want[0], settled=t0 - 600_000, stale=t0 - 300_000)), reverse=True)
    errors = []
    with ThreadPoolExecutor(workers) as ex:
        list(ex.map(lambda d: _try(lambda x: build(x[0]), (d,), errors), todo))
    return {"rebuilt": len(todo) - len(errors), "errors": errors[:5], "secs": round((now_ms() - t0) / 1000)}


def recon(con, brand, days, skip=1):
    """Per settled IST day: Velocity's shipment count vs ours. One call per day (two for KwikShip brands), paced."""
    kw, out = bool(brands()[brand].get("kwikship")), []
    for d in ist_days(days)[max(skip, 1):]:
        start = int(datetime.fromisoformat(d).replace(tzinfo=IST).timestamp())
        body = {"date_field": "order_date", "start_time": start, "end_time": start + DAY - 1, "page": 1, "per_page": 1}
        n = post("shipments", body, token(brand))["meta"]["total"]
        if kw:  # externally_fulfilled mirrors aren't stored for KwikShip brands
            n -= post("shipments", {**body, "granular_status": ["externally_fulfilled"]}, token(brand))["meta"]["total"]
        mine = con.run("SELECT count(*) FROM velocity.shipments WHERE brand=:b AND day=:d AND sid NOT LIKE 'KW%'", b=brand, d=d)[0][0]
        out.append({"day": d, "velocity": n, "db": mine})
        time.sleep(0.5)
    return out


def meta(con, tm=None):
    def q(name, sql, **kw):  # tm collects per-statement ms for the Server-Timing header
        t0 = time.time()
        r = con.run(sql, **kw)
        if tm is not None:
            tm.append(f"{name};dur={1000 * (time.time() - t0):.0f}")
        return r
    lo, hi = q("range", "SELECT MIN(day), MAX(day) FROM velocity.shipments")[0]
    built = dict(q("built", "SELECT day, built FROM velocity.daycache WHERE gz IS NOT NULL AND day >= :d", d=ist_days(CACHE_DAYS + 5)[-1]))
    return {"pulled": dict(q("pulls", "SELECT brand, at FROM velocity.pulls")), "range": [lo, hi], "brands": velocity_brands(),
            "built": built}  # per day: version of its cached payload; the browser keeps a day until this changes


# ---------- stale sweep + health ----------
# Safety net for anything the webhook, the order-day pulls and the event pulls all missed: re-reads every non-final shipment from
# Velocity, oldest check first, a few hundred per run. A row stays in velocity.ship_open until a writer sees it final.

SWEEP_DAYS = 91  # same horizon as the day cache
STALE_DAYS = 3   # younger orders are re-pulled every few minutes anyway


def sweep_seed(con, budget=60):
    """One-time fill of ship_open from rows stored before it existed, newest day first, one day per statement (never one big scan).
    Text matching on the stored json.dumps() rows, like remit_sync: parsing every row's JSON would take minutes."""
    t0, today = time.time(), datetime.now(IST).date()
    lo = (today - timedelta(SWEEP_DAYS)).isoformat()
    day = (con.run("SELECT v FROM velocity.kv WHERE k = 'sweep_seed'") or [(None,)])[0][0] or (today - timedelta(1)).isoformat()
    final = " AND ".join(f"data NOT LIKE '%\"st\": \"{s}\"%'" for s in TERMINAL)
    seeded = 0
    while day >= lo and time.time() - t0 < budget:
        con.run("INSERT INTO velocity.ship_open (sid, brand, day, oid) SELECT sid, brand, day, substring(data from '\"oid\": \"([^\"]+)\"') "
                "FROM velocity.shipments WHERE day = :d AND sid NOT LIKE 'KW%' AND " + final + " ON CONFLICT (sid) DO NOTHING", d=day)
        day = (datetime.fromisoformat(day) - timedelta(1)).date().isoformat()
        seeded += 1
        con.run("INSERT INTO velocity.kv VALUES ('sweep_seed', :v) ON CONFLICT (k) DO UPDATE SET v = excluded.v", v=day)
    return seeded, day < lo


def sweep_fetch(brand, oids):
    """Every Velocity shipment of these orders (a re-shipped order has several), by exact order display id."""
    tok, ships, page = token(brand), [], 1
    while True:
        r = post("shipments", {"order_display_id": oids, "page": page, "per_page": 100}, tok, tries=2)
        ships += [slim(x["attributes"]) for x in r.get("data", [])]
        if page * 100 >= (r.get("meta") or {}).get("total", 0) or page >= 5:
            break
        page += 1
        time.sleep(1)
    if len(oids) >= 5 and not {s["oid"] for s in ships} & set(oids):
        raise RuntimeError(f"{brand}: order_display_id filter matched none of {len(oids)} orders: filter name or id format is wrong")
    return ships


def stale_sweep(con, budget=240, batch=40, per_run=600):
    """Re-checks the non-final shipments older than STALE_DAYS, never-checked first, then the longest unchecked, newest orders first.
    Time-boxed and resumable like remit_sync: whatever is not reached this run is first in line for the next."""
    t0, today = time.time(), datetime.now(IST).date()
    seeded, seed_done = sweep_seed(con)
    con.run("DELETE FROM velocity.ship_open WHERE day < :lo", lo=(today - timedelta(SWEEP_DAYS)).isoformat())
    todo = con.run("SELECT brand, oid, sid FROM velocity.ship_open WHERE day <= :c ORDER BY synced_at NULLS FIRST, day DESC LIMIT :n",
                   c=(today - timedelta(STALE_DAYS)).isoformat(), n=per_run)
    by = {}
    for b, oid, sid in todo:
        by.setdefault(b, {}).setdefault(oid, []).append(sid)
    jobs = []  # batches interleaved across brands, so one big brand can't starve the rest
    for k in range(0, max((len(o) for o in by.values()), default=0), batch):
        for b, o in by.items():
            ids = list(o)[k:k + batch]
            if ids and b in velocity_brands() and velocity_api(b):
                jobs.append((b, ids, [s for i in ids for s in o[i]]))
    out = {"seeded_days": seeded, "seed_done": seed_done, "queued": len(todo), "batches": 0, "refreshed": 0, "errors": []}
    for b, ids, sids in jobs:
        if time.time() - t0 > budget - 100:  # one call can take 90 s: stop early enough to answer before the function limit
            break
        try:
            real = [i for i in ids if i]  # rows stored without an order id can't be looked up; they are marked checked below
            ships = sweep_fetch(b, real) if real else []
            if ships:
                ingest(con, b, ships)
        except Exception as e:
            out["errors"].append(str(e)[:200])
            if "403" in str(e) or "429" in str(e):  # rate limited: stop hammering, the next run starts where this one ended
                break
            continue
        con.run("UPDATE velocity.ship_open SET synced_at = :t WHERE sid = ANY(:s)", t=time.time(), s=sids)
        out["batches"] += 1
        out["refreshed"] += len(sids)
        time.sleep(1)
    out["secs"] = round(time.time() - t0)
    log_sync([{"brand": "*", "unit": "sweep", "rows": out["refreshed"], "secs": out["secs"], "error": "; ".join(out["errors"][:3]) or None}])
    return out


def health(con):
    """Is the sync keeping up? Per brand: last good run and errors (24 h) per kind of unit, and how many non-final shipments have not
    had a scan for STALE_DAYS (some are genuinely stuck parcels; the point is that this number must not grow)."""
    now, units_ = time.time(), {}
    for b, kind, last_ok, errs, calls, last_err, err_at in con.run(r"""SELECT brand, CASE WHEN unit LIKE 'kw@%' THEN 'kwikship' WHEN unit LIKE 'shopify%' THEN 'shopify'
          WHEN unit = 'products' THEN 'products' WHEN unit LIKE 'ev@%' THEN 'events' WHEN unit = 'sweep' THEN 'sweep' ELSE 'shipments' END AS kind,
          max(at) FILTER (WHERE error IS NULL), count(*) FILTER (WHERE error IS NOT NULL), count(*),
          (array_agg(error ORDER BY at DESC) FILTER (WHERE error IS NOT NULL))[1], max(at) FILTER (WHERE error IS NOT NULL)
        FROM velocity.sync_log WHERE at > :s GROUP BY 1, 2""", s=now - 86400):
        units_.setdefault(b, {})[kind] = {"last_ok_min_ago": None if last_ok is None else round((now - last_ok) / 60), "errors_24h": errs, "runs_24h": calls,
                                          "last_error": (last_err or "")[:240] or None, "last_error_min_ago": None if err_at is None else round((now - err_at) / 60)}
    stale = {b: {"open": n, "no_scan_for_3d": old, "no_scan_time": none} for b, n, old, none in con.run(r"""
        WITH x AS (SELECT o.brand, CASE WHEN m ~ '^\d{4}-\d\d-\d\dT' THEN m::timestamptz END AS la
            FROM velocity.ship_open o JOIN velocity.shipments s ON s.sid = o.sid, LATERAL (SELECT substring(s.data from '"lastAt": "([^"]+)"') AS m) l)
        SELECT brand, count(*), count(*) FILTER (WHERE la < now() - interval '3 days'), count(*) FILTER (WHERE la IS NULL) FROM x GROUP BY brand""")}
    seed = (con.run("SELECT v FROM velocity.kv WHERE k = 'sweep_seed'") or [(None,)])[0][0]
    return {"at": now, "sweep_seed_next_day": seed, "sweep_seed_done": bool(seed) and seed < (datetime.now(IST).date() - timedelta(SWEEP_DAYS)).isoformat(),
            "brands": {b: {"stale": stale.get(b, {}), "units": units_.get(b, {})} for b in sorted({*units_, *stale})}}


# ---------- COD remittance: per-AWB from Velocity, totalled per payout (UTR) for bank reconciliation ----------

def remit_sync(con, budget=240, days=45):
    """Checks delivered COD shipments with Velocity's cod-remittance (100 AWBs per call). A paid AWB (UTR set) is final
    and never re-checked; an unpaid one is re-checked after 3h. Runs until the time budget, so a backfill spans a few crons."""
    t0, now = time.time(), datetime.now(IST)
    if (con.run("SELECT backlog FROM velocity.remit_state WHERE id=1") or [(None,)])[0][0] == 0:
        days = 20  # backfill done: only recent orders can still turn into new deliveries
    # Plain-text match on the stored json.dumps() rows: parsing every row's JSON made this scan take minutes.
    todo = con.run("""SELECT s.brand, s.awb FROM (
          SELECT brand, substring(data from '"awb": "([^"]+)"') AS awb FROM velocity.shipments
          WHERE day >= :c AND sid NOT LIKE 'KW%' AND data LIKE '%"st": "delivered"%' AND data LIKE '%"cod": true%') s
        LEFT JOIN velocity.remit r ON r.awb = s.awb
        WHERE s.awb IS NOT NULL AND (r.awb IS NULL OR (r.utr IS NULL AND r.checked < :stale))
        ORDER BY r.checked NULLS FIRST""", c=(now - timedelta(days)).strftime("%Y-%m-%d"), stale=time.time() - 3 * 3600)
    by = {}
    for b, a in todo:
        by.setdefault(b, []).append(a)
    batches = [(b, a[i:i + 100]) for b, a in by.items() if b in velocity_brands() for i in range(0, len(a), 100)]

    def one(job):
        b, awbs = job
        got = {x["tracking_number"]: x for x in post("cod-remittance", {"awbs": awbs}, token(b), tries=2).get("data") or []}
        return [(a, b, (got.get(a) or {}).get("delivery_date"), str((got.get(a) or {}).get("cod_amount") or 0),
                 (got.get(a) or {}).get("remittance_date"), (got.get(a) or {}).get("utr_no"), str(time.time())) for a in awbs]
    done, errors = 0, []
    with ThreadPoolExecutor(4) as ex:  # ponytail: 4 parallel calls; raise if Velocity allows more
        for i in range(0, len(batches), 40):
            if time.time() - t0 > budget:
                break
            rows = []
            for r in ex.map(lambda j: _try(one, j, errors), batches[i:i + 40]):
                rows += r
            con.run("""INSERT INTO velocity.remit SELECT a, b, d, c::float8, r, u, k::float8
                FROM unnest(CAST(:a AS text[]), CAST(:b AS text[]), CAST(:d AS text[]), CAST(:c AS text[]), CAST(:r AS text[]), CAST(:u AS text[]), CAST(:k AS text[])) AS t(a, b, d, c, r, u, k)
                ON CONFLICT (awb) DO UPDATE SET brand=excluded.brand, dlv=excluded.dlv, cod=excluded.cod, rdate=excluded.rdate, utr=excluded.utr, checked=excluded.checked""",
                    **{k: [r[j] for r in rows] for j, k in enumerate("abdcruk")}) if rows else None
            done += len(rows)
    con.run("INSERT INTO velocity.remit_state VALUES (1, :t, :n) ON CONFLICT (id) DO UPDATE SET at=excluded.at, backlog=excluded.backlog",
            t=time.time(), n=len(todo) - done)
    return {"checked": done, "left": len(todo) - done, "errors": errors[:5], "secs": round(time.time() - t0)}


def _try(fn, job, errors):
    try:
        return fn(job)
    except Exception as e:
        errors.append(f"{job[0]}: {str(e)[:200]}")
        return []


def remittance(con, start, end):
    """Paid COD remittances (one row per brand + UTR) with remittance date start..end, plus sync freshness."""
    rows = con.run("""SELECT brand, rdate, utr, count(*), round(sum(cod)::numeric * 100)::bigint FROM velocity.remit
        WHERE rdate BETWEEN :s AND :e AND utr IS NOT NULL GROUP BY brand, rdate, utr ORDER BY rdate, brand""", s=start, e=end)
    state = (con.run("SELECT at, backlog FROM velocity.remit_state WHERE id=1") or [(None, None)])[0]
    return {"remittances": [{"brand": b, "date": d, "utr": u, "awbs": n, "paise": p} for b, d, u, n, p in rows],
            "synced": state[0], "backlog": state[1]}  # backlog: delivered COD AWBs still to check after the last sync


# ---------- expected shipping cost per order (ops team's model, Nov-2026) ----------
# Forward charge on every order, RTO charge on 45% of COD and 5% of prepaid orders, COD charge on the 55% of COD orders
# that get delivered, all + 18% GST; no waiting for the final status. Parcel weight = sum over the order's items of the
# weight typed in the P&L sheet (already the higher of dead and volumetric, in grams).

COD_RTO, PREPAID_RTO, GST = 0.45, 0.05, 1.18
INF = float("inf")
# Own Delhivery account (Acoustika contract, B2C Standard surface, from 01-Aug-2026): (band ends at g, slab g, ₹ per slab
# for zones A B C D E F). The contract splits C and D into C1/C2 and D1/D2; Velocity reports only C or D, so those
# columns are the average of the two (ops team's call).
DLV = {
    "fwd": [(250, 250, (21, 24, 25, 27, 32, 32)), (600, 350, (5, 4, 6, 7, 4, 4)), (1100, 500, (14, 10, 13, 16, 24, 24)),
            (1500, 400, (10, 14, 18, 17, 27, 27)), (2000, 500, (1, 10, 16, 23, 26, 34)), (3000, 1000, (21, 22, 15, 22, 36, 54)),
            (5000, 2000, (35, 24, 24, 23.5, 4, 2)), (INF, 1000, (24, 27, 33, 39, 53, 58))],
    "rto": [(250, 250, (15, 17, 17, 19, 23, 23)), (600, 350, (5, 5, 9, 12, 12, 12)), (1100, 500, (11, 13, 12.5, 18.5, 19, 19)),
            (1500, 400, (14, 14, 16, 16, 24, 28)), (2000, 500, (3, 11, 13, 13, 19, 21)), (3000, 1000, (22, 27, 31, 35.5, 47, 52)),
            (5000, 2000, (28, 22, 19, 19, 3, 2)), (INF, 1000, (19, 22, 26.5, 31.5, 42, 42))],
}
# GoKwik KwikShip Surface (every Sahidukan KwikShip order, whatever the courier): 250 g, each further 250 g, and the
# "1kg" line = the whole price of a 1 kg parcel; above 1 kg that price per kg. Zones A–E only; COD ₹21 flat.
GOKWIK = {"fwd": ((21, 24, 25, 27, 32), (5, 5, 6, 7, 4), (40, 45, 46, 57, 60)),
        "rto": ((15, 17, 17, 19, 23), (5, 5, 9, 12, 12), (31, 35, 39, 49.5, 54))}


def card(slab, fwd_base, fwd_add, rto_base, rto_add, cod, cod_pct, surcharge=0):
    return {"slab": slab, "fwd": (fwd_base, fwd_add), "rto": (rto_base, rto_add), "cod": (cod, cod_pct), "sur": surcharge}


NA, SIX, FOUR = None, (lambda x: (x,) * 6), (lambda x: (x,) * 4 + (None, None))
# Velocity rate cards (Sahidukan's panel screenshots, the same for every brand) and the Delhivery rates Velocity mailed
# on 9-Oct (not in the panel yet): per zone A–F (None = not served); COD = ₹ or % of order value, whichever is higher;
# Amazon, DTDC road and Ekart add 5% on freight.
CARDS = {
    "delhivery 0.5": card(500, (26, 28, 31, 34, 36, 36), (26, 28, 31, 34, 36, 36), (20, 22, 26, 32, 35, 35), (20, 22, 26, 32, 35, 35), 21, 1.5),
    "delhivery 0.25": card(250, (21, 24, 25, 27, 32, 32), (21, 24, 25, 27, 32, 32), (15, 17, 17, 19, 23, 23), (15, 17, 17, 19, 23, 23), 21, 1.5),
    "ekart": card(500, (23, 25.3, 29, 30, 35, 35), (23, 25.3, 29, 30, 35, 35), (23, 25, 29, 30, 35, 35), (23, 25, 29, 30, 35, 35), 24, 1.5, 0.05),
    "amazon 0.25": card(250, (19.7, 22, 23, 26, 31, 32), None, (19.7, 22, 23, 26, 31, 32), None, 23, 1.5, 0.05),
    "amazon 0.5": card(500, SIX(32), SIX(30), SIX(29), SIX(29), 24, 1.5, 0.05),
    "pikndel ndd": card(500, FOUR(22), FOUR(16.5), FOUR(18.7), FOUR(14.3), 20.9, 1.7),
    "pikndel sdd": card(500, FOUR(30.8), FOUR(20.9), FOUR(25.3), FOUR(17.6), 20.9, 1.7),
    "blitz ndd": card(500, (30.92, 38.65, 60.74, 60.74, NA, NA), (28.71, 34.23, 58.53, 58.53, NA, NA),
                      (30.92, 38.65, 60.74, 60.74, NA, NA), (28.71, 34.23, 58.53, 58.53, NA, NA), 24.2, 1.75),
    "blitz sdd": card(500, (35.34, NA, NA, NA, NA, NA), (32.03, NA, NA, NA, NA, NA), (35.34, NA, NA, NA, NA, NA), (32.03, NA, NA, NA, NA, NA), 24.2, 1.75),
    "shadowfax": card(500, (29.9, 31.2, 40.3, 46.8, 59.8, 59.8), (27.3, 32.5, 37.7, 41.6, 53.3, 53.3),
                      (23.92, 24.96, 32.24, 37.44, 47.84, 47.84), (21.84, 26, 30.16, 33.28, 42.64, 42.64), 28.6, 1.63),
    "bluedart air": card(500, (49.88, 57.76, 70.66, 74.82, 103.91, 103.91), (46.44, 54.03, 64.43, 68.58, 93.52, 93.52),
                         (49.88, 57.76, 70.66, 74.82, 103.91, 103.91), (46.44, 54.03, 64.43, 68.58, 93.52, 93.52), 39, 1.95),
    "bluedart road": card(500, (43.88, 47.13, 52, 56.88, 68.25, 68.25), (40.63, 43.88, 48.75, 53.63, 63.38, 63.38),
                          (43.88, 47.13, 52, 56.88, 68.25, 68.25), (40.63, 43.88, 48.75, 53.63, 63.38, 63.38), 39, 1.56),
    "dtdc air": card(500, (26, 39, 52, 52, 68.9, 68.9), (19.5, 32.5, 41.6, 45.5, 52, 52),
                     (18.2, 27.3, 36.4, 36.4, 48.23, 48.23), (14.3, 23.4, 28.6, 31.85, 36.4, 36.4), 26, 1.56),
    "dtdc road": card(500, (23, 25, 29, 30, 30, 35), (23, 25, 29, 30, 30, 35), (23, 25, 29, 30, 30, 35), (23, 25, 29, 30, 30, 35), 24, 1.5, 0.05),
    "dtdc 0.25": card(250, (23.4, 27.3, 28.6, 29.9, 37.7, 37.7), (16.9, 19.5, 20.8, 22.1, 27.3, 27.3),
                      (20.8, 28.6, 29.9, 32.5, 45.5, 45.5), (20.8, 28.6, 29.9, 32.5, 45.5, 45.5), 28.6, 1.69),
    "xpressbees": card(500, (32.5, 36.4, 41.6, 44.2, 62.4, 62.4), (27.3, 31.2, 32.5, 36.4, 55.9, 55.9),
                       (29.25, 32.76, 37.44, 39.78, 56.16, 56.16), (24.57, 28.08, 29.25, 32.76, 50.31, 50.31), 32.5, 1.69),
}
CARRIER_CARD = {  # Velocity carrier name (lower case, single spaces) -> rate card, as confirmed by the ops team
    "delhivery standard": "delhivery 0.5", "delhivery express": "delhivery 0.5", "delhivery standard 250g": "delhivery 0.25",
    "ekart standard": "ekart", "amazon standard 250g": "amazon 0.25", "amazon transportation": "amazon 0.5",
    "pikndel ndd": "pikndel ndd", "pikndel sdd": "pikndel sdd", "blitz ndd": "blitz ndd", "blitz sdd": "blitz sdd",
    "shadowfax standard": "shadowfax", "bluedart air": "bluedart air", "bluedart standard": "bluedart road",
    "dtdc express": "dtdc air", "dtdc standard": "dtdc road", "dtdc standard 250g": "dtdc 0.25", "xpressbees standard": "xpressbees"}
MAIN_CARD = {"Skiip": "own", "Swiings": "own", "Wishluck": "own", "Sahidukan": "kwikship"}  # no courier yet; else "delhivery 0.5"
OWN_DELHIVERY = re.compile(r"di?a?rect\s*delhivery", re.I)  # Velocity carrier name of the own Delhivery account ("Diarect" on Wishluck)


def slab_rate(bands, grams, zone):
    cost, lo = 0, 0
    for hi, step, rate in bands:
        if grams > lo:
            cost += -(-(min(grams, hi) - lo) // step) * rate[zone]
        lo = hi
    return cost


def freight(r, grams, zone):
    """(forward, RTO, COD charge) in ₹ before GST on this order's courier; None if that courier has no rate for the zone."""
    amt, carrier = r.get("amt") or 0, " ".join((r.get("carrier") or "").lower().split())
    name = ("kwikship" if r.get("src") == "kwikship" else "own" if OWN_DELHIVERY.search(carrier)
            else CARRIER_CARD.get(carrier) if carrier else MAIN_CARD.get(r["b"], "delhivery 0.5"))
    if name == "own":
        return slab_rate(DLV["fwd"], grams, zone), slab_rate(DLV["rto"], grams, zone), max(21, 0.015 * amt)
    if name == "kwikship":
        if zone > 4:
            return None  # GoKwik's card has no zone F
        line = lambda base, add, kg: base[zone] + -(-(max(grams, 250) - 250) // 250) * add[zone] if grams <= 750 else -(-grams // 1000) * kg[zone]
        return line(*GOKWIK["fwd"]), line(*GOKWIK["rto"]), 21
    if name == "amazon 0.25" and grams > 250:
        name = "amazon 0.5"  # the 250 g card has no additional slab (ops team's call)
    c = CARDS.get(name)
    if not c or c["fwd"][0][zone] is None:
        return None
    n = -(-grams // c["slab"])
    slabs = lambda base, add: (base[zone] + ((n - 1) * add[zone] if n > 1 else 0)) * (1 + c["sur"])
    return slabs(*c["fwd"]), slabs(*c["rto"]), max(c["cod"][0], c["cod"][1] / 100 * amt)


def ship_cost(r, sheet, zones):
    """Expected ₹ incl. GST to ship this order; None when an item has no weight in the sheet, the zone is unknown, or
    the courier has no rate for it — those orders stay out of the average."""
    g = billed_grams(r, sheet)
    zone = "abcdef".find((r.get("zone") or zones.get(r.get("zip")) or "?")[-1])
    f = freight(r, g, zone) if g and zone >= 0 else None
    if not f:
        return None
    fwd, rto, cod = f
    if r.get("cod"):
        return round((fwd + COD_RTO * rto + (1 - COD_RTO) * cod) * GST, 2)
    return round((fwd + PREPAID_RTO * rto) * GST, 2)


# The team's product P&L sheet ("Current ROAS"): one tab per brand, weights typed into "Volumetric Weight/Dead weight".
# Read by tab name (public CSV), so tabs the sheet's own script rebuilds are still found.
COST_SHEET = "1SqOgQj5spD6b1NQF91XkgXFPVRs4ZJRe4UiOqZWBigk"
SHEET_TABS = {"Swiings": "Swiings", "Sahidukan": "Sahidukan", "Skiip": "Skiip", "Wishluck": "wishluck", "LivingLegends": "LL",
              "TalkShit": "Talkshit", "Anvyra": "Anvyra"}
_sheet, _sheet_hit = (0, {}), {}


def grams(cell):
    """The sheet's weight cell (grams) as a number; None when empty."""
    m = re.search(r"\d+(?:\.\d+)?", str(cell or ""))
    return float(m.group()) * (1000 if "kg" in str(cell).lower() else 1) if m else None


def sheet_products():
    """brand -> {normalised product name: (name as in the sheet, grams or None)}, re-read every 10 min."""
    global _sheet
    if time.time() - _sheet[0] > 600:
        out = {}
        for brand, tab in SHEET_TABS.items():
            try:
                url = f"https://docs.google.com/spreadsheets/d/{COST_SHEET}/gviz/tq?tqx=out:csv&headers=1&sheet={urllib.parse.quote(tab)}"
                for x in csv.DictReader(io.StringIO(urllib.request.urlopen(url, timeout=20).read().decode("utf-8-sig"))):
                    name = (x.get("Products Name") or "").strip()
                    if name:
                        out.setdefault(brand, {})[_norm(name)] = (name, grams(x.get("Volumetric Weight/Dead weight")))
            except Exception:
                out[brand] = _sheet[1].get(brand, {})  # a failed read keeps the last good copy of that tab
        _sheet = (time.time(), out)
        _sheet_hit.clear()
    return _sheet[1]


def sheet_product(sheet, brand, title):
    """The sheet row for a Shopify product title (exact, else the longest name one starts with the other)."""
    key = (brand, title)
    if key not in _sheet_hit:
        rows, t = sheet.get(brand, {}), _norm(title)
        hit = t if t in rows else _name_match({k: k for k in rows}, title)  # exact first: short names skip the prefix match
        _sheet_hit[key] = rows[hit] if hit else None
    return _sheet_hit[key]


def billed_grams(r, sheet):
    """Parcel weight: the sheet weight of every item × its quantity, added up; None if any item has no weight there."""
    got = [sheet_product(sheet, r["b"], (i[4] or "").split(" — ")[0]) for i in r.get("items") or []]
    if got and all(p and p[1] for p in got):
        return sum((i[2] or 1) * p[1] for i, p in zip(r["items"], got))
    return None


_zones = (0, {})


def pin_zones(con):
    """Pincode -> zone (cached 1 h per process), for orders Velocity hasn't zoned yet and KwikShip orders."""
    global _zones
    if time.time() - _zones[0] > 3600:
        _zones = (time.time(), dict(con.run("SELECT zip, zone FROM velocity.zones")))
    return _zones[1]


def zones_sync(con):
    """Daily: rebuilds pincode -> zone from the zones Velocity reports for parcels out of the 201301 warehouse."""
    t0 = time.time()
    con.run("TRUNCATE velocity.hooks")  # the old webhook debug trail: nothing reads it, no longer written
    con.run("""INSERT INTO velocity.zones SELECT DISTINCT ON (zip) zip, zone FROM (
          SELECT substring(data from '"zip": "([0-9]{6})"') AS zip, substring(data from '"zone": "(zone_[a-f])"') AS zone
          FROM velocity.shipments WHERE sid NOT LIKE 'KW%' AND data LIKE '%"zip": "201301"}%') t
        WHERE zip IS NOT NULL AND zone IS NOT NULL GROUP BY zip, zone ORDER BY zip, count(*) DESC
        ON CONFLICT (zip) DO UPDATE SET zone = excluded.zone""")
    return {"pincodes": con.run("SELECT count(*) FROM velocity.zones")[0][0], "secs": round(time.time() - t0)}


# ---------- Velocity webhook (Settings -> Webhooks): refresh the shipment the moment it changes ----------

def webhook(con, brand, body):
    """Velocity sends the new status, latest scan, NDR reason etc. in the payload, so known shipments are patched
    in place with no Velocity call; only a shipment we haven't stored yet costs one search."""
    d = body.get("data") or {}
    sid, awb = d.get("shipment_id"), d.get("tracking_number")
    if not sid:
        return {"ok": True, "updated": 0}
    if brands()[brand].get("kwikship") and d.get("status") == "externally_fulfilled":  # shipped on KwikShip; kw@ row is the real one
        mark_dirty(con, [d for (d,) in con.run("DELETE FROM velocity.shipments WHERE sid=:s RETURNING day", s=sid)])
        return {"ok": True, "removed": 1}
    # One transaction = one pooler checkout for the read-modify-write (autocommit queued each statement separately, 3 waits per event),
    # and FOR UPDATE stops two events for the same parcel overwriting each other. Rows stay locked only for these few statements.
    with con.con.transaction():
        row = con.run("SELECT data FROM velocity.shipments WHERE sid=:s FOR UPDATE", s=sid)
        if row:
            raw = row[0][0]
            r = json.loads(raw)
            if d.get("status") == "out_for_delivery" and r.get("st") != "out_for_delivery":
                r["att"] = (r.get("att") or 0) + 1  # syncs overwrite this with Velocity's own count
            r["st"], r["sub"] = d.get("status") or r["st"], d.get("sub_status", r.get("sub"))
            t = d.get("new_tracking") or {}
            if t:
                r.update(last=t.get("remarks"), lastAt=t.get("event_date_time"), lastLoc=t.get("location"))
            for src, dst in (("ndr_reason", "ndr"), ("delivered_at", "dlv"), ("estimated_delivery_date", "edd"), ("rto_awb", "rto_awb"), ("tracking_number", "awb")):
                if d.get(src):
                    r[dst] = d[src]
            if (d.get("carrier_name") or "").strip():
                r["carrier"] = d["carrier_name"].strip()
            new = json.dumps(r, ensure_ascii=False)
            if new == raw:  # Velocity re-sends events it thinks failed: a repeat changes nothing, so write nothing
                return {"ok": True, "updated": 0}
            mark_dirty(con, [d for (d,) in con.run("UPDATE velocity.shipments SET data=:d WHERE sid=:s RETURNING day", d=new, s=sid)])
            if r["st"] in TERMINAL:
                con.run("DELETE FROM velocity.ship_open WHERE sid=:s", s=sid)
            elif "cancel" in (r.get("last") or "").lower():
                # Seen in production: a seller-cancelled shipment's last scan says "cancelled" while its status stays not_picked, because
                # Velocity flips the status afterwards without another event. Don't guess: put it first in the sweep's queue.
                con.run("UPDATE velocity.ship_open SET synced_at = NULL WHERE sid=:s", s=sid)
            return {"ok": True, "updated": 1}
    try:
        hits = post("shipments", {"search": awb or d.get("order_display_id"), "page": 1, "per_page": 5}, token(brand), tries=1).get("data", [])
    except Exception as e:  # e.g. API access disabled: still ack, or Velocity retries every event 3x; the next sync picks it up
        return {"ok": True, "inserted": 0, "lookup_failed": str(e)[:120]}
    ships = [slim(h["attributes"]) for h in hits if h["attributes"].get("unique_id") == sid]
    ingest(con, brand, ships)
    return {"ok": True, "inserted": len(ships)}


# ---------- actions ----------

def reverse_body(r):
    """Return-pickup order built from a stored delivered shipment: customer -> our warehouse."""
    wh = r["wh"]
    first, _, last = (r.get("name") or "Customer").partition(" ")
    kg = max(r.get("wt") or 500, 100) / 1000  # ponytail: applicable weight + fixed 20x15x10 box; tune per SKU if returns get re-weighed
    return {
        "order_id": f"RET-{r['oid']}-{int(time.time()) % 100000}", "order_date": datetime.now(IST).strftime("%Y-%m-%d %H:%M"),
        "pickup_customer_name": first, "pickup_last_name": last, "pickup_address": r.get("street") or "", "pickup_city": r.get("city"),
        "pickup_state": r.get("state"), "pickup_country": "India", "pickup_pincode": r.get("zip"), "pickup_phone": r.get("phone"),
        "pickup_email": r.get("email") or "",
        "shipping_customer_name": wh.get("name"), "shipping_address": wh.get("street_address"), "shipping_city": wh.get("city"),
        "shipping_state": wh.get("state"), "shipping_country": "India", "shipping_pincode": wh.get("zip"), "shipping_phone": wh.get("phone"),
        "warehouse_id": wh.get("id"),
        "order_items": [{"name": i[1] or i[0], "sku": i[0] or i[1], "units": i[2], "selling_price": i[3], "discount": 0} for i in r["items"]],
        "payment_method": "PREPAID", "total_discount": "0", "sub_total": sum(i[2] * i[3] for i in r["items"]) or r["amt"],
        "length": 20, "breadth": 15, "height": 10, "weight": kg, "request_pickup": True,
    }


SHOPIFY_M = {
    "tag": "mutation($id: ID!, $tags: [String!]!) { tagsAdd(id: $id, tags: $tags) { userErrors { message } } }",
    "mark_paid": "mutation($id: ID!) { orderMarkAsPaid(input: {id: $id}) { userErrors { message } } }",
    "shop_cancel": """mutation($id: ID!) { orderCancel(orderId: $id, reason: OTHER, refund: false, restock: true, notifyCustomer: false)
                      { orderCancelUserErrors { message } } }""",
}


def run_action(con, brand, action, targets, opts):
    """targets: shipment ids (sid) or, for Shopify-only rows, Shopify order ids. Returns per-target results."""
    out, rows = [], {}
    for t in targets:
        row = con.run("SELECT data FROM velocity.shipments WHERE sid=:t AND brand=:b", t=t, b=brand)
        rows[t] = json.loads(row[0][0]) if row else {"ext": t}  # Shopify-only rows are addressed by Shopify id
    if action == "cancel" and not any(rows[t].get("src") == "kwikship" for t in targets):  # bulk endpoint, 50 AWBs per call
        awbs = [(t, rows[t].get("awb")) for t in targets if rows[t].get("awb")]
        for i in range(0, len(awbs), 50):
            chunk = awbs[i:i + 50]
            try:
                res, ok = post("cancel-order", {"awbs": [a for _, a in chunk]}, token(brand), tries=1), True
            except Exception as e:
                res, ok = {"error": str(e)}, False
            out += [(t, ok, res) for t, _ in chunk]
    else:
        for t in targets:
            r = rows[t]
            try:
                if r.get("src") == "kwikship" and action in ("reattempt", "rto", "cancel", "assign", "return_pickup"):
                    if action not in ("reattempt", "rto"):
                        raise ValueError("KwikShip API only supports NDR re-attempt / return — use the KwikShip dashboard")
                    body = {"action": "re-attempt" if action == "reattempt" else "return",
                            "comments": opts.get("comments") or ("Re-attempt requested" if action == "reattempt" else "Return to origin")}
                    if action == "reattempt":
                        body.update({k2: v for k2, v in (("phone", opts.get("phone")), ("address1", opts.get("address")),
                                                         ("address2", opts.get("landmark"))) if v})
                    res = kwik(brand, f"ndr/action/{r['awb']}", "POST", body)
                elif action == "reattempt":
                    body = {"awb": r["awb"]}
                    if opts.get("address"):
                        body["updated_address"] = {"address_line": opts["address"], "landmark": opts.get("landmark", "")}
                    if opts.get("phone"):
                        body["updated_phone_number"] = opts["phone"]
                    if opts.get("comments"):
                        body["comments"] = opts["comments"]
                    res = post("reattempt", body, token(brand), tries=1)
                elif action == "rto":
                    res = post("initiate-rto", {"awb": r["awb"]}, token(brand), tries=1)
                elif action == "assign":
                    res = post("forward-order-shipment", {"shipment_id": r["sid"], "carrier_id": opts.get("carrier_id", "")}, token(brand), tries=1)
                elif action == "return_pickup":
                    res = post("reverse-order-orchestration", reverse_body(r), token(brand), tries=1)
                elif action in SHOPIFY_M:
                    v = {"id": f"gid://shopify/Order/{int(r['ext'])}"}
                    if action == "tag":
                        v["tags"] = [opts.get("tag") or "velocity_issue"]
                    payload = next(iter(shopify(brand, SHOPIFY_M[action], v).values()))
                    errs = payload.get("userErrors") or payload.get("orderCancelUserErrors")
                    if errs:
                        raise RuntimeError(errs)
                    res = {"message": "done on Shopify"}
                else:
                    raise ValueError(f"unknown action {action}")
                ok = res.get("success", True) is not False and res.get("status", 1) not in (0, "FAILED")
            except Exception as e:
                res, ok = {"error": str(e)}, False
            out.append((t, ok, res))
    for t, ok, res in out:  # audit trail of everything sent
        con.run("INSERT INTO velocity.actions VALUES (:a, :b, :c, :t, :o, :r)", a=datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S"),
                b=brand, c=action, t=t, o=ok, r=json.dumps(res, ensure_ascii=False))
    return [{"target": t, "ok": ok, "res": res} for t, ok, res in out]


def info(brand, awb, kw=False):
    """Live lookups for the detail drawer: tracking history, charges, COD remittance."""
    if kw:
        try:
            d = kwik(brand, f"shipments/{awb}")["data"]
            acts = [{"activity": h.get("description") or h.get("status"), "location": h.get("location"), "date": h.get("datetime")} for h in d.get("status_history") or []]
            trk = {"result": {awb: {"tracking_data": {"shipment_status": d.get("status"), "shipment_track_activities": acts}}}}
        except Exception as e:
            trk = {"error": str(e)}
        na = {"error": "not available in the KwikShip API — see the KwikShip dashboard"}
        return {"tracking": trk, "charges": na, "cod": na}
    out = {}
    for key, path in (("tracking", "order-tracking"), ("charges", "shipping-charges"), ("cod", "cod-remittance")):
        try:
            out[key] = post(path, {"awbs": [awb]}, token(brand), tries=1)
        except Exception as e:
            out[key] = {"error": str(e)}
    return out


# ---------- HTTP handler (local server and Vercel function) ----------

def secrets():
    return [s for s in (os.environ.get("ACCESS_KEY"), os.environ.get("CRON_SECRET")) if s]


class Handler(BaseHTTPRequestHandler):
    def send(self, code, body, ctype="application/json", headers=(), cache="no-store", raw=False):
        data = body if isinstance(body, bytes) else json.dumps(body, ensure_ascii=False).encode()
        zipped = not raw and len(data) > 2048 and "gzip" in self.headers.get("Accept-Encoding", "")
        if zipped:
            data = gzip.compress(data, 5)
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", cache)
        if zipped:
            self.send_header("Content-Encoding", "gzip")
        for k, v in headers:
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(data)

    def send_gz(self, gz, cache, headers=()):
        if "gzip" in self.headers.get("Accept-Encoding", ""):
            return self.send(200, gz, headers=[("Content-Encoding", "gzip"), *headers], cache=cache, raw=True)
        return self.send(200, gzip.decompress(gz), headers=headers, cache=cache)

    def self_call(self, path, method="GET", timeout=295, **q):
        # Vercel crons arrive on the deployment URL, which sits behind Deployment Protection and 401s our own
        # calls before they reach the app — so call the public production domain instead
        host = os.environ.get("VERCEL_PROJECT_PRODUCTION_URL") or self.headers.get("Host", "127.0.0.1")
        scheme = "http" if host.startswith(("127.", "localhost")) else "https"
        req = urllib.request.Request(f"{scheme}://{host}{path}?{urllib.parse.urlencode(q)}", b"" if method == "POST" else None,
                                     method=method, headers={"Authorization": f"Bearer {(secrets() or [''])[0]}"})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:  # keep the body: it holds the real exception, and str(e) alone only says "500"
            raise RuntimeError(f"{path} -> HTTP {e.code}: {e.read()[:300].decode(errors='replace')}") from None

    def route(self):
        url = urllib.parse.urlparse(self.path)
        return url.path.rstrip("/") or "/", dict(urllib.parse.parse_qsl(url.query))

    def keyed(self, q):
        keys = secrets()
        if not keys:
            return True  # no key configured = local/open mode
        given = [q.get("k", ""), self.headers.get("Authorization", "").removeprefix("Bearer ")]
        cookie = self.headers.get("Cookie", "")
        given += [c.strip()[3:] for c in cookie.split(";") if c.strip().startswith("vk=")]
        return any(hmac.compare_digest(g, k) for g in given if g for k in keys)

    def do_GET(self):
        path, q = self.route()
        # dashboard, data and actions are public by the owner's choice; only the sync machinery needs the key
        if path in ("/cron", "/pull", "/recon", "/remit-sync", "/zones-sync", "/cache-sync", "/cache-day", "/stale-sweep", "/health") and not self.keyed(q):
            return self.send(401, {"error": "unauthorized"})
        if path == "/" and q.get("k"):  # remember the key in a cookie and drop it from the address bar
            return self.send(302, b"", "text/plain", [("Location", "/"), ("Set-Cookie", f"vk={q['k']}; Path=/; Max-Age=31536000; HttpOnly; Secure; SameSite=Lax")])
        try:
            if path == "/":
                # a new deploy purges the CDN copy, so the long s-maxage is safe; browsers always revalidate
                return self.send(200, (HERE / "dashboard.html").read_bytes(), "text/html; charset=utf-8", cache="public, max-age=0, s-maxage=3600, stale-while-revalidate=86400")
            if path == "/cron":
                return self.send(200, self.fan_out(int(q.get("days", 7)), int(q.get("skip", 0)), q.get("kw") == "1", q.get("brand"), q.get("events") == "1"))
            if path == "/stock":  # Stock Match is a view inside the dashboard, not a page of its own
                return self.send(302, b"", "text/plain", [("Location", "/#stock")])
            if path.startswith("/stock/"):  # its data: stock_match.py
                return self.stock_get(path, q)
            t0 = time.time()
            con = db()
            t1 = time.time()  # connect (+ schema check) vs the query itself, for /meta: see the Server-Timing header
            try:
                if path == "/data":
                    today = datetime.now(IST).strftime("%Y-%m-%d")
                    lo, hi = q.get("from") or today, q.get("to") or today
                    if lo == hi:  # the dashboard asks one day at a time: serve the stored payload, build it if missing
                        got = con.run("SELECT built, dirty, gz FROM velocity.daycache WHERE day = :d AND gz IS NOT NULL", d=lo)
                        recent = lo >= ist_days(CACHE_DAYS)[-1]  # /cache-sync keeps these fresh; older days rebuild on demand
                        built, gz = (got[0][0], got[0][2]) if got and (recent or got[0][1] <= got[0][0]) else build_day(con, lo)
                        # b = the version the browser saw in /meta: that exact payload never changes, so it may keep it
                        return self.send_gz(gz, "private, max-age=31536000, immutable" if q.get("b") == str(built) else "no-store",
                                            [("Server-Timing", f"connect;dur={1000 * (t1 - t0):.0f}, query;dur={1000 * (time.time() - t1):.0f}")])
                    # past days change slowly; let the browser keep them 10 min (private: never on a shared CDN)
                    return self.send(200, lite(dashboard_data(con, lo, hi)), cache="private, max-age=600" if hi < today else "no-store")
                if path == "/recon":  # keyed (see do_GET): /recon?brand=X&days=30
                    return self.send(200, recon(con, q["brand"], min(int(q.get("days", 30)), 95), int(q.get("skip", 1))))
                if path == "/remittance":  # public, like /data: /remittance?from=YYYY-MM-DD&to=YYYY-MM-DD
                    return self.send(200, remittance(con, q["from"], q.get("to") or q["from"]))
                if path == "/remit-sync":  # keyed cron
                    return self.send(200, remit_sync(con))
                if path == "/zones-sync":  # keyed cron
                    return self.send(200, zones_sync(con))
                if path == "/stale-sweep":  # keyed cron, every 10 min
                    return self.send(200, stale_sweep(con))
                if path == "/health":  # keyed: is the sync keeping up? see health()
                    return self.send(200, health(con))
                if path == "/cache-sync":  # keyed cron, every minute
                    return self.send(200, cache_sync(con, lambda d: self.self_call("/cache-day", d=d)))
                if path == "/cache-day":  # keyed: one day, called by /cache-sync
                    t = time.time()
                    build_day(con, q["d"])
                    return self.send(200, {"day": q["d"], "secs": round(time.time() - t, 1)})
                if path == "/meta":
                    tm = [f"connect;dur={1000 * (t1 - t0):.0f}"]
                    out = meta(con, tm)
                    # CDN keeps it 10 s (then serves the old copy while refreshing): the dashboard polls it every 60 s; ?t= bypasses (after Sync)
                    return self.send(200, out, headers=[("Server-Timing", ", ".join(tm))], cache="public, max-age=0, s-maxage=10, stale-while-revalidate=120")
                if path == "/log":
                    return self.send(200, [dict(zip(("at", "brand", "action", "target", "ok", "response"), r))
                                           for r in con.run("SELECT * FROM velocity.actions ORDER BY at DESC LIMIT 200")])
            finally:
                con.close()
            self.send(404, {"error": "not found"})
        except Exception as e:
            self.send(500, {"error": str(e)[:500]})

    def do_POST(self):
        path, q = self.route()
        if path.startswith("/hook/"):  # Velocity's URL field rejects query strings, so also accept /hook/<Brand>/<key>
            _, _, brand, key = (path.split("/") + ["", ""])[:4]
            path, q = "/hook", {**q, "brand": urllib.parse.unquote(brand), "k": key}
        if path == "/pull" and not self.keyed(q):
            return self.send(401, {"error": "unauthorized"})
        if path == "/cron" and not self.keyed(q):  # public "Sync latest" button: small fixed window, at most once per 3 min
            if self.recently_synced():
                return self.send(200, [])
            q["days"] = "3"
        try:
            if path == "/cron":
                return self.send(200, self.fan_out(int(q.get("days", 3))))
            if path == "/pull":  # one unit of work; called by fan_out as a separate function invocation
                return self.send(200, pull_unit(q["brand"], q["unit"], int(q.get("days", 7))))
            req = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
            if path.startswith("/stock/"):
                return self.stock_post(path, q, req)
            if path == "/hook":  # Velocity webhook URL: /hook/<Brand>/<key> (or /hook?brand=<Brand>&k=<key>)
                if not self.keyed(q) or q.get("brand") not in brands():
                    return self.send(401, {"error": "unauthorized"})
                con = None
                try:
                    con = db()
                    return self.send(200, webhook(con, q["brand"], req))
                except Exception as e:  # never 5xx a webhook: Velocity retries each failed event 3x, which turns a slow DB into an outage. The 5-minute sync repairs the row.
                    return self.send(200, {"ok": False, "error": str(e)[:120]})
                finally:
                    if con:
                        con.close()
            if path == "/rows":
                con = db()
                try:
                    return self.send(200, full_rows(con, [str(x) for x in req["sids"]][:1000]))
                finally:
                    con.close()
            if req.get("brand") not in brands():
                raise KeyError("brand")
            if path == "/info":
                return self.send(200, info(req["brand"], str(req["awb"]), bool(req.get("kw"))))
            if path == "/action":
                targets = [str(t) for t in req["targets"]][:500]
                if not targets:
                    raise KeyError("targets")
                con = db()
                try:
                    return self.send(200, run_action(con, req["brand"], req["action"], targets, req.get("opts") or {}))
                finally:
                    con.close()
            self.send(404, {"error": "not found"})
        except (ValueError, KeyError, TypeError) as e:
            self.send(400, {"error": f"bad request: {e}"})
        except Exception as e:
            self.send(500, {"error": str(e)[:500]})

    # ---------- Stock Match ----------
    # The UI is a view inside dashboard.html (/stock redirects to /#stock). Everything that reads or writes stock data needs the key
    # (like the sync endpoints), because it exposes inventory numbers and accepts uploads. stock_match is imported lazily so a
    # problem there can never take the dashboard down.

    def stock_get(self, path, q):
        if not self.keyed(q):
            return self.send(401, {"error": "unauthorized"})
        import stock_match as SM
        con = db()
        try:
            if path == "/stock/state":
                return self.send(200, SM.state(con))
            if path == "/stock/starter":
                return self.send(200, SM.starter_master(con).encode(), "text/csv; charset=utf-8",
                                 [("Content-Disposition", 'attachment; filename="sku-master-starter.csv"')])
        finally:
            con.close()
        self.send(404, {"error": "not found"})

    def stock_post(self, path, q, req):
        if not self.keyed(q):
            return self.send(401, {"error": "unauthorized"})
        import stock_match as SM
        if path == "/stock/csv":  # the result is posted back, nothing to look up
            return self.send(200, SM.to_csv(req).encode(), "text/csv; charset=utf-8",
                             [("Content-Disposition", f'attachment; filename="stock-recon-{req["params"]["as_of"]}.csv"')])
        link = (req.get("link") or "").strip() if path == "/stock/input" else ""
        sheet = SM.fetch_sheet(link) if link else None  # a Google Sheet is read before a DB connection is taken (it can take seconds)
        con = db()
        try:
            if path == "/stock/input":  # {kind, name, text | link}; empty text removes the saved file
                return self.send(200, {"rows": SM.save_input(con, req["kind"], str(req.get("name") or ("Google Sheet" if link else "")),
                                                              sheet if link else (req.get("text") or ""), link or None)})
            if path == "/stock/run":
                return self.send(200, SM.run(con, req))
        finally:
            con.close()
        self.send(404, {"error": "not found"})

    def recently_synced(self, secs=180):
        con = db()
        try:
            return time.time() - (con.run("SELECT MAX(at) FROM velocity.pulls")[0][0] or 0) < secs
        finally:
            con.close()

    def fan_out(self, days, skip=0, kw_only=False, brand=None, events=False):
        """Refresh: every (brand, day) unit runs as its own /pull request so each gets a full function time budget."""
        call = lambda u: self.self_call("/pull", method="POST", brand=u[0], unit=u[1], days=days)
        if events:  # movement of old orders: what happened in the last hours, whatever the order date. Few, small calls: 3 at a time
            return run_units(call, [(b, "ev@" + f) for b in velocity_brands() if velocity_api(b) and (not brand or b == brand) for f in EV_FIELDS], 3)
        todo = [u for u in units(days, skip, kw_only) if not brand or u[0] == brand]  # brand= re-pulls one brand only
        # Each unit ends in long bulk-write statements, and the Supabase pooler has only ~15 server connections: 24 at once filled them all and
        # every small query (webhooks, the dashboard) queued behind for 20-60 s. Keep long statements well under the pool size.
        return run_units(call, todo, 4 if skip or kw_only or brand else 8)

    def log_message(self, *a):
        pass


def serve(port):
    db().close()  # fail fast on a bad DATABASE_URL and create tables
    print(f"Dashboard: http://127.0.0.1:{port}")
    ThreadingHTTPServer(("127.0.0.1", port), Handler).serve_forever()


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "pull"
    arg = sys.argv[2] if len(sys.argv) > 2 else None
    if cmd == "serve":
        serve(int(arg or 8765))
    else:
        pull(int(arg or 7))

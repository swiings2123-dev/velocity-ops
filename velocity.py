"""Velocity + Shopify multi-brand ops dashboard. Runs locally or on Vercel (api/index.py). Data in Postgres (schema `velocity`).
  python velocity.py pull [days=7]      refresh the last N days into Postgres
  python velocity.py serve [port=8765]  local dashboard at http://127.0.0.1:8765
Config (env, or local files): DATABASE_URL (.env), BRANDS_JSON (brands.json), ACCESS_KEY (secret link key; unset = open, local only).
brands: {"Brand": {"api_key": "..." | "username"+"password" | "kwikship": {"app_id", "app_secret"}, "shopify": {"domain", "token"}}}
A brand with "kwikship" also ships via GoKwik KwikShip ('kw@YYYY-MM-DD' units); those shipments are mapped into the same row shape
and Velocity's "externally_fulfilled" mirrors of them are skipped.
"""
import gzip, hmac, json, os, sys, time, pathlib, urllib.request, urllib.error, urllib.parse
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
"""
_schema_done = False


class DB:
    """psycopg with prepared statements off, so it works through transaction poolers (Supabase :6543, PgBouncer).
    Keeps the `run(sql, **named)` call style; `:name` placeholders become psycopg's `%(name)s`."""
    def __init__(self, url):
        self.con = psycopg.connect(url, autocommit=True, prepare_threshold=None, connect_timeout=30)

    def run(self, sql, **kw):
        with self.con.cursor() as cur:
            # literal % (e.g. LIKE 'KW%') must be doubled once psycopg sees params
            cur.execute(re.sub(r"(?<![:\w]):(\w+)", r"%(\1)s", sql.replace("%", "%%")) if kw else sql, kw or None)
            return cur.fetchall() if cur.description else []

    def close(self):
        self.con.close()


def db():
    global _schema_done
    con = DB(os.environ.get("SUPABASE_DB_URL") or os.environ["DATABASE_URL"])
    if not _schema_done:
        for stmt in filter(str.strip, SCHEMA.split(";")):
            con.run(stmt)
        _schema_done = True
    return con


def upsert(con, table, cols, key, rows):
    """Bulk upsert via unnest (one round trip per 2000 rows); every column is TEXT."""
    idx = [cols.index(k) for k in key]  # Postgres rejects a key twice in one statement (e.g. SKU shared by variants): last wins
    rows = list({tuple(r[i] for i in idx): r for r in rows}.values())
    upd = ", ".join(f"{c}=excluded.{c}" for c in cols if c not in key)
    arrays = ", ".join(f"CAST(:c{i} AS text[])" for i in range(len(cols)))
    sql = (f"INSERT INTO velocity.{table} ({', '.join(cols)}) SELECT * FROM unnest({arrays}) "
           f"ON CONFLICT ({', '.join(key)}) DO UPDATE SET {upd}")
    for i in range(0, len(rows), 2000):
        chunk = rows[i:i + 2000]
        con.run(sql, **{f"c{j}": [r[j] for r in chunk] for j in range(len(cols))})


def ist_day(iso):
    return datetime.fromisoformat(iso.replace("Z", "+00:00")).astimezone(IST).strftime("%Y-%m-%d") if iso else ""


# ---------- HTTP helpers ----------

def post(path, body, token=None, tries=3):
    req = urllib.request.Request(BASE + path, json.dumps(body).encode(), method="POST",
                                 headers={"Content-Type": "application/json", **({"Authorization": token} if token else {})})
    for i in range(tries):
        try:
            with urllib.request.urlopen(req, timeout=90) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            if e.code < 500 and e.code != 429:
                raise RuntimeError(f"{path} -> HTTP {e.code}: {e.read()[:400].decode(errors='replace')}")
            err = e
        except (urllib.error.URLError, TimeoutError) as e:
            err = e
        time.sleep(3 * (i + 1))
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


def shopify(brand, query, variables=None):
    s = brands()[brand]["shopify"]
    req = urllib.request.Request(f"https://{s['domain']}/admin/api/{SHOPIFY_API}/graphql.json",
                                 json.dumps({"query": query, "variables": variables or {}}).encode(), method="POST",
                                 headers={"Content-Type": "application/json", "X-Shopify-Access-Token": s["token"]})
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

def paginate(path, tok, body, threads=3, with_total=False):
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
        "sid": a.get("unique_id"), "awb": a.get("tracking_number"), "oid": o.get("display_id"), "ext": o.get("external_id"),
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
  pageInfo { hasNextPage endCursor } nodes { sku title product { title } } } }"""


def utc_days(days):
    today = datetime.now(timezone.utc).date()
    return [(today - timedelta(d)).isoformat() for d in range(days)]


def ist_days(days):  # Velocity's panel buckets orders by IST order date, so Velocity day units do too
    today = datetime.now(IST).date()
    return [(today - timedelta(d)).isoformat() for d in range(days)]


def pull_unit(brand, unit, days=7):
    """unit: 'YYYY-MM-DD' (Velocity shipments for that UTC day) | 'shopify' (orders, last `days`) | 'shopify@YYYY-MM-DD' | 'products'."""
    t = time.time()
    con = db()
    try:
        if unit.startswith("kw@"):
            ships = kwik_day(con, brand, unit[3:])
            upsert(con, "shipments", ["sid", "brand", "day", "data"], ["sid"],
                   [(x["sid"], brand, ist_day(x["date"]), json.dumps(x, ensure_ascii=False)) for x in ships])
            n = len(ships)
        elif unit == "products":
            variants = shopify_pages(brand, PRODUCTS_Q, "productVariants")
            upsert(con, "products", ["brand", "sku", "title"], ["brand", "sku"],
                   [(brand, v["sku"], v["product"]["title"] + ("" if v["title"] == "Default Title" else f" — {v['title']}"))
                    for v in variants if v.get("sku")])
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
            upsert(con, "shopify", ["brand", "id", "day", "data"], ["brand", "id"],
                   [(brand, o["id"], ist_day(o["created"]), json.dumps(o, ensure_ascii=False)) for o in orders])
            n = len(orders)
        else:
            start = int(datetime.fromisoformat(unit).replace(tzinfo=IST).timestamp())
            raw, total = paginate("shipments", token(brand), {"date_field": "order_date", "start_time": start, "end_time": start + DAY - 1}, with_total=True)
            ships = list({x["sid"]: x for x in map(slim, (r["attributes"] for r in raw)) if x["sid"]}.values())
            if brands()[brand].get("kwikship"):  # these orders actually shipped on KwikShip; the kw@ unit has the real row
                gone = [x["sid"] for x in ships if x["st"] == "externally_fulfilled" and x["sid"]]
                if gone:  # it may have been stored earlier while still "pending" in Velocity
                    con.run("DELETE FROM velocity.shipments WHERE sid = ANY(:s)", s=gone)
                ships = [x for x in ships if x["st"] != "externally_fulfilled"]
            upsert(con, "shipments", ["sid", "brand", "day", "data"], ["sid"],
                   [(s["sid"], brand, ist_day(s["date"]), json.dumps(s, ensure_ascii=False)) for s in ships if s["sid"]])
            n = len(ships)
            # drop rows Velocity no longer has for this day — only for a complete fetch of a settled (not today's) day,
            # since today's list keeps shifting under pagination as new orders arrive
            if len(raw) >= total and unit < datetime.now(IST).date().isoformat():
                con.run("DELETE FROM velocity.shipments WHERE brand=:b AND day=:d AND sid NOT LIKE 'KW%' AND NOT (sid = ANY(:s))",
                        b=brand, d=unit, s=[x["sid"] for x in ships])
    finally:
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
        if "shopify" in cfg and skip:  # older windows: refresh those days' Shopify orders day by day
            out += [(b, "shopify@" + d) for d in utc_days(days)[skip:]]
        if "shopify" in cfg and not skip:
            out += [(b, "shopify")] + ([(b, "products")] if days > 2 else [])  # catalogue changes rarely; skip it in fast syncs
    return out


def mark_pulled(results):
    ok_brands = {r["brand"] for r in results if "error" not in r} - {r["brand"] for r in results if "error" in r}
    con = db()
    try:
        for b in ok_brands:
            con.run("INSERT INTO velocity.pulls VALUES (:b, :t) ON CONFLICT (brand) DO UPDATE SET at=excluded.at", b=b, t=time.time())
    finally:
        con.close()


def run_units(fn, todo, workers):
    def safe(u):
        try:
            return fn(u)
        except Exception as e:  # one unit failing shouldn't stop the rest
            return {"brand": u[0], "unit": u[1], "error": str(e)[:300]}
    with ThreadPoolExecutor(workers) as ex:
        results = list(ex.map(safe, todo))
    mark_pulled(results)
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


def dashboard_data(con, start, end):
    """Rows for orders placed start..end (IST dates, inclusive), with Shopify state + product titles joined."""
    titles = product_titles(con)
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
            r["items"] = [i + [titles.get((brand, i[0])) or i[1] or i[0] or "?"] for i in r["items"]]
            r["wh"] = {"id": (r.get("wh") or {}).get("id"), "name": (r.get("wh") or {}).get("name")}
            seen.add(r["ext"])
        store = brands().get(brand, {}).get("shopify", {}).get("domain", "").replace(".myshopify.com", "")
        # Shopify orders Velocity never received — only those placed before this brand's last pull
        cutoff = datetime.fromtimestamp(pulls.get(brand, 0), timezone.utc).isoformat()
        ships += [{"b": brand, "st": "not_on_velocity", "oid": o["name"], "ext": o["id"], "store": store, "date": o["created"],
                   "amt": o["amt"], "cod": o["fin"] in ("PENDING", "PARTIALLY_PAID"), "items": [],
                   "sh": {"fs": o["fs"], "fin": o["fin"], "can": bool(o["can"]), "tags": o["tags"]}}
                  for o in shop.values() if o["id"] not in seen and o["created"].replace("Z", "+00:00") < cutoff]
        if brands().get(brand, {}).get("kwikship"):
            # orders of a KwikShip brand land in Velocity too and sit there as pending/rejected/cancelled; they never
            # shipped via Velocity, so keep only Velocity shipments that actually moved (KwikShip has the real ones)
            ships = [r for r in ships if r.get("src") == "kwikship" or r["st"] not in ("pending", "cancelled", "rejected")]
        rows += ships
    return rows


def full_rows(con, sids):
    """Full rows (customer, scans, reasons…) for the shipments on screen; same shape as dashboard_data rows."""
    titles = product_titles(con)
    ships = [dict(json.loads(d), b=b) for b, d in con.run("SELECT brand, data FROM velocity.shipments WHERE sid = ANY(:s)", s=list(sids))]
    shop = {(b, i): json.loads(d) for b, i, d in con.run(
        "SELECT brand, id, data FROM velocity.shopify WHERE id = ANY(:e)", e=[r["ext"] for r in ships if r.get("ext")])}
    for r in ships:
        o = shop.get((r["b"], r.get("ext")))
        r["sh"] = o and {"fs": o["fs"], "fin": o["fin"], "can": bool(o["can"]), "tags": o["tags"]}
        r["items"] = [i + [titles.get((r["b"], i[0])) or i[1] or i[0] or "?"] for i in r["items"]]
        r["wh"] = {"id": (r.get("wh") or {}).get("id"), "name": (r.get("wh") or {}).get("name")}
    return ships


# Compact rows for the browser: 90 days is ~500k shipments, far too much as full JSON objects.
# Strings that repeat are dictionary-coded, timestamps are epoch minutes; the dashboard decodes these
# back into row objects and fetches full_rows() only for the rows it actually shows.
LITE = ["sid", "b", "st", "date", "amt", "cod", "carrier", "label", "lastAt", "edd", "dlv", "reatt", "att", "ndr",
        "awb", "ext", "oid", "store", "sh", "whid", "phone", "items", "zip", "city", "state", "zone"]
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


def meta(con):
    lo, hi = con.run("SELECT MIN(day), MAX(day) FROM velocity.shipments")[0]
    return {"pulled": dict(con.run("SELECT brand, at FROM velocity.pulls")), "range": [lo, hi], "brands": velocity_brands()}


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


# ---------- Velocity webhook (Settings -> Webhooks): refresh the shipment the moment it changes ----------

def webhook(con, brand, body):
    """Velocity sends the new status, latest scan, NDR reason etc. in the payload, so known shipments are patched
    in place with no Velocity call; only a shipment we haven't stored yet costs one search."""
    import random
    d = body.get("data") or {}
    sid, awb = d.get("shipment_id"), d.get("tracking_number")
    now = datetime.now(IST)
    con.run("INSERT INTO velocity.hooks VALUES (:a, :b, :w, :d)", a=now.isoformat(), b=brand, w=awb or "",
            d=json.dumps(body, ensure_ascii=False)[:4000])
    if random.random() < .02:  # debugging trail only: keep ~6h (hundreds of events per hour)
        con.run("DELETE FROM velocity.hooks WHERE at < :c", c=(now - timedelta(hours=6)).isoformat())
    if not sid:
        return {"ok": True, "updated": 0}
    if brands()[brand].get("kwikship") and d.get("status") == "externally_fulfilled":  # shipped on KwikShip; kw@ row is the real one
        con.run("DELETE FROM velocity.shipments WHERE sid=:s", s=sid)
        return {"ok": True, "removed": 1}
    row = con.run("SELECT data FROM velocity.shipments WHERE sid=:s", s=sid)
    if row:
        r = json.loads(row[0][0])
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
        con.run("UPDATE velocity.shipments SET data=:d WHERE sid=:s", d=json.dumps(r, ensure_ascii=False), s=sid)
        return {"ok": True, "updated": 1}
    hits = post("shipments", {"search": awb or d.get("order_display_id"), "page": 1, "per_page": 5}, token(brand), tries=1).get("data", [])
    ships = [slim(h["attributes"]) for h in hits if h["attributes"].get("unique_id") == sid]
    upsert(con, "shipments", ["sid", "brand", "day", "data"], ["sid"],
           [(x["sid"], brand, ist_day(x["date"]), json.dumps(x, ensure_ascii=False)) for x in ships])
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
    def send(self, code, body, ctype="application/json", headers=(), cache="no-store"):
        data = body if isinstance(body, bytes) else json.dumps(body, ensure_ascii=False).encode()
        zipped = len(data) > 2048 and "gzip" in self.headers.get("Accept-Encoding", "")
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
        if path in ("/cron", "/pull", "/recon", "/remit-sync") and not self.keyed(q):
            return self.send(401, {"error": "unauthorized"})
        if path == "/" and q.get("k"):  # remember the key in a cookie and drop it from the address bar
            return self.send(302, b"", "text/plain", [("Location", "/"), ("Set-Cookie", f"vk={q['k']}; Path=/; Max-Age=31536000; HttpOnly; Secure; SameSite=Lax")])
        try:
            if path == "/":
                return self.send(200, (HERE / "dashboard.html").read_bytes(), "text/html; charset=utf-8")
            if path == "/cron":
                return self.send(200, self.fan_out(int(q.get("days", 7)), int(q.get("skip", 0)), q.get("kw") == "1", q.get("brand")))
            con = db()
            try:
                if path == "/data":
                    today = datetime.now(IST).strftime("%Y-%m-%d")
                    lo, hi = q.get("from") or today, q.get("to") or today
                    # past days change slowly; let the browser keep them 10 min (private: never on a shared CDN)
                    return self.send(200, lite(dashboard_data(con, lo, hi)), cache="private, max-age=600" if hi < today else "no-store")
                if path == "/recon":  # keyed (see do_GET): /recon?brand=X&days=30
                    return self.send(200, recon(con, q["brand"], min(int(q.get("days", 30)), 95), int(q.get("skip", 1))))
                if path == "/remittance":  # public, like /data: /remittance?from=YYYY-MM-DD&to=YYYY-MM-DD
                    return self.send(200, remittance(con, q["from"], q.get("to") or q["from"]))
                if path == "/remit-sync":  # keyed cron
                    return self.send(200, remit_sync(con))
                if path == "/meta":
                    return self.send(200, meta(con))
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
            if path == "/hook":  # Velocity webhook URL: /hook/<Brand>/<key> (or /hook?brand=<Brand>&k=<key>)
                if not self.keyed(q) or q.get("brand") not in brands():
                    return self.send(401, {"error": "unauthorized"})
                con = db()
                try:
                    return self.send(200, webhook(con, q["brand"], req))
                finally:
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

    def recently_synced(self, secs=180):
        con = db()
        try:
            return time.time() - (con.run("SELECT MAX(at) FROM velocity.pulls")[0][0] or 0) < secs
        finally:
            con.close()

    def fan_out(self, days, skip=0, kw_only=False, brand=None):
        """Refresh: every (brand, day) unit runs as its own /pull request so each gets a full function time budget."""
        # Vercel crons arrive on the deployment URL, which sits behind Deployment Protection and 401s our own
        # /pull calls before they reach the app — so fan out via the public production domain instead
        host = os.environ.get("VERCEL_PROJECT_PRODUCTION_URL") or self.headers.get("Host", "127.0.0.1")
        scheme = "http" if host.startswith(("127.", "localhost")) else "https"
        key = (secrets() or [""])[0]

        def call(u):
            qs = urllib.parse.urlencode({"brand": u[0], "unit": u[1], "days": days})
            req = urllib.request.Request(f"{scheme}://{host}/pull?{qs}", b"", method="POST", headers={"Authorization": f"Bearer {key}"})
            with urllib.request.urlopen(req, timeout=295) as r:
                return json.load(r)
        todo = [u for u in units(days, skip, kw_only) if not brand or u[0] == brand]  # brand= re-pulls one brand only
        return run_units(call, todo, 10 if skip or kw_only or brand else 24)  # older windows run gently: Velocity 5xx/times out under ~24 parallel day pulls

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

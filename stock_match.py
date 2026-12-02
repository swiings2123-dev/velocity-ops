"""Stock Match inside the Velocity dashboard: how many units SHOULD be on the shelf, per SKU, and where it disagrees with a count.
Pure stdlib on purpose (the Vercel function only installs psycopg). Shipments come straight from velocity.shipments, the other
inputs (SKU master, FMS inward, China arrivals, opening / physical counts) are uploaded as CSV and kept in velocity.kv ('stock:<kind>').

  expected = opening + purchased (FMS) + China arrivals - dispatched + RTO delivered back          (window: start <= day <= as_of)
  available_soon = expected + RTO in transit

Read-only against Velocity/Shopify. The only writes are the 'stock:*' rows in velocity.kv.

Dates: velocity.shipments has NO pickup date (Velocity only exposes it as a query filter). The closest stored date is the label time,
so "dispatched day" = label day (order day if there is no label), RTO-back day = last scan of an rto_delivered shipment.
That makes "stock right now" exact and the opening-count boundary +-a few days fuzzy. packed_out decides whether a labelled parcel
still waiting for courier pickup (ready_for_pickup) already counts as off the shelf.
"""
import csv
import difflib
import io
import json
import re
import time
import urllib.request
from datetime import date, datetime, timedelta, timezone

IST = timezone(timedelta(hours=5, minutes=30))

# canonical column -> accepted header aliases (headers are lower-cased, non-alphanumerics become _). Extend here when real headers differ.
SPECS = {
    "master": {"master_sku": ["master_sku", "sku", "master"], "velocity_sku": ["velocity_sku", "velocity"],
               "product_name": ["product_name", "product", "name"], "fms_name": ["fms_name", "fms"],
               "china_name": ["china_name", "china_sheet_name", "china"], "units_per_pack": ["units_per_pack", "pack", "multiplier", "units"]},
    "fms": {"item": ["item", "item_name", "product", "name", "sku"], "qty": ["qty", "qty_received", "received_qty", "received", "quantity"],
            "date": ["date", "received_date", "date_received"]},
    "china": {"item": ["item", "item_name", "product", "name", "sku"], "qty": ["qty", "qty_arrived", "arrived_qty", "arrived", "quantity"],
              "date": ["date", "arrival_date", "arrived_date", "date_arrived"]},
    "opening": {"master_sku": ["master_sku", "sku"], "qty": ["qty", "quantity", "count"]},
    "physical": {"master_sku": ["master_sku", "sku"], "qty": ["qty", "quantity", "count"]},
}
REQUIRED = {"master": ["master_sku"], "fms": ["item", "qty", "date"], "china": ["item", "qty", "date"],
            "opening": ["master_sku", "qty"], "physical": ["master_sku", "qty"]}
KINDS = tuple(SPECS)

# Velocity (and KwikShip, mapped by velocity.KWIK_ST) statuses
NOT_OUT = {"pending", "cancelled", "rejected", "externally_fulfilled", "not_picked", "not_on_velocity"}  # never left the shelf
PACKED = {"ready_for_pickup"}
RTO_TRANSIT = {"rto_initiated", "rto_in_transit", "rto_out_for_delivery", "rto_need_attention"}
LOST = {"lost", "damaged", "destroyed"}
FWD = {"in_transit", "out_for_delivery", "ndr_raised", "reattempt_delivery"}
KNOWN = NOT_OUT | PACKED | RTO_TRANSIT | LOST | FWD | {"delivered", "rto_delivered"}
BUCKETS = ["delivered", "fwd_transit", "packed", "rto_transit", "rto_delivered", "lost"]


# ---------- parsing ----------

def _h(s):
    return re.sub(r"[^a-z0-9]+", "_", str(s).strip().lower()).strip("_")


def _k(s):
    return re.sub(r"\s+", " ", str(s).strip().lower())


def pdate(s):
    """ISO (yyyy-mm-dd...) as is, everything else dd/mm/yyyy first (Indian exports). Unparseable -> None."""
    s = str(s or "").strip()
    try:
        m = re.match(r"(\d{4})-(\d{1,2})-(\d{1,2})", s)
        if m:
            return date(*map(int, m.groups()))
        m = re.match(r"(\d{1,2})[/.-](\d{1,2})[/.-](\d{4})", s)
        if m:
            d, mo, y = map(int, m.groups())
            return date(y, mo, d)
        for f in ("%d-%b-%Y", "%d %b %Y", "%d-%B-%Y", "%d %B %Y"):
            try:
                return datetime.strptime(s, f).date()
            except ValueError:
                pass
    except ValueError:
        pass
    return None


def ist_day(iso):
    try:
        return datetime.fromisoformat(iso.replace("Z", "+00:00")).astimezone(IST).date() if iso else None
    except ValueError:
        return None


def num(x):
    try:
        return float(str(x).replace(",", "").strip() or 0)
    except ValueError:
        return 0.0


# Sheets the team edits by hand rarely use our exact headers: for these, any header containing the word will do (most specific word first)
LOOSE = {"item": ("item", "product", "particular", "descr", "sku", "name"), "qty": ("qty", "quantity", "received", "pcs", "units", "count"),
         "date": ("date", "timestamp")}


def _columns(head, kind):
    """canonical column -> index for one header row, plus the first required column that could not be found (or None)."""
    idx, missing = {}, None
    for canon, aliases in SPECS[kind].items():
        taken = set(idx.values())
        hit = next((head.index(a) for a in aliases if a in head and head.index(a) not in taken), None)
        if hit is None and canon in LOOSE and kind in ("fms", "china"):
            hit = next((i for w in LOOSE[canon] for i, h in enumerate(head) if i not in taken and w in h and (canon == "date" or "date" not in h)), None)
        if hit is not None:
            idx[canon] = hit
        elif canon in REQUIRED[kind]:
            missing = missing or canon
    return idx, missing


def parse_csv(text, kind):
    """CSV text -> list of canonical dicts. Raises ValueError with a message meant for a human.
    The header may sit a few rows down (titles above it are skipped)."""
    rows = list(csv.reader(io.StringIO(text.lstrip("\ufeff"))))
    if not rows or not any(c.strip() for c in rows[0]):
        raise ValueError(f"{kind}: the file is empty")
    for k, row in enumerate(rows[:8]):
        idx, missing = _columns([_h(c) for c in row], kind)
        if missing is None:
            break
    else:
        head = [_h(c) for c in rows[0]]
        missing = _columns(head, kind)[1]
        raise ValueError(f"{kind}: missing column '{missing}' (accepted: {', '.join(SPECS[kind][missing])}). Found: {', '.join(head)}")
    # An order-tracker sheet (many Planned/Actual step columns): the LAST "Actual" is the final step, taken as arrival; unfinished orders are not stock yet.
    actual = [i for i, c in enumerate(rows[k]) if _h(c) == "actual"] if kind == "china" else []
    if len(actual) > 1:
        idx["date"] = actual[-1]
    out = []
    for r in rows[k + 1:]:
        if not any(c.strip() for c in r):
            continue
        if len(actual) > 1 and not (r[idx["date"]].strip() if idx["date"] < len(r) else ""):
            continue
        d = {c: (r[i].strip() if i < len(r) else "") for c, i in idx.items()}
        for c in SPECS[kind]:
            d.setdefault(c, "")
        d["qty"] = num(d.get("qty"))
        if "date" in d:
            d["date"] = pdate(d["date"])
        d["units_per_pack"] = max(1.0, num(d.get("units_per_pack")) or 1.0) if kind == "master" else 1.0
        out.append(d)
    return out


def fetch_sheet(url):
    """A Google Sheet shared as 'anyone with the link' -> CSV text (the tab named by #gid=..., else the first)."""
    m = re.search(r"/d/([A-Za-z0-9_-]+)", url or "")
    if not m:
        raise ValueError("That doesn't look like a Google Sheets link")
    g = re.search(r"[#?&]gid=(\d+)", url)
    u = f"https://docs.google.com/spreadsheets/d/{m.group(1)}/export?format=csv" + (f"&gid={g.group(1)}" if g else "")
    try:
        with urllib.request.urlopen(u, timeout=20) as r:
            data, ctype = r.read(), r.headers.get("Content-Type", "")
    except Exception as e:
        raise ValueError(f"Couldn't read the sheet ({e}). Share it as 'Anyone with the link can view' and paste the link again.")
    if "html" in ctype.lower() or data[:15].lower().startswith(b"<!doctype"):
        raise ValueError("The sheet isn't shared. Set it to 'Anyone with the link can view' and paste the link again.")
    return data.decode("utf-8-sig")


# ---------- the maths ----------

def classify(s, as_of):
    """Where did a dispatched unit end up, as of `as_of`. None = never left the shelf."""
    st = s["st"]
    if st in NOT_OUT:
        return None
    if st == "rto_delivered":
        return "rto_delivered" if s["rto_day"] and s["rto_day"] <= as_of else "rto_transit"
    if st in RTO_TRANSIT:
        return "rto_transit"
    if st in LOST:
        return "lost"
    if st == "delivered" or s["dlv"]:
        return "delivered" if s["dlv"] and s["dlv"] <= as_of else "fwd_transit"
    return "packed" if st in PACKED else "fwd_transit"


def reconcile(master, fms, china, ships, opening=None, physical=None, *, start, as_of, titles=None,
              tol_units=2, tol_pct=0.02, stuck_fwd=10, stuck_rto=7, packed_out=True):
    """ships: dicts {sku, qty, st, out (dispatch day), dlv, rto_day, last, oid}. Every other input is a parsed CSV (parse_csv) or None."""
    titles = titles or {}
    warnings, unmapped, exceptions = [], {}, []

    if master:
        skus = list(dict.fromkeys(r["master_sku"] for r in master if r["master_sku"]))
        names = {}
        vmap, fmap, cmap = {}, {}, {}
        for r in master:
            m = r["master_sku"]
            names.setdefault(m, r["product_name"])
            for key in (m, r["product_name"]):
                if key:
                    fmap.setdefault(_k(key), m)
                    cmap.setdefault(_k(key), m)
            if r["fms_name"]:
                fmap[_k(r["fms_name"])] = m
            if r["china_name"]:
                cmap[_k(r["china_name"])] = m
            if r["velocity_sku"]:
                vmap[_k(r["velocity_sku"])] = (m, r["units_per_pack"])
        for m in skus:  # a master SKU is its own Velocity SKU unless a combo row says otherwise
            vmap.setdefault(_k(m), (m, 1.0))
    else:  # no SKU master: every Shopify / Velocity SKU is its own product, and FMS / China names are matched to it by title
        skus = sorted({s["sku"] for s in ships if s["sku"]} | set(titles))
        names = {m: titles.get(m, "") for m in skus}
        vmap = {_k(m): (m, 1.0) for m in skus}
        fmap = {_k(m): m for m in skus}
        bases = {}
        for m in skus:
            if titles.get(m):
                fmap.setdefault(_k(titles[m]), m)
                bases.setdefault(_k(titles[m].split(" — ")[0]), set()).add(m)  # "Product" alone, when it has a single variant
        for k, ms in bases.items():
            if len(ms) == 1:
                fmap.setdefault(k, next(iter(ms)))
        cmap = dict(fmap)

    matched = {}  # (source, name) -> (sku, name as written): matched by similar spelling, listed in the result so it can be checked

    def find(mp, keys, name, source):
        k = _k(name)
        m = mp.get(k)
        if m is not None or not k:
            return m
        if (source, k) not in matched:
            hit = difflib.get_close_matches(k, keys, n=1, cutoff=0.88)
            matched[(source, k)] = (mp[hit[0]], name) if hit else (None, name)
        return matched[(source, k)][0]

    def add(rows, mp, source):
        total = dict.fromkeys(skus, 0.0)
        keys = list(mp)
        for r in rows:
            if r["date"] is None or not (start <= r["date"] <= as_of):
                continue
            m = find(mp, keys, r["item"], source)
            if m is None:
                u = unmapped.setdefault((source, r["item"]), [0, 0])
                u[0] += r["qty"]; u[1] += 1
            else:
                total[m] += r["qty"]
        return total

    purchased, china_in = add(fms or [], fmap, "FMS"), add(china or [], cmap, "China")
    if fms is None:
        warnings.append("Purchases (Order to Stock) are not connected yet, so they count as 0. Paste the sheet link above.")
    if china is None:
        warnings.append("China arrivals are not connected yet, so they count as 0. Paste the sheet link above.")

    zero = lambda: dict.fromkeys(skus, 0.0)
    dispatched, rto_back, bk = zero(), zero(), {b: zero() for b in BUCKETS}
    odd, skipped = {}, 0
    for s in ships:
        hit = vmap.get(_k(s["sku"]))
        b = classify(s, as_of)
        if b and s["st"] not in KNOWN:
            odd[s["st"]] = odd.get(s["st"], 0) + 1
        counts_out = b is not None and (b != "packed" or packed_out)
        if counts_out and (s["out"] is None or not start <= s["out"] <= as_of):
            counts_out = False
            skipped += s["out"] is None
        back = s["st"] == "rto_delivered" and s["rto_day"] is not None and start <= s["rto_day"] <= as_of
        if not (counts_out or back):
            continue
        if hit is None:
            u = unmapped.setdefault(("Velocity", s["sku"]), [0, 0])
            u[0] += s["qty"]; u[1] += 1
            continue
        m, mult = hit
        units = s["qty"] * mult
        if counts_out:
            dispatched[m] += units
            bk[b][m] += units
            if b == "fwd_transit" and s["out"] and (as_of - s["out"]).days > stuck_fwd:
                exceptions.append({"type": "stuck_forward", "sku": m, "ref": s["oid"] or "-", "detail": f"{(as_of - s['out']).days} days since label, {int(units)} unit(s)"})
            if b == "rto_transit" and s["last"] and (as_of - s["last"]).days > stuck_rto:
                exceptions.append({"type": "stuck_rto", "sku": m, "ref": s["oid"] or "-", "detail": f"no scan for {(as_of - s['last']).days} days, {int(units)} unit(s)"})
        if back:
            rto_back[m] += units
    if odd:
        warnings.append("Unknown Velocity status counted as in transit: " + ", ".join(f"{k} ({v})" for k, v in odd.items()))
    if skipped:
        warnings.append(f"{skipped} shipment(s) had no label or order date and were skipped.")

    if opening is None:
        opening_s = zero()
        warnings.append("No opening count: stock is counted from the start date with opening stock 0 (add an opening count under Advanced if you have one).")
    else:
        opening_s = zero()
        for r in opening:
            if r["master_sku"] in opening_s:
                opening_s[r["master_sku"]] += r["qty"]
    phys = None
    if physical is not None:
        phys = {}
        for r in physical:
            phys[r["master_sku"]] = phys.get(r["master_sku"], 0) + r["qty"]

    stuck = {k: {e["sku"] for e in exceptions if e["type"] == k} for k in ("stuck_forward", "stuck_rto")}
    rows = []
    for m in skus:
        e = opening_s[m] + purchased[m] + china_in[m] - dispatched[m] + rto_back[m]
        ei = int(round(e))
        flags = []
        p = diff = None
        if ei < 0:
            flags.append("negative")
            exceptions.append({"type": "negative", "sku": m, "ref": "-", "detail": f"expected {ei}"})
        if phys is not None and m in phys:
            p, diff = int(round(phys[m])), int(round(phys[m])) - ei
            if abs(diff) > max(tol_units, tol_pct * abs(ei)):
                flags.append("mismatch")
                exceptions.append({"type": "mismatch", "sku": m, "ref": "-", "detail": f"expected {ei}, counted {p}, diff {diff:+d}"})
        flags += [k for k in ("stuck_forward", "stuck_rto") if m in stuck[k]]
        rows.append({
            "sku": m, "product": names.get(m, ""), "opening": int(round(opening_s[m])), "purchased": int(round(purchased[m])),
            "china": int(round(china_in[m])), "dispatched": int(round(dispatched[m])), "rto_back": int(round(rto_back[m])),
            "expected": ei, "available_soon": int(round(e + bk["rto_transit"][m])),
            **{b: int(round(bk[b][m])) for b in BUCKETS}, "physical": p, "diff": diff, "flags": flags})
    if not master:  # the whole Shopify catalogue is a candidate: keep only the SKUs that actually moved
        rows = [r for r in rows if r["physical"] is not None or any(r[c] for c in ("opening", "purchased", "china", "dispatched", "rto_back"))]
    auto = [{"source": s, "name": n, "sku": m} for (s, _k2), (m, n) in matched.items() if m]
    um = [{"source": s, "key": k, "qty": int(v[0]), "rows": v[1]} for (s, k), v in sorted(unmapped.items())]
    exceptions += [{"type": "unmapped", "sku": "-", "ref": u["source"], "detail": f"'{u['key']}' x{u['qty']}"} for u in um]
    summary = {
        "skus": len(rows), "auto_matched": len(auto), "expected_units": sum(r["expected"] for r in rows), "rto_transit_units": sum(r["rto_transit"] for r in rows),
        "dispatched_units": sum(r["dispatched"] for r in rows), "flagged_skus": sum(1 for r in rows if r["flags"]),
        "mismatches": sum("mismatch" in r["flags"] for r in rows), "negatives": sum("negative" in r["flags"] for r in rows),
        "stuck": sum(e["type"] in ("stuck_forward", "stuck_rto") for e in exceptions), "unmapped": len(um),
        "shipments": len(ships), "has_physical": physical is not None, "has_opening": opening is not None}
    params = {"start": start.isoformat(), "as_of": as_of.isoformat(), "tol_units": tol_units, "tol_pct": tol_pct,
              "stuck_fwd": stuck_fwd, "stuck_rto": stuck_rto, "packed_out": packed_out}
    return {"summary": summary, "params": params, "warnings": warnings, "recon": rows, "exceptions": exceptions, "unmapped": um, "auto_matched": auto}


def to_csv(result):
    cols = ["sku", "product", "opening", "purchased", "china", "dispatched", "rto_back", "expected", "available_soon",
            *BUCKETS, "physical", "diff", "flags"]
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(cols)
    for r in result["recon"]:
        w.writerow(["; ".join(r[c]) if c == "flags" else ("" if r[c] is None else r[c]) for c in cols])
    return "﻿" + buf.getvalue()  # BOM so Excel opens it as UTF-8


# ---------- database side (con = velocity.DB: run(sql, **named) -> rows) ----------

SHIP_COLS = "brand, sid, d->>'st', d->>'label', d->>'lastAt', d->>'dlv', d->'items', d->>'oid', day"


def load_ships(con, start, as_of, brands=None):
    """Shipments that can matter for [start, as_of], as flat per-item dicts. Only the few needed fields leave the database
    (customer names / phones / addresses stay in it).
      1. orders placed from (start - 10 days): their label can fall in the window
      2. every rto_delivered shipment from (start - 75 days): RTOs return weeks after dispatch, an order from before `start` can land back in it
    The cheap text LIKE runs before the jsonb cast, so only the few RTO rows pay for it.
    (ponytail: ~200k shipments a month is ~15 s on a slow link; SQL-side grouping of identical shipments was tried and was slower.)"""
    kw = {"lo": (start - timedelta(10)).isoformat(), "rlo": (start - timedelta(75)).isoformat(), "hi": as_of.isoformat()}
    b = ""
    if brands:
        b, kw["b"] = " AND brand = ANY(:b)", list(brands)
    q = "SELECT " + SHIP_COLS + " FROM (SELECT brand, sid, day, data::jsonb AS d FROM velocity.shipments WHERE day BETWEEN :{lo} AND :hi" + b + "{extra}) t"
    seen = {}
    for lo, extra in (("lo", ""), ("rlo", " AND data LIKE '%\"st\": \"rto_delivered\"%' AND data::jsonb->>'st' = 'rto_delivered'")):
        for brand, sid, st, label, last_at, dlv, items, oid, day in con.run(q.format(lo=lo, extra=extra), **kw):
            seen[sid] = (brand, st or "", label, last_at, dlv, items or [], oid, day)
    out = []
    for brand, st, label, last_at, dlv, items, oid, day in seen.values():
        last = ist_day(last_at)
        base = {"brand": brand, "st": st, "out": ist_day(label) or pdate(day), "dlv": ist_day(dlv), "last": last,
                "rto_day": last if st == "rto_delivered" else None, "oid": oid}
        for it in items:  # [sku, name, qty, price, ...]
            sku = (it[0] or it[1] or "").strip() if it else ""
            if sku:
                out.append({**base, "sku": sku, "qty": num(it[2]) if len(it) > 2 and it[2] else 1.0})
    return out


def brands_in_db(con):
    return [r[0] for r in con.run("SELECT DISTINCT brand FROM velocity.shipments ORDER BY brand")]


def titles_in_db(con, brands=None):
    q, kw = "SELECT brand, sku, title FROM velocity.products", {}
    if brands:
        q, kw = q + " WHERE brand = ANY(:b)", {"b": list(brands)}
    return {sku: title for _b, sku, title in con.run(q, **kw) if sku and not sku.startswith("#")}


def starter_master(con):
    """A SKU master to start from: every Shopify product SKU, ready to be filled with the FMS / China names."""
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["master_sku", "velocity_sku", "product_name", "fms_name", "china_name", "units_per_pack"])
    for sku, title in sorted(titles_in_db(con).items()):
        w.writerow([sku, sku, title, "", "", 1])
    return "﻿" + buf.getvalue()


# ---------- uploaded inputs, kept in velocity.kv ----------

def save_input(con, kind, name, text, link=None):
    """text = the file's contents (already read from `link` when the source is a Google Sheet, which is then re-read on every run)."""
    if kind not in KINDS:
        raise ValueError(f"unknown input '{kind}'")
    n = len(parse_csv(text, kind)) if text.strip() else 0  # validates headers now, so a bad file never gets saved
    if text.strip():
        v = json.dumps({"name": name, "at": int(time.time()), "rows": n, "text": text, **({"link": link} if link else {})})
        con.run("INSERT INTO velocity.kv VALUES (:k, :v) ON CONFLICT (k) DO UPDATE SET v = excluded.v", k=f"stock:{kind}", v=v)
    else:
        con.run("DELETE FROM velocity.kv WHERE k = :k", k=f"stock:{kind}")
    return n


def saved_inputs(con):
    rows = con.run("SELECT k, v FROM velocity.kv WHERE k LIKE 'stock:%'")
    return {k.split(":", 1)[1]: json.loads(v) for k, v in rows}


def state(con):
    saved = saved_inputs(con)
    return {"inputs": {k: {**{kk: saved[k][kk] for kk in ("name", "at", "rows")}, "linked": bool(saved[k].get("link"))} for k in saved},
            "brands": brands_in_db(con), "skus": len(titles_in_db(con)), "today": datetime.now(IST).date().isoformat()}


def refresh_links(con, saved, max_age=300):
    """A linked Google Sheet is re-read when our copy is older than `max_age` s, so purchases are always current; a failed read keeps the last copy."""
    for kind, s in saved.items():
        if s.get("link") and time.time() - s["at"] > max_age:
            try:
                text = fetch_sheet(s["link"])
                s.update(text=text, rows=len(parse_csv(text, kind)), at=int(time.time()))
            except ValueError:
                continue
            con.run("INSERT INTO velocity.kv VALUES (:k, :v) ON CONFLICT (k) DO UPDATE SET v = excluded.v", k=f"stock:{kind}", v=json.dumps(s))


def run(con, params):
    saved = saved_inputs(con)
    refresh_links(con, saved)
    get = lambda k: parse_csv(saved[k]["text"], k) if k in saved else None
    start, as_of = pdate(params.get("start")), pdate(params.get("as_of"))
    if not start or not as_of:
        raise ValueError("start / as_of must be dates (YYYY-MM-DD)")
    if as_of < start:
        raise ValueError("as_of is before the start date")
    brands = [b for b in params.get("brands") or [] if b] or None
    res = reconcile(get("master"), get("fms"), get("china"), load_ships(con, start, as_of, brands), get("opening"), get("physical"),
                    start=start, as_of=as_of, titles=titles_in_db(con, brands), tol_units=int(params.get("tol_units", 2)),
                    tol_pct=float(params.get("tol_pct", 0.02)), packed_out=bool(params.get("packed_out", True)))
    res["params"]["brands"] = brands or "all"
    return res

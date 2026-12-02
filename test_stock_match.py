"""Hand-computed check, no database needed. Run: python test_stock_match.py"""
from datetime import date as D

import stock_match as S

master = S.parse_csv("master_sku,velocity_sku,product_name,fms_name,china_name,units_per_pack\n"
                     "A,a-1,Alpha,Alpha FMS,Alpha CN,1\nA,a-2,Alpha,,,2\n", "master")
fms = S.parse_csv("item,qty,date\nAlpha FMS,5,03/09/2026\nNope,9,03/09/2026\n", "fms")
china = S.parse_csv("item,qty,date\nAlpha CN,3,2026-09-05\n", "china")
opening = S.parse_csv("master_sku,qty\nA,10\n", "opening")


def ship(sku, st, out, dlv=None, rto_day=None, last=None, qty=1, oid="o"):
    return dict(sku=sku, qty=qty, st=st, out=out, dlv=dlv, rto_day=rto_day, last=last, oid=oid)


ships = [
    ship("a-1", "delivered", D(2026, 9, 2), dlv=D(2026, 9, 5)),
    ship("a-1", "rto_delivered", D(2026, 9, 3), rto_day=D(2026, 9, 10), last=D(2026, 9, 10)),
    ship("a-2", "in_transit", D(2026, 9, 4)),                                   # pack of 2 = 2 units, stuck forward
    ship("a-1", "rto_in_transit", D(2026, 9, 20), last=D(2026, 9, 25)),          # 5 days idle < 7: not stuck
    ship("zz-9", "delivered", D(2026, 9, 5), dlv=D(2026, 9, 8)),                 # unmapped
    ship("a-1", "pending", D(2026, 9, 6)),                                       # never left the shelf
    ship("a-1", "rto_delivered", D(2026, 8, 20), rto_day=D(2026, 9, 12)),        # dispatched before `start`, back inside it: +1 only
    ship("a-1", "ready_for_pickup", D(2026, 9, 29)),                             # packed
]


def run(physical_qty=None, **kw):
    phys = None if physical_qty is None else S.parse_csv(f"master_sku,qty\nA,{physical_qty}\n", "physical")
    return S.reconcile(master, fms, china, ships, opening, phys, start=D(2026, 9, 1), as_of=D(2026, 9, 30), **kw)


r = run(12)
a = r["recon"][0]
# 10 opening + 5 fms + 3 china - (1 delivered + 1 rto_delivered + 2 transit + 1 rto_transit + 1 packed) + 2 rto back = 13
assert a["dispatched"] == 6 and a["rto_back"] == 2 and a["expected"] == 14, a
assert (a["delivered"], a["rto_delivered"], a["fwd_transit"], a["rto_transit"], a["packed"]) == (1, 1, 2, 1, 1), a
assert sum(a[b] for b in S.BUCKETS) == a["dispatched"]
assert a["available_soon"] == 15 and a["diff"] == -2 and "mismatch" not in a["flags"]
assert "stuck_forward" in a["flags"] and "stuck_rto" not in a["flags"]
assert {(u["source"], u["key"]) for u in r["unmapped"]} == {("FMS", "Nope"), ("Velocity", "zz-9")}
assert "mismatch" in run(11)["recon"][0]["flags"]
b = run(packed_out=False)["recon"][0]  # the packed parcel stays on the shelf
assert b["dispatched"] == 5 and b["expected"] == 15 and b["packed"] == 0, b
no_master = S.reconcile(None, None, None, ships, None, None, start=D(2026, 9, 1), as_of=D(2026, 9, 30))
assert not any("SKU master" in w for w in no_master["warnings"]) and {x["sku"] for x in no_master["recon"]} == {"a-1", "a-2", "zz-9"}
assert S.to_csv(r).startswith("﻿sku,product")
for bad in ("sku,qty\nA,1\n",):
    try:
        S.parse_csv(bad, "fms"); raise SystemExit("expected ValueError")
    except ValueError as e:
        assert "missing column 'date'" in str(e)  # 'sku' is an accepted alias for item, so date is what is missing
assert S.pdate("5/9/2026") == D(2026, 9, 5) and S.pdate("2026-09-05T10:00:00Z") == D(2026, 9, 5) and S.pdate("5-Sep-2026") == D(2026, 9, 5)
# no upload needed: Shopify titles are the master, names are matched by title, then by similar spelling; untouched catalogue SKUs stay hidden
titles = {"led-1": "LED Strip Light — 5m", "led-2": "LED Strip Light — 10m", "mug-1": "Coffee Mug", "idle-1": "Never Sold Thing"}
form = S.parse_csv("Order to Stock\nTimestamp,Product Name,Supplier,Quantity Received\n03/09/2026 10:15:00,coffee mug,Acme,40\n04/09/2026 09:00:00,Coffe Mug,Acme,10\n"
                   "05/09/2026 09:00:00,LED Strip Light — 5m,Acme,7\n06/09/2026 09:00:00,Totally Unknown,Acme,3\n", "fms")
assert [(r["item"], r["qty"], r["date"]) for r in form][:2] == [("coffee mug", 40.0, D(2026, 9, 3)), ("Coffe Mug", 10.0, D(2026, 9, 4))]  # title row skipped, loose headers
ships2 = [ship("mug-1", "delivered", D(2026, 9, 7), dlv=D(2026, 9, 9)), ship("led-1", "delivered", D(2026, 9, 7), dlv=D(2026, 9, 9), qty=2)]
auto = S.reconcile(None, form, None, ships2, None, None, start=D(2026, 9, 1), as_of=D(2026, 9, 30), titles=titles)
by = {x["sku"]: x for x in auto["recon"]}
assert set(by) == {"mug-1", "led-1"}, set(by)  # idle-1 / led-2 never moved: hidden
assert by["mug-1"]["purchased"] == 50 and by["mug-1"]["expected"] == 49, by["mug-1"]  # exact title (40) + one-letter typo matched by similarity (10), minus 1 sold
assert by["led-1"]["purchased"] == 7 and by["led-1"]["expected"] == 5, by["led-1"]
assert [(a["name"], a["sku"]) for a in auto["auto_matched"]] == [("Coffe Mug", "mug-1")] and auto["summary"]["auto_matched"] == 1
assert {(u["source"], u["key"]) for u in auto["unmapped"]} == {("FMS", "Totally Unknown")}
assert S.parse_csv("Product,Qty,Date\nA,1,2026-09-01\n", "fms")[0]["item"] == "A"  # exact headers still work
try:
    S.fetch_sheet("https://example.com/not-a-sheet")
    raise SystemExit("expected ValueError")
except ValueError as e:
    assert "Google Sheets link" in str(e)
# order-tracker china sheet: last "Actual" column = arrival; unfinished orders are skipped
_o = S.parse_csv("Timestamp,Product Name,Quantity,Actual,Actual\n01/11/2026,A,10,01/11/2026,05/11/2026\n01/11/2026,B,20,01/11/2026,\n", "china")
assert len(_o) == 1 and _o[0]["qty"] == 10 and str(_o[0]["date"]) == "2026-11-05", _o
print("ok")

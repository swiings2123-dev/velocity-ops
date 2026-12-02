"""No database needed. Run: python test_order_items.py"""
import json

import velocity as V

calls = []


def fake_shopify(brand, query, variables=None):
    calls.append(variables["ids"])
    return {"nodes": [{"legacyResourceId": i.rsplit("/", 1)[1], "lineItems": {"nodes": [
        {"sku": "S-" + i[-1], "title": "Mug", "variantTitle": "Red", "currentQuantity": 2},
        {"sku": "GONE", "title": "Removed", "variantTitle": None, "currentQuantity": 0}]}} for i in variables["ids"]]}


class Con:  # id "2" already has its items stored
    def run(self, sql, **kw):
        return [("2", json.dumps([["S-9", "Kept", 1]])), ("3", None)]


V.shopify = fake_shopify
orders = [{"id": str(i), "fs": "UNFULFILLED"} for i in (1, 2, 3)] + [{"id": "4", "fs": "FULFILLED"}]
V.attach_order_items(Con(), "B", orders)
by = {o["id"]: o.get("li") for o in orders}
assert by["2"] == [["S-9", "Kept", 1]], by                     # carried over, not fetched again
assert by["1"] == [["S-1", "Mug — Red", 2]] and by["3"] == [["S-3", "Mug — Red", 2]], by  # new ones fetched; removed line dropped
assert by["4"] is None and calls == [["gid://shopify/Order/1", "gid://shopify/Order/3"]], (by, calls)  # fulfilled orders are never looked up
print("ok")

# KwikShip mirrors: hidden up to the brand's last KwikShip day, real afterwards
rows = [{"st": s, "date": d} for s in ("pending", "cancelled", "delivered") for d in ("2026-10-10T05:00:00Z", "2026-11-18T05:00:00Z")] + [{"st": "pending", "date": "2026-10-10T05:00:00Z", "src": "kwikship"}]
kept = [(r["st"], r["date"][:10], r.get("src")) for r in V.drop_kwik_mirrors(rows, "2026-10-23")]
assert kept == [("pending", "2026-11-18", None), ("cancelled", "2026-11-18", None), ("delivered", "2026-10-10", None), ("delivered", "2026-11-18", None), ("pending", "2026-10-10", "kwikship")], kept
print("ok")

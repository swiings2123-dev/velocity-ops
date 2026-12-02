# python test_ship_cost.py — the ops team's expected-cost model, checked against hand sums from the rate cards.
from velocity import DLV, freight, grams, ship_cost, slab_rate

near = lambda a, b: a is not None and abs(a - b) < 0.011

# PDF agreement (C/D = average of C1/C2, D1/D2): 600 g forward = first 250 g + one 350 g slab
assert [slab_rate(DLV["fwd"], 600, z) for z in range(6)] == [26, 28, 31, 34, 36, 36]
assert slab_rate(DLV["fwd"], 700, 2) == 25 + 6 + 13 and slab_rate(DLV["rto"], 700, 3) == 19 + 12 + 18.5
assert (grams(300), grams("80"), grams(""), grams(None)) == (300, 80, None, None)

sheet = {"Skiip": {"mirror sheet": ("Mirror Sheet", 300)}, "Sahidukan": {"egg opener": ("Egg Opener", 60)},
         "TalkShit": {"tee": ("Tee", 260)}}
item = lambda name, qty=1: [["X", None, qty, 0, name]]
own = {"b": "Skiip", "carrier": "Direct Delhivery", "zone": "zone_c", "items": item("Mirror Sheet — Pack of 1")}
# own Delhivery, 300 g zone C, COD ₹999: fwd 31, RTO 26 × 45%, COD max(21, 14.99) × 55%
assert near(ship_cost({**own, "cod": True, "amt": 999}, sheet, {}), (31 + 0.45 * 26 + 0.55 * 21) * 1.18)
assert near(ship_cost({**own, "cod": False, "amt": 999}, sheet, {}), (31 + 0.05 * 26) * 1.18)
# two pieces = 600 g, still one slab above 250 g; COD 1.5% of ₹2,000 = ₹30 beats ₹21
assert near(ship_cost({**own, "cod": True, "amt": 2000, "items": item("Mirror Sheet", 2)}, sheet, {}), (31 + 0.45 * 26 + 0.55 * 30) * 1.18)
# KwikShip: zone from the pincode map, GoKwik 250 g slab, COD ₹21 flat; zone F has no GoKwik rate
kw = {"b": "Sahidukan", "src": "kwikship", "zip": "110001", "cod": True, "amt": 499, "items": item("Egg Opener")}
assert near(ship_cost(kw, sheet, {"110001": "zone_b"}), (24 + 0.45 * 17 + 0.55 * 21) * 1.18)
assert ship_cost(kw, sheet, {"110001": "zone_f"}) is None
assert freight({"src": "kwikship", "b": "Sahidukan"}, 900, 0)[0] == 40 and freight({"src": "kwikship", "b": "Sahidukan"}, 1200, 0)[0] == 80
# Velocity cards: Ekart 0.5 kg + 5% surcharge on freight only; Amazon 250G above 250 g moves to the 0.5 kg card
tee = {"b": "TalkShit", "zone": "zone_c", "cod": False, "amt": 799, "items": item("Tee")}
assert near(ship_cost({**tee, "carrier": "Ekart Standard"}, sheet, {}), (29 * 1.05 + 0.05 * 29 * 1.05) * 1.18)
assert freight({**tee, "carrier": "Amazon Standard 250G"}, 260, 2)[0] == 32 * 1.05
assert freight({**tee, "carrier": "Amazon Standard 250G"}, 200, 2)[0] == 23 * 1.05
assert freight({**tee, "carrier": "Pikndel NDD"}, 260, 4) is None  # Pikndel doesn't serve zone E
# no courier yet -> brand's main courier (TalkShit: Velocity's Delhivery 0.5 kg mail rate); no weight -> not costed
assert freight({**tee, "carrier": None}, 260, 2) == (31, 26, 21)
assert ship_cost({**tee, "carrier": "Ekart Standard", "items": item("Unknown")}, sheet, {}) is None
print("ship cost ok")

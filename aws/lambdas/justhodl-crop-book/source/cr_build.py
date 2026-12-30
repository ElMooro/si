"""cr_build - world crop supply and demand from USDA's Production, Supply and Distribution records (Bloomberg CROP / WASDE screens
built for JustHodl, 2026-12-30, on Khalid's "Keep adding all the features from Bloomberg that my system dont have yet").

Pure functions, no I/O, no clock. The handler passes PSD rows (USDA FAS psd_alldata.csv: Commodity_Description, Country_Code,
Country_Name, Market_Year, Calendar_Year, Month, Attribute_Description, Unit_Description, Value), monthly prices
({crop: [[YYYY-MM, price], ...]}) and the day.

World = the sum of every country USDA lists (PSD has no world row). Stocks-to-use = ending stocks / domestic consumption.
"World without China" is shown beside it because China's state stocks are large and do not reach the world market.
Numbers are USDA's newest estimates (earlier years revised); the newest market year is a projection.
"""
from __future__ import annotations

# crop key, PSD name, display name, price series (IMF via FRED), month the market year starts (for the price year), unit words
CROPS = [
    ("corn", "Corn", "Corn", "PMAIZMTUSDM", 9, "million tonnes"),
    ("soybeans", "Oilseed, Soybean", "Soybeans", "PSOYBUSDM", 9, "million tonnes"),
    ("wheat", "Wheat", "Wheat", "PWHEAMTUSDM", 6, "million tonnes"),
    ("rice", "Rice, Milled", "Rice", "PRICENPQUSDM", 8, "million tonnes"),
    ("soymeal", "Meal, Soybean", "Soybean meal", "PSMEAUSDM", 10, "million tonnes"),
    ("soyoil", "Oil, Soybean", "Soybean oil", "PSOILUSDM", 10, "million tonnes"),
    ("palmoil", "Oil, Palm", "Palm oil", "PPOILUSDM", 10, "million tonnes"),
    ("rapeseed", "Oilseed, Rapeseed", "Rapeseed", "PROILUSDM", 7, "million tonnes"),
    ("sugar", "Sugar, Centrifugal", "Sugar", "PSUGAISAUSDM", 10, "million tonnes"),
    ("cotton", "Cotton", "Cotton", "PCOTTINDUSDM", 8, "million 480 lb bales"),
    ("coffee", "Coffee, Green", "Coffee", "PCOFFOTMUSDM", 10, "million 60 kg bags"),
    ("barley", "Barley", "Barley", "PBARLUSDM", 6, "million tonnes"),
    ("sorghum", "Sorghum", "Sorghum", None, 9, "million tonnes"),     # the IMF sorghum price is not on FRED (ops 15040): no price line
]
# livestock, meat and dairy (Bloomberg's livestock screens, 2026-12-30 round two: "Keep adding whatever data and tools my system is missing
# from bloomberg"): same USDA file, calendar years. Meat prices are the IMF's monthly world prices through FRED; dairy and herds have none.
MEATS = [
    ("beef", "Meat, Beef and Veal", "Beef and veal", "PBEEFUSDM", 1, "million tonnes, carcass weight", "meat"),
    ("pork", "Meat, Swine", "Pork", "PPORKUSDM", 1, "million tonnes, carcass weight", "meat"),
    ("chicken", "Meat, Chicken", "Chicken", "PPOULTUSDM", 1, "million tonnes, ready to cook", "meat"),
    ("cattle", "Animal Numbers, Cattle", "Cattle herd", None, 1, "million head", "herd"),
    ("hogs", "Animal Numbers, Swine", "Hog herd", None, 1, "million head", "herd"),
    ("milk", "Dairy, Milk, Fluid", "Milk", None, 1, "million tonnes", "dairy"),
    ("cheese", "Dairy, Cheese", "Cheese", None, 1, "million tonnes", "dairy"),
    ("butter", "Dairy, Butter", "Butter", None, 1, "million tonnes", "dairy"),
]
BY_PSD = {c[1]: c for c in CROPS + MEATS}
KEEP = {"Production", "Domestic Consumption", "Ending Stocks", "Beginning Stocks", "Exports", "Imports", "Area Harvested", "Yield",
        "Total Supply", "Feed Dom. Consumption", "Domestic Use", "Human Dom. Consumption", "Total Slaughter", "Cows In Milk",
        "Beef Cows Beg. Stocks", "Sow Beginning Stocks"}
USE_ATTRS = ("Domestic Consumption", "Domestic Use", "Human Dom. Consumption")   # cotton says Domestic Use, sugar Human Dom. Consumption
FIRST_SHOWN = 1996
BIG_COUNTRIES = 8


def num(x):
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if v == v else None


def collect(rows):
    """rows of psd_alldata.csv (dicts) -> {crop: {year: {country_code: {attr: value}}}}, names {code: name}, units {crop: {attr: unit}},
    updated {crop: {year: "YYYY-MM"}} (when USDA last changed that market year)"""
    data, names, units, upd = {}, {}, {}, {}
    for r in rows:
        c = BY_PSD.get(r.get("Commodity_Description"))
        a = r.get("Attribute_Description")
        if not c or a not in KEEP:
            continue
        y, v = int(num(r.get("Market_Year")) or 0), num(r.get("Value"))
        if not y or v is None:
            continue
        cc = r.get("Country_Code") or ""
        names[cc] = r.get("Country_Name") or cc
        data.setdefault(c[0], {}).setdefault(y, {}).setdefault(cc, {})[a] = v
        units.setdefault(c[0], {})[a] = r.get("Unit_Description") or ""
        cy, m = r.get("Calendar_Year"), r.get("Month")
        if cy and m:
            stamp = "%s-%02d" % (cy, int(num(m) or 0))
            if stamp > upd.setdefault(c[0], {}).get(y, ""):
                upd[c[0]][y] = stamp
    return data, names, units, upd


def scale(unit):
    """PSD value -> millions of the display unit (most lines are in thousands)"""
    u = (unit or "").upper()
    if "1000" in u:
        return 0.001
    return 1e-6 if "(MT)" in u or "BAGS" in u else 0.001


def world_rows(by_year, units, skip=()):
    out = []
    for y in sorted(by_year):
        tot = {}
        for cc, at in by_year[y].items():
            if cc in skip:
                continue
            for a, v in at.items():
                if a in ("Yield",) or a in USE_ATTRS:
                    continue
                tot[a] = tot.get(a, 0) + v
            ua = next((a for a in USE_ATTRS if a in at), None)
            if ua:
                tot["Domestic Consumption"] = tot.get("Domestic Consumption", 0) + at[ua]
                units.setdefault("Domestic Consumption", units.get(ua))
        if not tot.get("Production"):
            continue
        row = {"y": y}
        for a, key in (("Production", "prod"), ("Domestic Consumption", "use"), ("Ending Stocks", "stocks"), ("Exports", "exports"),
                       ("Area Harvested", "area"), ("Beginning Stocks", "begin")):
            if a in tot:
                row[key] = round(tot[a] * scale(units.get(a)), 3)
        if row.get("use"):
            row["stu"] = round(100.0 * row.get("stocks", 0) / row["use"], 2)
            row["gap"] = round(row["prod"] - row["use"], 3)
        if row.get("area") and row.get("prod") and "area" in row:
            row["yield"] = round(row["prod"] / row["area"], 4)     # millions of units per million hectares = units a hectare
        out.append(row)
    for i, r in enumerate(out):
        p = out[i - 1] if i and out[i - 1]["y"] == r["y"] - 1 else None
        if p:
            for k in ("prod", "use", "stocks"):
                if r.get(k) is not None and p.get(k):
                    r[k + "_yoy"] = round(100.0 * (r[k] / p[k] - 1), 2)
            if r.get("stu") is not None and p.get("stu") is not None:
                r["stu_chg"] = round(r["stu"] - p["stu"], 2)
    return out


def rank_in_record(rows, key, since=FIRST_SHOWN):
    """where the newest value stands in the record since `since` (0 = lowest, 100 = highest)"""
    vals = [r[key] for r in rows if r["y"] >= since and r.get(key) is not None]
    if len(vals) < 5:
        return None
    last = vals[-1]
    return round(100.0 * sum(1 for v in vals[:-1] if v < last) / (len(vals) - 1), 1)


def leaders(by_year, names, units, y, attr, n=BIG_COUNTRIES):
    row = by_year.get(y) or {}
    tot = sum(at.get(attr, 0) for at in row.values())
    if tot <= 0:
        return []
    top = sorted(((cc, at.get(attr, 0)) for cc, at in row.items() if at.get(attr, 0) > 0), key=lambda x: -x[1])[:n]
    prev = by_year.get(y - 1) or {}
    out = []
    for cc, v in top:
        b = (prev.get(cc) or {}).get(attr)
        out.append({"cc": cc, "n": names.get(cc, cc), "v": round(v * scale(units.get(attr)), 3), "share": round(100.0 * v / tot, 1),
                    "yoy": round(100.0 * (v / b - 1), 1) if b else None})
    return out


def price_years(series, start_month):
    """average price over each market year (the 12 months from the start month of year y) -> {y: price}"""
    by = {}
    for d, v in series or []:
        try:
            yy, mm = int(d[:4]), int(d[5:7])
        except (TypeError, ValueError):
            continue
        y = yy if mm >= start_month else yy - 1
        by.setdefault(y, []).append(v)
    return {y: round(sum(v) / len(v), 3) for y, v in by.items() if len(v) == 12}


def curve_fit(pairs):
    """log price against stocks-to-use: slope (percent price change per point of stocks-to-use) and correlation"""
    import math
    pts = [(s, math.log(p)) for s, p in pairs if s is not None and p and p > 0]
    if len(pts) < 8:
        return None
    n = len(pts)
    mx, my = sum(x for x, _ in pts) / n, sum(y for _, y in pts) / n
    sxx = sum((x - mx) ** 2 for x, _ in pts)
    syy = sum((y - my) ** 2 for _, y in pts)
    sxy = sum((x - mx) * (y - my) for x, y in pts)
    if sxx <= 0 or syy <= 0:
        return None
    return {"n": n, "slope_pct": round(100.0 * (math.exp(sxy / sxx) - 1), 2), "corr": round(sxy / math.sqrt(sxx * syy), 3)}


def next_year_test(rows, prices, key="stu_xc"):
    """honest-labelled check: when a market year's stocks-to-use (without China) is in the lowest third of the record before it
    (expanding, no look-ahead in the ranking; numbers are USDA's revised ones), what did the price do in the next market year,
    against all years? Returns counts and average price change."""
    low, other = [], []
    seen = []
    for r in rows:
        v = r.get(key)
        y = r["y"]
        if v is None:
            continue
        a, b = prices.get(y), prices.get(y + 1)
        if len(seen) >= 10 and a and b and y >= FIRST_SHOWN - 10:
            pct_rank = sum(1 for s in seen if s < v) / len(seen)
            ch = 100.0 * (b / a - 1)
            (low if pct_rank < 1 / 3 else other).append(ch)
        seen.append(v)
    if len(low) < 4 or len(other) < 4:
        return None
    avg = lambda xs: round(sum(xs) / len(xs), 1)
    return {"low_n": len(low), "low_avg": avg(low), "low_up": round(100.0 * sum(1 for x in low if x > 0) / len(low)),
            "other_n": len(other), "other_avg": avg(other), "other_up": round(100.0 * sum(1 for x in other if x > 0) / len(other))}


def crop_doc(key, data, names, units, upd, prices):
    c = next(x for x in CROPS if x[0] == key)
    by_year = data.get(key) or {}
    u = units.get(key) or {}
    world = world_rows(by_year, u)
    xc = {r["y"]: r for r in world_rows(by_year, u, skip=("CH",))}
    py = price_years(prices.get(c[3]), c[4])
    for r in world:
        x = xc.get(r["y"]) or {}
        r["stu_xc"] = x.get("stu")
        r["stocks_xc"] = x.get("stocks")
        r["price"] = py.get(r["y"])
    if not world:
        return None
    last = world[-1]
    y = last["y"]
    fit = curve_fit([(r.get("stu_xc"), r.get("price")) for r in world if r["y"] >= FIRST_SHOWN and r["y"] < y])
    return {"k": key, "n": c[2], "unit": c[5], "price_id": c[3], "price_start_month": c[4], "year": y,
            "years_label": "%d/%02d" % (y, (y + 1) % 100), "updated": (upd.get(key) or {}).get(y),
            "now": last, "prev": world[-2] if len(world) > 1 else None,
            "rank": {k: rank_in_record(world, k) for k in ("stu", "stu_xc", "stocks", "prod", "use")},
            "rows": [r for r in world if r["y"] >= 1960],
            "producers": leaders(by_year, names, u, y, "Production"), "exporters": leaders(by_year, names, u, y, "Exports"),
            "importers": leaders(by_year, names, u, y, "Imports"), "holders": leaders(by_year, names, u, y, "Ending Stocks"),
            "us": us_row(by_year, u, y), "curve": fit, "test": next_year_test(world, py),
            "prices": (prices.get(c[3]) or [])[-360:]}


def us_row(by_year, units, y):
    out = []
    for yy in range(y - 9, y + 1):
        at = (by_year.get(yy) or {}).get("US")
        if not at or not at.get("Production"):
            continue
        r = {"y": yy}
        at = dict(at)
        ua = next((a for a in USE_ATTRS if a in at), None)
        if ua:
            at["Domestic Consumption"] = at[ua]
        for a, k in (("Production", "prod"), ("Domestic Consumption", "use"), ("Ending Stocks", "stocks"), ("Exports", "exports")):
            if a in at:
                r[k] = round(at[a] * scale(units.get(a) or units.get(ua or "")), 3)
        if r.get("use") or r.get("exports"):
            r["stu"] = round(100.0 * r.get("stocks", 0) / ((r.get("use") or 0) + (r.get("exports") or 0)), 2)   # US: stocks / total use incl. exports, as USDA states it
        out.append(r)
    return out


def board(crops):
    out = []
    for d in crops:
        n, p = d["now"], d.get("prev") or {}
        out.append({"k": d["k"], "n": d["n"], "years": d["years_label"], "unit": d["unit"], "prod": n.get("prod"), "prod_yoy": n.get("prod_yoy"),
                    "use": n.get("use"), "use_yoy": n.get("use_yoy"), "stocks": n.get("stocks"), "stu": n.get("stu"), "stu_chg": n.get("stu_chg"),
                    "stu_xc": n.get("stu_xc"), "stu_xc_chg": round(n["stu_xc"] - p["stu_xc"], 2) if n.get("stu_xc") is not None and p.get("stu_xc") is not None else None,
                    "rank_xc": d["rank"].get("stu_xc"), "gap": n.get("gap"), "updated": d.get("updated"),
                    "price": (d["prices"] or [[None, None]])[-1][1], "price_at": (d["prices"] or [[None]])[-1][0],
                    "price_yoy": price_yoy(d["prices"]), "tight": tightness(d["rank"].get("stu_xc"))})
    return out


def price_yoy(series):
    if not series or len(series) < 13:
        return None
    a, b = series[-1][1], series[-13][1]
    return round(100.0 * (a / b - 1), 1) if a and b else None


def tightness(rank):
    if rank is None:
        return None
    if rank <= 15:
        return "very tight"
    if rank <= 33:
        return "tight"
    if rank >= 85:
        return "very loose"
    if rank >= 67:
        return "loose"
    return "normal"


def revisions(snap_now, snap_before):
    """month-on-month change in USDA's world numbers for each crop's newest market year, from two monthly snapshots
    ({crop: {"y": year, "prod", "use", "stocks", "stu"}})"""
    out = []
    for k, a in (snap_now or {}).items():
        b = (snap_before or {}).get(k)
        if not b or b.get("y") != a.get("y"):
            continue
        row = {"k": k, "y": a["y"]}
        for f in ("prod", "use", "stocks", "stu"):
            if a.get(f) is not None and b.get(f) is not None:
                row[f] = round(a[f] - b[f], 3)
        out.append(row)
    return out


def snapshot(crops):
    return {d["k"]: {"y": d["year"], "prod": d["now"].get("prod"), "use": d["now"].get("use"), "stocks": d["now"].get("stocks"),
                     "stu": d["now"].get("stu"), "stu_xc": d["now"].get("stu_xc")} for d in crops}


def meat_doc(key, data, names, units, upd, prices):
    """one livestock, meat or dairy line: world output, use, trade and (herds) beginning herd each calendar year since 1960, who makes,
    sells and buys it, the US years and the IMF world price where there is one"""
    c = next(x for x in MEATS if x[0] == key)
    by_year = data.get(key) or {}
    u = units.get(key) or {}
    world = world_rows(by_year, u)
    if not world:
        return None
    py = price_years(prices.get(c[3]), c[4]) if c[3] else {}
    for r in world:
        r["price"] = py.get(r["y"])
        r.pop("stu", None)
        r.pop("stu_chg", None)
        r.pop("gap", None)
        if c[6] == "herd":
            sl = sum(at.get("Total Slaughter", 0) for at in (by_year.get(r["y"]) or {}).values())
            r["slaughter"] = round(sl * scale(u.get("Total Slaughter")), 3) if sl else None
    for i, r in enumerate(world):
        p = world[i - 1] if i and world[i - 1]["y"] == r["y"] - 1 else None
        if p and r.get("exports") is not None and p.get("exports"):
            r["exports_yoy"] = round(100.0 * (r["exports"] / p["exports"] - 1), 2)
        if p and r.get("begin") is not None and p.get("begin"):
            r["begin_yoy"] = round(100.0 * (r["begin"] / p["begin"] - 1), 2)
    last = world[-1]
    y = last["y"]
    return {"k": key, "n": c[2], "unit": c[5], "kind": c[6], "price_id": c[3], "year": y, "updated": (upd.get(key) or {}).get(y),
            "now": last, "prev": world[-2] if len(world) > 1 else None,
            "rank": {k: rank_in_record(world, k) for k in ("prod", "use", "exports", "begin")},
            "rows": [r for r in world if r["y"] >= 1960],
            "producers": leaders(by_year, names, u, y, "Production"), "exporters": leaders(by_year, names, u, y, "Exports"),
            "importers": leaders(by_year, names, u, y, "Imports"),
            "herds": leaders(by_year, names, u, y, "Beginning Stocks") if c[6] == "herd" else [],
            "us": us_row(by_year, u, y), "prices": (prices.get(c[3]) or [])[-360:] if c[3] else []}


def meat_board(meats):
    out = []
    for d in meats:
        n = d["now"]
        out.append({"k": d["k"], "n": d["n"], "kind": d["kind"], "year": d["year"], "unit": d["unit"], "prod": n.get("prod"), "prod_yoy": n.get("prod_yoy"),
                    "use": n.get("use"), "use_yoy": n.get("use_yoy"), "exports": n.get("exports"), "exports_yoy": n.get("exports_yoy"),
                    "herd": n.get("begin") if d["kind"] == "herd" else None, "herd_yoy": n.get("begin_yoy") if d["kind"] == "herd" else None,
                    "rank_prod": d["rank"].get("prod"), "updated": d.get("updated"),
                    "price": (d["prices"] or [[None, None]])[-1][1], "price_at": (d["prices"] or [[None]])[-1][0], "price_yoy": price_yoy(d["prices"])})
    return out

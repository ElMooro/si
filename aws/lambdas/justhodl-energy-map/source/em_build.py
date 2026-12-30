"""em_build - every US power plant from EIA's monthly generator inventory (form EIA-860M, public domain) for the energy map
(Bloomberg BMAP for JustHodl, 2026-12-30, on Khalid's "Keep adding all the features from Bloomberg that my system dont have yet").

Pure functions, no I/O, no clock. Rows are EIA API v2 electricity/operating-generator-capacity records (one per generator).
"""
from __future__ import annotations

import math

FUEL = {"NG": "gas", "OG": "gas", "BFG": "gas", "SUN": "solar", "WND": "wind", "NUC": "nuclear", "WAT": "hydro", "MWH": "battery",
        "BIT": "coal", "SUB": "coal", "LIG": "coal", "RC": "coal", "WC": "coal", "SGC": "coal", "ANT": "coal",
        "DFO": "oil", "RFO": "oil", "KER": "oil", "JF": "oil", "PC": "oil", "WO": "oil", "PG": "oil", "SGP": "oil",
        "GEO": "geothermal", "WDS": "biomass", "WDL": "biomass", "BLQ": "biomass", "LFG": "biomass", "OBG": "biomass", "AB": "biomass",
        "MSW": "biomass", "MSB": "biomass", "OBS": "biomass", "OBL": "biomass", "SLW": "biomass", "TDF": "biomass"}
ORDER = ["gas", "coal", "nuclear", "wind", "solar", "hydro", "battery", "oil", "biomass", "geothermal", "other"]
COLORS = {"gas": "#4da3ff", "coal": "#8a6d55", "nuclear": "#b36bff", "wind": "#2fbf71", "solar": "#ffd23f", "hydro": "#22c3c3",
          "battery": "#ff7ac6", "oil": "#e76624", "biomass": "#9acd32", "geothermal": "#ff5c6c", "other": "#8a91a0"}


def num(v):
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x if math.isfinite(x) else None


def fuel_of(code):
    return FUEL.get(str(code or "").upper(), "other")


def operating(row):
    """counted as capacity today: operating or on standby (not planned, not retired)"""
    s = str(row.get("status") or "").upper()
    d = str(row.get("statusDescription") or row.get("status-description") or "").lower()
    return s in ("OP", "SB", "OA", "OS") or "operating" in d or "standby" in d


def mw(row):
    return num(row.get("nameplate-capacity-mw")) or num(row.get("net-summer-capacity-mw")) or 0.0


def plants(rows):
    """{plant id: {...}} from generator rows of one month (operating ones only)"""
    out = {}
    for r in rows:
        if not operating(r):
            continue
        pid = str(r.get("plantid") or "")
        if not pid:
            continue
        p = out.setdefault(pid, {"id": pid, "name": r.get("plantName") or r.get("plantname") or pid, "st": r.get("stateid") or "", "mw": 0.0,
                                 "fuels": {}, "gens": 0, "lat": num(r.get("latitude")), "lon": num(r.get("longitude")),
                                 "ba": r.get("balancing_authority_code") or "", "sector": r.get("sectorName") or r.get("sector") or "",
                                 "retire_mw": 0.0, "retire_first": None})
        m = mw(r)
        f = fuel_of(r.get("energy_source_code"))
        p["mw"] += m
        p["fuels"][f] = p["fuels"].get(f, 0.0) + m
        p["gens"] += 1
        if p["lat"] is None:
            p["lat"], p["lon"] = num(r.get("latitude")), num(r.get("longitude"))
        ret = str(r.get("planned-retirement-year-month") or "")
        if len(ret) >= 7 and ret[:4].isdigit():
            p["retire_mw"] += m
            p["retire_first"] = min(p["retire_first"] or ret[:7], ret[:7])
    for p in out.values():
        p["fuel"] = max(p["fuels"].items(), key=lambda kv: kv[1])[0] if p["fuels"] else "other"
        p["mw"] = round(p["mw"], 1)
    return out


def by_fuel(rows):
    """{fuel: MW} of operating capacity"""
    t = {}
    for r in rows:
        if operating(r):
            f = fuel_of(r.get("energy_source_code"))
            t[f] = t.get(f, 0.0) + mw(r)
    return {k: round(v) for k, v in t.items()}


def flows(rows, period):
    """capacity that started operating in the 12 months to `period`, and capacity planned to retire in the next 24, by fuel"""
    y, m = int(period[:4]), int(period[5:7])
    start = "%04d-%02d" % (y - 1, m)
    end = "%04d-%02d" % (y + 2, m)
    added, retiring = {}, {}
    for r in rows:
        if not operating(r):
            continue
        f, cap = fuel_of(r.get("energy_source_code")), mw(r)
        op = str(r.get("operating-year-month") or "")[:7]
        if len(op) == 7 and start < op <= period:
            added[f] = added.get(f, 0.0) + cap
        ret = str(r.get("planned-retirement-year-month") or "")[:7]
        if len(ret) == 7 and period < ret <= end:
            retiring[f] = retiring.get(f, 0.0) + cap
    return {k: round(v) for k, v in added.items()}, {k: round(v) for k, v in retiring.items()}


def planned(rows, period):
    """capacity not yet operating (planned or being built) with a planned start within 24 months, by fuel"""
    y, m = int(period[:4]), int(period[5:7])
    end = "%04d-%02d" % (y + 2, m)
    out = {}
    for r in rows:
        if operating(r):
            continue
        s = str(r.get("status") or "").upper()
        if s in ("RE", "CN", "IP"):
            continue
        op = str(r.get("operating-year-month") or "")[:7]
        if len(op) == 7 and op <= end:
            f = fuel_of(r.get("energy_source_code"))
            out[f] = out.get(f, 0.0) + mw(r)
    return {k: round(v) for k, v in out.items()}


def states(plant_map):
    """[[state, plants, MW, {fuel: share %}, main fuel]] largest first"""
    by = {}
    for p in plant_map.values():
        s = by.setdefault(p["st"], {"n": 0, "mw": 0.0, "f": {}})
        s["n"] += 1
        s["mw"] += p["mw"]
        for f, v in p["fuels"].items():
            s["f"][f] = s["f"].get(f, 0.0) + v
    out = []
    for st, s in by.items():
        if not st:
            continue
        share = {f: round(100.0 * v / s["mw"], 1) for f, v in s["f"].items() if s["mw"] > 0 and v > 0}
        out.append([st, s["n"], round(s["mw"]), share, max(share.items(), key=lambda kv: kv[1])[0] if share else "other"])
    out.sort(key=lambda r: -r[2])
    return out


def history_rows(years):
    """years {period: {fuel: MW}} -> [[period, total, MW per fuel in ORDER], ...] with the change on a year for the total"""
    out = []
    keys = sorted(years)
    for i, k in enumerate(keys):
        v = years[k]
        tot = sum(v.values())
        row = [k, round(tot)] + [round(v.get(f, 0)) for f in ORDER]
        out.append(row)
    return out


def map_points(plant_map, frame, min_mw=1.0):
    """[[x, y, MW, fuel, name, state, id]] for plants with a place, biggest first (drawn first, so small ones stay on top)"""
    out = []
    for p in plant_map.values():
        if p["lat"] is None or p["lon"] is None or p["mw"] < min_mw or p["st"] in ("AK", "HI", "PR"):
            continue
        x, y = frame.xy(p["lon"], p["lat"])
        out.append([x, y, p["mw"], p["fuel"], p["name"], p["st"], p["id"]])
    out.sort(key=lambda r: -r[2])
    return out


def read_line(doc):
    tot = doc.get("total_mw") or 0
    bf = doc.get("by_fuel") or {}
    add = doc.get("added_12m") or {}
    ret = doc.get("retiring_24m") or {}
    if not tot:
        return "No plants read yet."
    top = sorted(bf.items(), key=lambda kv: -kv[1])[:3]
    bits = ["US power plants hold %s GW of capacity (%s)" % (format(round(tot / 1000), ","), ", ".join("%s %.0f%%" % (f, 100.0 * v / tot) for f, v in top))]
    if add:
        a = sum(add.values())
        lead = max(add.items(), key=lambda kv: kv[1])
        bits.append("%.1f GW started in the last 12 months, mostly %s (%.1f GW)" % (a / 1000, lead[0], lead[1] / 1000))
    if ret:
        bits.append("%.1f GW is planned to retire in the next two years" % (sum(ret.values()) / 1000))
    return "; ".join(bits) + "."

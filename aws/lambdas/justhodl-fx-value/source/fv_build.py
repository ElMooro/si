"""Pure building blocks of the currency valuation monitor: each currency's real effective exchange rate (BIS), how far it stands above or
below its own averages (since 1994 and over the last ten years), where it ranks in its own history, how it moved, the world month by month,
and a test of whether cheap currencies gained over the next two years. No network here."""
from __future__ import annotations

import csv
import io
import statistics

WINDOW = 120          # ten years of months for the "own ten-year average"
AHEAD = 24            # test horizon in months
SPLIT = "2011-01"     # rule looked at before, judged from here on
LOW, HIGH = 20, 80    # cheapest and dearest fifths of each month's currencies
FIRST = ("US", "XM")
SKIP = {"4T", "XM"}   # groups other than the euro area itself are left out of the test


def code(v):
    return str(v or "").split(":", 1)[0].strip()


def label(v):
    s = str(v or "")
    return s.split(":", 1)[1].strip() if ":" in s else s.strip()


def num(v):
    try:
        x = float(v)
        return x if x == x and abs(x) < 1e9 else None
    except (TypeError, ValueError):
        return None


def madd(m, n):
    y, mo = int(m[:4]), int(m[5:7]) + n
    while mo > 12:
        y, mo = y + 1, mo - 12
    while mo < 1:
        y, mo = y - 1, mo + 12
    return "%04d-%02d" % (y, mo)


def read_eer(src):
    """BIS WS_EER flat CSV (text or an open text file) -> ({(type, basket, area): {YYYY-MM: index}}, {area: name}); monthly only"""
    rd = csv.reader(io.StringIO(src) if isinstance(src, str) else src)
    hdr = [h.split(":", 1)[0].strip().lstrip("\ufeff") for h in next(rd)]
    out, names = {}, {}
    for raw in rd:
        r = dict(zip(hdr, raw))
        if code(r.get("FREQ")) != "M":
            continue
        v = num(r.get("OBS_VALUE"))
        m = str(r.get("TIME_PERIOD") or "")[:7]
        if v is None or len(m) != 7 or v <= 0:
            continue
        a = code(r.get("REF_AREA"))
        names.setdefault(a, label(r.get("REF_AREA")))
        out.setdefault((code(r.get("EER_TYPE")), code(r.get("EER_BASKET")), a), {})[m] = v
    return out, names


def ordered(d):
    return sorted(d.items())


def gap_at(ser, m, window=None):
    """% the index at month m stands above (+) or below (-) the mean of its months up to m (the last `window` of them, or all)"""
    pts = [v for k, v in ordered(ser) if k <= m]
    if not pts or ser.get(m) is None:
        return None
    pts = pts[-window:] if window else pts
    if window and len(pts) < window:
        return None
    mu = statistics.fmean(pts)
    return round(100 * (ser[m] / mu - 1), 2)


def rank_at(ser, m):
    """0 to 100: where the month's index ranks among every month up to it (100 = dearest so far)"""
    pts = [v for k, v in ordered(ser) if k <= m]
    if len(pts) < 36 or ser.get(m) is None:
        return None
    x = ser[m]
    return round(100 * sum(1 for v in pts if v < x) / (len(pts) - 1)) if len(pts) > 1 else None


def chg(ser, m, n):
    a, b = ser.get(madd(m, -n)), ser.get(m)
    return round(100 * (b / a - 1), 2) if a and b else None


def row(area, name, real, nominal):
    m = max(real)
    r10 = gap_at(real, m, WINDOW)
    r10y = gap_at(real, madd(m, -12), WINDOW)
    z = None
    pts = [v for k, v in ordered(real) if k <= m][-WINDOW:]
    if len(pts) == WINDOW:
        sd = statistics.pstdev(pts)
        z = round((real[m] - statistics.fmean(pts)) / sd, 2) if sd else None
    return {"c": area, "n": name, "m": m, "v": round(real[m], 2), "since": min(real), "gap_all": gap_at(real, m), "gap10": r10, "gap10_1y": r10y,
            "z10": z, "pct": rank_at(real, m), "real12": chg(real, m, 12), "nom12": chg(nominal or {}, m, 12), "nom36": chg(nominal or {}, m, 36),
            "low": round(min(real.values()), 2), "high": round(max(real.values()), 2)}


def months_between(a, b):
    out, m = [], a
    while m <= b:
        out.append(m)
        m = madd(m, 1)
    return out


def world(real_by_area, start):
    """month by month: the middle currency's gap to its ten-year average, the dollar's, share of currencies 10% or more dear and cheap"""
    if not real_by_area:
        return []
    end = max(max(s) for s in real_by_area.values())
    out = []
    for m in months_between(start, end):
        gs = {a: gap_at(s, m, WINDOW) for a, s in real_by_area.items()}
        gs = {a: g for a, g in gs.items() if g is not None}
        if len(gs) < 10:
            continue
        vals = sorted(gs.values())
        out.append([m, round(statistics.median(vals), 1), gs.get("US"), round(100 * sum(1 for g in vals if g >= 10) / len(vals)),
                    round(100 * sum(1 for g in vals if g <= -10) / len(vals))])
    return out


def value_test(real_by_area, nominal_by_area, start="1974-01"):
    """each month, the currencies in the cheapest fifth by real rate against their own ten-year average (months known by then only) against
    the dearest fifth: how their nominal effective rate moved over the next 24 months; looked at before 2011, judged after"""
    areas = [a for a in real_by_area if a not in SKIP and a in nominal_by_area]
    if not areas:
        return {}
    end = max(max(real_by_area[a]) for a in areas)
    per = {"early": [], "late": []}
    for m in months_between(start, madd(end, -AHEAD)):
        gs = []
        for a in areas:
            g = gap_at(real_by_area[a], m, WINDOW)
            f = chg(nominal_by_area[a], madd(m, AHEAD), AHEAD)
            if g is not None and f is not None:
                gs.append((g, f))
        if len(gs) < 10:
            continue
        gs.sort()
        k = max(1, len(gs) * LOW // 100)
        cheap = statistics.fmean(f for _, f in gs[:k])
        dear = statistics.fmean(f for _, f in gs[-k:])
        per["late" if m >= SPLIT else "early"].append((m, cheap, dear, len(gs)))
    out = {}
    for key, rows in per.items():
        if not rows:
            continue
        out[key] = {"from": rows[0][0], "to": rows[-1][0], "n": len(rows), "per_month": round(statistics.fmean(r[3] for r in rows), 1),
                    "cheap": round(statistics.fmean(r[1] for r in rows), 2), "dear": round(statistics.fmean(r[2] for r in rows), 2),
                    "cheap_beat": round(100 * sum(1 for r in rows if r[1] > r[2]) / len(rows))}
        out[key]["gap"] = round(out[key]["cheap"] - out[key]["dear"], 2)
    e, l = out.get("early", {}), out.get("late", {})
    if e.get("gap", 0) >= 2 and l.get("gap", 0) >= 2:
        v = "held up in both periods"
    elif e.get("gap", 0) <= -2 and l.get("gap", 0) <= -2:
        v = "the dear currencies did better in both periods"
    else:
        v = "no edge"
    out["verdict"] = v
    out["rule"] = {"window": WINDOW, "ahead": AHEAD, "low": LOW, "high": HIGH, "split": SPLIT, "basket": "narrow (27 economies, since 1964)"}
    return out


def pack(ser, start=None):
    """a month series as [first month, [values...]] with None for missing months"""
    if not ser:
        return None
    ks = sorted(ser)
    a = start if start and start > ks[0] else ks[0]
    ms = months_between(a, ks[-1])
    return [a, [round(ser[m], 2) if m in ser else None for m in ms]]


def sort_rows(rows):
    first = [r for c in FIRST for r in rows if r["c"] == c]
    rest = sorted((r for r in rows if r["c"] not in FIRST), key=lambda r: -(r["gap10"] if r["gap10"] is not None else -999))
    return first + rest


def read_line(rows, w):
    us = next((r for r in rows if r["c"] == "US"), None)
    rest = [r for r in rows if r["c"] not in FIRST and r["gap10"] is not None]
    if not us or not rest:
        return ""
    dear = max(rest, key=lambda r: r["gap10"])
    cheap = min(rest, key=lambda r: r["gap10"])

    def side(g):
        return "%.0f%% above" % g if g >= 0 else "%.0f%% below" % -g
    s = "The dollar stands %s its ten-year average in real terms (rank %s of 100 in its history since %s). " % (side(us["gap10"]), us["pct"], us["since"][:4])
    if w:
        s += "%d%% of currencies are 10%% or more dear, %d%% 10%% or more cheap. " % (w[-1][3], w[-1][4])
    s += "Dearest: %s (%s); cheapest: %s (%s)." % (dear["n"], side(dear["gap10"]), cheap["n"], side(cheap["gap10"]))
    return s


def build(eer, names, today):
    real = {a: s for (t, b, a), s in eer.items() if t == "R" and b == "B"}
    nom = {a: s for (t, b, a), s in eer.items() if t == "N" and b == "B"}
    real_n = {a: s for (t, b, a), s in eer.items() if t == "R" and b == "N"}
    nom_n = {a: s for (t, b, a), s in eer.items() if t == "N" and b == "N"}
    rows = sort_rows([row(a, names.get(a, a), s, nom.get(a)) for a, s in real.items() if len(s) >= 36])
    w = world({a: s for a, s in real.items() if a not in SKIP}, "2004-01")
    long_world = world({a: s for a, s in real_n.items() if a not in SKIP}, "1974-01")
    test = value_test(real_n, nom_n)
    lines = {a: {"real": pack(s), "nom": pack(nom.get(a)), "real_long": pack(real_n.get(a))} for a, s in real.items()}
    return {"generated_at": today, "newest": max(r["m"] for r in rows) if rows else None, "rows": rows, "world": w, "world_long": long_world,
            "test": test, "lines": lines, "read": read_line(rows, w),
            "counts": {"currencies": len(rows), "long": len(real_n), "dear10": sum(1 for r in rows if (r["gap10"] or 0) >= 10),
                       "cheap10": sum(1 for r in rows if (r["gap10"] or 0) <= -10)}}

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


def build(eer, names, today, pol=None):
    real = {a: s for (t, b, a), s in eer.items() if t == "R" and b == "B"}
    nom = {a: s for (t, b, a), s in eer.items() if t == "N" and b == "B"}
    real_n = {a: s for (t, b, a), s in eer.items() if t == "R" and b == "N"}
    nom_n = {a: s for (t, b, a), s in eer.items() if t == "N" and b == "N"}
    rows = sort_rows([row(a, names.get(a, a), s, nom.get(a)) for a, s in real.items() if len(s) >= 36])
    w = world({a: s for a, s in real.items() if a not in SKIP}, "2004-01")
    long_world = world({a: s for a, s in real_n.items() if a not in SKIP}, "1974-01")
    test = value_test(real_n, nom_n)
    lines = {a: {"real": pack(s), "nom": pack(nom.get(a)), "real_long": pack(real_n.get(a))} for a, s in real.items()}
    styles = styles_now(eer, names, pol) if pol else None
    stest = style_test(real_n, nom_n, pol) if pol else None
    return {"generated_at": today, "newest": max(r["m"] for r in rows) if rows else None, "rows": rows, "world": w, "world_long": long_world,
            "test": test, "lines": lines, "read": read_line(rows, w), "styles": styles, "style_test": stest,
            "counts": {"currencies": len(rows), "long": len(real_n), "dear10": sum(1 for r in rows if (r["gap10"] or 0) >= 10),
                       "cheap10": sum(1 for r in rows if (r["gap10"] or 0) <= -10)}}


# ---- 1.1.0: carry, value and momentum, the three currency styles institutional currency funds rank by ----
EURO = {"AT", "BE", "DE", "ES", "FI", "FR", "IE", "IT", "LU", "NL", "PT", "GR", "SI", "CY", "MT", "SK", "EE", "LV", "LT", "HR", "BG"}
FAHEAD = 12


def read_policy(src):
    """BIS WS_CBPOL flat CSV -> {area: {YYYY-MM: rate at month end}} (monthly where given, else the month's last daily value)"""
    rd = csv.reader(io.StringIO(src) if isinstance(src, str) else src)
    hdr = [h.split(":", 1)[0].strip().lstrip("\ufeff") for h in next(rd)]
    mon, day = {}, {}
    for raw in rd:
        r = dict(zip(hdr, raw))
        v = num(r.get("OBS_VALUE"))
        if v is None or abs(v) > 500:
            continue
        f, a, p = code(r.get("FREQ")), code(r.get("REF_AREA")), str(r.get("TIME_PERIOD") or "").strip()
        if f == "M" and len(p) == 7:
            mon.setdefault(a, {})[p] = v
        elif f == "D" and len(p) == 10:
            cur = day.setdefault(a, {}).get(p[:7])
            if cur is None or p >= cur[0]:
                day[a][p[:7]] = (p, v)
    out = {}
    for a in set(mon) | set(day):
        dd = {m: pv[1] for m, pv in day.get(a, {}).items()}
        dd.update({m: v for m, v in mon.get(a, {}).items() if m not in dd})
        out[a] = dd
    return out


def _z(d):
    vals = [v for v in d.values() if v is not None]
    if len(vals) < 5:
        return {}
    mu, sd = statistics.fmean(vals), statistics.pstdev(vals)
    return {k: (v - mu) / sd for k, v in d.items() if v is not None and sd}


def styles_at(m, real, nom, pol):
    """{area: {carry, value, momentum, score}} for month m: carry = policy rate less the month's middle rate, value = how far the real
    rate stands BELOW its ten-year average (cheap scores high), momentum = the nominal effective rate's change over 12 months; score =
    the average of the three after each is put on one scale across the month's currencies"""
    carry, value, mom = {}, {}, {}
    rates = {a: (pol.get(a) or {}).get(m) for a in real}
    mid = statistics.median([v for v in rates.values() if v is not None]) if any(v is not None for v in rates.values()) else None
    for a in real:
        g = gap_at(real[a], m, WINDOW)
        c = chg(nom.get(a) or {}, m, 12)
        if g is None or c is None or rates.get(a) is None or mid is None:
            continue
        carry[a], value[a], mom[a] = rates[a] - mid, -g, c
    zc, zv, zm = _z(carry), _z(value), _z(mom)
    out = {}
    for a in zc:
        if a in zv and a in zm:
            out[a] = {"carry": round(carry[a], 2), "value": round(value[a], 2), "momentum": round(mom[a], 2),
                      "score": round((zc[a] + zv[a] + zm[a]) / 3, 2), "zc": round(zc[a], 2), "zv": round(zv[a], 2), "zm": round(zm[a], 2)}
    return out


def style_test(real, nom, pol, start="1990-01"):
    """each month, the top fifth of currencies by each style (and by the three together) against the bottom fifth: the next 12 months'
    nominal effective rate change plus the rate gap earned over them; looked at before 2011, judged after"""
    areas = [a for a in real if a not in SKIP]
    real = {a: real[a] for a in areas}
    end = max(max(s) for s in real.values())
    acc = {k: {"early": [], "late": []} for k in ("score", "zc", "zv", "zm")}
    for m in months_between(start, madd(end, -FAHEAD)):
        st = styles_at(m, real, nom, pol)
        if len(st) < 10:
            continue
        rates = {a: (pol.get(a) or {}).get(m) for a in st}
        mid = statistics.median(v for v in rates.values() if v is not None)
        fwd = {}
        for a in st:
            f = chg(nom.get(a) or {}, madd(m, FAHEAD), FAHEAD)
            if f is not None:
                fwd[a] = f + (rates[a] - mid)
        for key in acc:
            ranked = sorted((st[a][key], fwd[a]) for a in st if a in fwd)
            if len(ranked) < 10:
                continue
            k = max(1, len(ranked) * LOW // 100)
            lo = statistics.fmean(f for _, f in ranked[:k])
            hi = statistics.fmean(f for _, f in ranked[-k:])
            acc[key]["late" if m >= SPLIT else "early"].append((m, hi, lo, len(ranked)))
    out = {}
    for key, per in acc.items():
        res = {}
        for p, rows in per.items():
            if not rows:
                continue
            res[p] = {"from": rows[0][0], "to": rows[-1][0], "n": len(rows), "per_month": round(statistics.fmean(r[3] for r in rows), 1),
                      "top": round(statistics.fmean(r[1] for r in rows), 2), "bottom": round(statistics.fmean(r[2] for r in rows), 2),
                      "top_beat": round(100 * sum(1 for r in rows if r[1] > r[2]) / len(rows))}
            res[p]["gap"] = round(res[p]["top"] - res[p]["bottom"], 2)
        e, l = res.get("early", {}), res.get("late", {})
        res["verdict"] = "held up in both periods" if e.get("gap", 0) >= 1 and l.get("gap", 0) >= 1 else ("worked the wrong way in both periods" if e.get("gap", 0) <= -1 and l.get("gap", 0) <= -1 else "no edge")
        out[{"score": "all", "zc": "carry", "zv": "value", "zm": "momentum"}[key]] = res
    out["rule"] = {"ahead": FAHEAD, "low": LOW, "split": SPLIT, "basket": "narrow (27 economies)", "earned": "nominal effective rate change plus the policy rate less the middle rate"}
    return out


def styles_now(eer, names, pol):
    real = {a: s for (t, b, a), s in eer.items() if t == "R" and b == "B" and a not in EURO and a not in SKIP or (t == "R" and b == "B" and a == "XM")}
    nom = {a: s for (t, b, a), s in eer.items() if t == "N" and b == "B"}
    pol = dict(pol)
    if "XM" in pol:
        for a in EURO:
            pol.setdefault(a, pol["XM"])
    m = max(max(s) for s in real.values())
    st = styles_at(m, real, nom, pol)
    if len(st) < 10:
        m = madd(m, -1)
        st = styles_at(m, real, nom, pol)
    rows = [dict(c=a, n=names.get(a, a), **v) for a, v in st.items()]
    rows.sort(key=lambda r: -r["score"])
    us = [r for r in rows if r["c"] == "US"]
    return {"m": m, "rows": us + [r for r in rows if r["c"] != "US"]}

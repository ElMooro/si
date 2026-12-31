"""Pure building blocks of the world confidence monitor: consumer and business confidence in every country the cycle feature store
covers, each against its own history since 2001 (the countries' surveys use different scales, so each is ranked within itself), beside
the country's stock market, the world month by month, and a test of whether gloomy consumers came before better stock markets. No network
here."""
from __future__ import annotations

SPLIT = "2016-01"        # looked at 2006-2015, judged on 2016 onward (the index bank starts 2006)
LOW, HIGH = 20, 80       # bottom and top fifth of a country's own history
AHEAD = 12
NAMES = {"USA": "United States", "AUS": "Australia", "AUT": "Austria", "BEL": "Belgium", "BGR": "Bulgaria", "BRA": "Brazil", "CHE": "Switzerland",
         "CHL": "Chile", "CHN": "China", "COL": "Colombia", "CZE": "Czechia", "DEU": "Germany", "DNK": "Denmark", "ESP": "Spain", "EST": "Estonia",
         "FIN": "Finland", "FRA": "France", "GBR": "United Kingdom", "GRC": "Greece", "HRV": "Croatia", "HUN": "Hungary", "IDN": "Indonesia",
         "IRL": "Ireland", "ISR": "Israel", "ITA": "Italy", "JPN": "Japan", "KOR": "Korea", "LTU": "Lithuania", "LUX": "Luxembourg", "LVA": "Latvia",
         "MEX": "Mexico", "NLD": "Netherlands", "POL": "Poland", "PRT": "Portugal", "ROU": "Romania", "SVK": "Slovakia", "SVN": "Slovenia",
         "SWE": "Sweden", "TUR": "Türkiye", "CAN": "Canada", "NZL": "New Zealand", "NOR": "Norway", "ZAF": "South Africa", "IND": "India"}
INDEX = {"USA": "^GSPC", "CAN": "^GSPTSE", "MEX": "^MXX", "BRA": "^BVSP", "GBR": "^FTSE", "DEU": "^GDAXI", "FRA": "^FCHI", "ITA": "FTSEMIB.MI",
         "ESP": "^IBEX", "NLD": "^AEX", "CHE": "^SSMI", "SWE": "^OMXS30", "DNK": "^OMXC20", "NOR": "^OSEAX", "FIN": "^OMXH25", "BEL": "^BFX", "AUT": "^ATX",
         "POL": "WIG20.WA", "TUR": "XU100.IS", "ISR": "^TA125.TA", "ZAF": "^JN0U.JO", "JPN": "^N225", "CHN": "000001.SS", "KOR": "^KS11", "IND": "^NSEI",
         "IDN": "^JKSE", "AUS": "^AXJO", "NZL": "^NZ50"}


def madd(m, n):
    y, mo = int(m[:4]), int(m[5:7]) + n
    while mo > 12:
        y, mo = y + 1, mo - 12
    while mo < 1:
        y, mo = y - 1, mo + 12
    return "%04d-%02d" % (y, mo)


def series(months, values):
    """the store's values list on its month grid -> {YYYY-MM: value}"""
    return {m: float(v) for m, v in zip(months, values or []) if isinstance(v, (int, float)) and v == v}


def rank_upto(s, m):
    """percentile of the value in month m among the country's own values up to m (no look ahead)"""
    v = s.get(m)
    past = [x for k, x in s.items() if k <= m]
    if v is None or len(past) < 36:
        return None
    return round(100.0 * sum(1 for x in past if x < v) / len(past))


def rank_all(s, m):
    v = s.get(m)
    if v is None or len(s) < 36:
        return None
    return round(100.0 * sum(1 for x in s.values() if x < v) / len(s))


def month_closes(rows):
    out = {}
    for r in rows:
        d, c = str(r.get("date") or ""), r.get("adjClose") or r.get("close")
        if len(d) >= 10 and isinstance(c, (int, float)) and c > 0:
            k = d[:7]
            if k not in out or d > out[k][0]:
                out[k] = (d, float(c))
    return {k: v[1] for k, v in sorted(out.items())}


def ret(px, m, n):
    a, b = px.get(m), px.get(madd(m, n))
    return None if not a or not b else round((b / a - 1) * 100, 2)


def side(s):
    if not s:
        return None
    m = max(s)
    return {"m": m, "v": round(s[m], 2), "pct": rank_all(s, m), "c3": None if s.get(madd(m, -3)) is None else round(s[m] - s[madd(m, -3)], 2),
            "c12": None if s.get(madd(m, -12)) is None else round(s[m] - s[madd(m, -12)], 2), "pct_1y": rank_all(s, madd(m, -12)) if madd(m, -12) in s else None,
            "low": round(min(s.values()), 2), "high": round(max(s.values()), 2)}


def row(c, cci, bci, px):
    a, b = side(cci), side(bci)
    if not a and not b:
        return None
    p = px.get(c) or {}
    pm = max(p) if p else None
    return {"c": c, "n": NAMES.get(c, c), "cons": a, "bus": b, "gap": None if not a or not b or a["pct"] is None or b["pct"] is None else b["pct"] - a["pct"],
            "stock12": ret(p, madd(pm, -12), 12) if pm else None}


def world(cci, bci, months):
    """each month: the middle country's consumer and business rank (own history up to that month) and the share in their bottom fifth"""
    out = []
    for m in months:
        cr = [x for x in (rank_upto(s, m) for s in cci.values()) if x is not None]
        br = [x for x in (rank_upto(s, m) for s in bci.values()) if x is not None]
        if len(cr) < 10:
            continue
        cr.sort()
        br.sort()
        out.append([m, cr[len(cr) // 2], br[len(br) // 2] if br else None, round(100.0 * sum(1 for x in cr if x <= LOW) / len(cr))])
    return out


def gloom_test(cci, px):
    """each month: countries whose consumer confidence ranks in the bottom fifth of their own history so far against those in the top
    fifth, their stock markets over the next 12 months (local currency, price only); counted per month, then averaged"""
    months = sorted({m for s in cci.values() for m in s})
    rows = []
    for m in months:
        lo, hi = [], []
        for c, s in cci.items():
            if c not in px:
                continue
            r = ret(px[c], madd(m, 1), AHEAD)       # the survey is out about a month later
            k = rank_upto(s, m)
            if r is None or k is None:
                continue
            if k <= LOW:
                lo.append(r)
            elif k >= HIGH:
                hi.append(r)
        if lo and hi:
            rows.append((m, sum(lo) / len(lo), sum(hi) / len(hi), len(lo), len(hi)))
    out = {}
    for name, a, b in (("early", "1900-01", SPLIT), ("late", SPLIT, "2100-01")):
        sel = [x for x in rows if a <= x[0] < b]
        if not sel:
            out[name] = {"n": 0}
            continue
        o = {"from": sel[0][0], "to": sel[-1][0], "n": len(sel), "gloomy": round(sum(x[1] for x in sel) / len(sel), 2), "cheerful": round(sum(x[2] for x in sel) / len(sel), 2),
             "gloomy_beat": round(100.0 * sum(1 for x in sel if x[1] > x[2]) / len(sel)), "per_month": round(sum(x[3] + x[4] for x in sel) / len(sel), 1)}
        o["gap"] = round(o["gloomy"] - o["cheerful"], 2)
        out[name] = o
    e, l = out["early"], out["late"]
    if min(e.get("n", 0), l.get("n", 0)) < 24:
        out["verdict"] = "too few months to judge"
    elif all(x["gap"] >= 2.0 and x["gloomy_beat"] >= 55 for x in (e, l)):
        out["verdict"] = "held up in both periods"
    elif all(x["gap"] <= -2.0 and x["gloomy_beat"] <= 45 for x in (e, l)):
        out["verdict"] = "the cheerful countries did better in both periods"
    else:
        out["verdict"] = "no edge"
    out["rule"] = {"low": LOW, "high": HIGH, "ahead": AHEAD, "split": SPLIT}
    return out


def pack(s):
    ks = sorted(s)
    if not ks:
        return None
    out, m = [], ks[0]
    while m <= ks[-1]:
        v = s.get(m)
        out.append(None if v is None else round(v, 2))
        m = madd(m, 1)
    return [ks[0], out]


def read_line(rows, w):
    us = next((r for r in rows if r["c"] == "USA"), None)
    s = ""
    if us and us["cons"]:
        s = "US consumer confidence ranks %s of 100 in its own history since 2001" % us["cons"]["pct"]
        if us["bus"]:
            s += ", business confidence %s" % us["bus"]["pct"]
        s += "."
    if w:
        s += " The middle country's consumers rank %s; %s%% of countries are in their gloomiest fifth." % (w[-1][1], w[-1][3])
    c = [r for r in rows if r["c"] != "USA" and r["cons"] and r["cons"]["pct"] is not None]
    if c:
        lo, hi = min(c, key=lambda r: r["cons"]["pct"]), max(c, key=lambda r: r["cons"]["pct"])
        s += " Gloomiest: %s (%s); most cheerful: %s (%s)." % (lo["n"], lo["cons"]["pct"], hi["n"], hi["cons"]["pct"])
    return s


def build(months, feats, px, today):
    cci = {c: series(months, (f.get("cci") or {}).get("values")) for c, f in feats.items()}
    bci = {c: series(months, (f.get("bci") or {}).get("values")) for c, f in feats.items()}
    cci = {c: s for c, s in cci.items() if len(s) >= 36}
    bci = {c: s for c, s in bci.items() if len(s) >= 36}
    rows = [x for x in (row(c, cci.get(c) or {}, bci.get(c) or {}, px) for c in sorted(set(cci) | set(bci))) if x]
    rows.sort(key=lambda r: (r["c"] != "USA", -((r["cons"] or {}).get("pct") or (r["bus"] or {}).get("pct") or -1)))
    w = world(cci, bci, months)
    lines = {c: {"cons": pack(cci.get(c) or {}), "bus": pack(bci.get(c) or {})} for c in set(cci) | set(bci)}
    newest = max([r["cons"]["m"] for r in rows if r["cons"]] + [r["bus"]["m"] for r in rows if r["bus"]], default=None)
    return {"today": today.isoformat(), "newest": newest, "rows": rows, "world": w, "lines": lines, "test": gloom_test(cci, px), "read": read_line(rows, w),
            "counts": {"countries": len(rows), "consumer": len(cci), "business": len(bci), "with_stock": sum(1 for r in rows if r["stock12"] is not None)},
            "rules": {"low": LOW, "high": HIGH, "ahead": AHEAD, "split": SPLIT}}

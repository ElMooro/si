"""Pure building blocks of the world growth monitor: every country's real GDP growth each quarter (OECD quarterly national accounts),
beside its inflation and real policy rate (from the world inflation book) and its stock market's move, the world year by year, and a
test of whether faster growth came before better stock markets. No network here."""
from __future__ import annotations

import csv
import io
import re

LONG_FROM = "1996-Q1"
SPLIT = "2016-Q1"           # growth test looked at on 2007-2015, judged on 2016 onward (index history in the bank starts 2006)
LAG_DAYS = 75               # a quarter's figure is counted as known 75 days after the quarter ends
AHEAD = 6                   # months of stock market return after the figure is known
NAMES = {"USA": "United States", "CAN": "Canada", "MEX": "Mexico", "BRA": "Brazil", "ARG": "Argentina", "CHL": "Chile", "COL": "Colombia", "CRI": "Costa Rica",
         "PER": "Peru", "GBR": "United Kingdom", "DEU": "Germany", "FRA": "France", "ITA": "Italy", "ESP": "Spain", "NLD": "Netherlands", "CHE": "Switzerland",
         "SWE": "Sweden", "DNK": "Denmark", "NOR": "Norway", "FIN": "Finland", "BEL": "Belgium", "AUT": "Austria", "IRL": "Ireland", "PRT": "Portugal",
         "GRC": "Greece", "POL": "Poland", "CZE": "Czechia", "HUN": "Hungary", "SVK": "Slovakia", "SVN": "Slovenia", "EST": "Estonia", "LVA": "Latvia",
         "LTU": "Lithuania", "LUX": "Luxembourg", "ISL": "Iceland", "TUR": "Türkiye", "RUS": "Russia", "ISR": "Israel", "SAU": "Saudi Arabia", "ZAF": "South Africa",
         "JPN": "Japan", "KOR": "Korea", "CHN": "China", "IND": "India", "IDN": "Indonesia", "AUS": "Australia", "NZL": "New Zealand", "BGR": "Bulgaria",
         "HRV": "Croatia", "ROU": "Romania", "MLT": "Malta", "CYP": "Cyprus", "G20": "G20 (world)", "G7": "G7", "OECD": "OECD", "EA20": "Euro area",
         "EA": "Euro area", "EU27_2020": "European Union", "EU": "European Union", "OECDE": "OECD Europe", "USMCA": "USMCA"}
GROUPS = {"G20", "G7", "OECD", "EA20", "EA", "EU27_2020", "EU", "OECDE", "USMCA", "OECD_REPR", "OECD26", "G20_EXEU"}
FIRST = ("USA", "G20", "EA20", "EA", "G7", "OECD", "EU27_2020")
ISO2 = {"USA": "US", "CAN": "CA", "MEX": "MX", "BRA": "BR", "ARG": "AR", "CHL": "CL", "COL": "CO", "CRI": "CR", "PER": "PE", "GBR": "GB", "DEU": "DE", "FRA": "FR",
        "ITA": "IT", "ESP": "ES", "NLD": "NL", "CHE": "CH", "SWE": "SE", "DNK": "DK", "NOR": "NO", "FIN": "FI", "BEL": "BE", "AUT": "AT", "IRL": "IE", "PRT": "PT",
        "GRC": "GR", "POL": "PL", "CZE": "CZ", "HUN": "HU", "SVK": "SK", "SVN": "SI", "EST": "EE", "LVA": "LV", "LTU": "LT", "LUX": "LU", "ISL": "IS", "TUR": "TR",
        "RUS": "RU", "ISR": "IL", "SAU": "SA", "ZAF": "ZA", "JPN": "JP", "KOR": "KR", "CHN": "CN", "IND": "IN", "IDN": "ID", "AUS": "AU", "NZL": "NZ", "BGR": "BG",
        "HRV": "HR", "ROU": "RO", "MLT": "MT", "CYP": "CY", "EA20": "XM", "EA": "XM"}
INDEX = {"USA": "^GSPC", "CAN": "^GSPTSE", "MEX": "^MXX", "BRA": "^BVSP", "ARG": "^MERV", "GBR": "^FTSE", "DEU": "^GDAXI", "FRA": "^FCHI", "ITA": "FTSEMIB.MI",
         "ESP": "^IBEX", "NLD": "^AEX", "CHE": "^SSMI", "SWE": "^OMXS30", "DNK": "^OMXC20", "NOR": "^OSEAX", "FIN": "^OMXH25", "BEL": "^BFX", "AUT": "^ATX",
         "POL": "WIG20.WA", "TUR": "XU100.IS", "RUS": "IMOEX.ME", "ISR": "^TA125.TA", "SAU": "^TASI.SR", "ZAF": "^JN0U.JO", "JPN": "^N225", "CHN": "000001.SS",
         "KOR": "^KS11", "IND": "^NSEI", "IDN": "^JKSE", "AUS": "^AXJO", "NZL": "^NZ50"}


def qadd(q, n):
    y, k = int(q[:4]), int(q[6]) - 1 + n
    return "%04d-Q%d" % (y + k // 4, k % 4 + 1)


def num(v):
    try:
        x = float(v)
        return x if x == x and abs(x) < 1e6 else None
    except (TypeError, ValueError):
        return None


def read_oecd(*texts):
    """OECD csv files -> {area: {"G1": {q: %}, "GY": {q: %}}}; later files fill only what earlier ones lack"""
    out = {}
    for text in texts:
        for r in csv.DictReader(io.StringIO(text.lstrip("\ufeff"))):
            t = r.get("TRANSFORMATION")
            p = r.get("TIME_PERIOD") or ""
            v = num(r.get("OBS_VALUE"))
            if t not in ("G1", "GY") or v is None or not re.fullmatch(r"\d{4}-Q[1-4]", p) or r.get("ADJUSTMENT", "Y") != "Y":
                continue
            out.setdefault(r["REF_AREA"], {"G1": {}, "GY": {}})[t].setdefault(p, round(v, 3))
    return {a: {t: dict(sorted(s.items())) for t, s in d.items()} for a, d in out.items()}


def ann(q):
    return None if q is None else round(((1 + q / 100.0) ** 4 - 1) * 100, 2)


def pct_rank(vals, x):
    if not vals or x is None:
        return None
    return round(100.0 * sum(1 for v in vals if v < x) / len(vals))


def known_month(q):
    """the month-end by which quarter q's figure is counted as known (75 days after it ends)"""
    y, k = int(q[:4]), int(q[6])
    m = k * 3 + 3          # quarter end month + 2.5 months -> third month after the quarter ends
    while m > 12:
        y, m = y + 1, m - 12
    return "%04d-%02d" % (y, m)


def month_closes(rows):
    """FMP daily rows (any order) -> {YYYY-MM: last close of the month}"""
    out = {}
    for r in rows:
        d, c = str(r.get("date") or ""), num(r.get("adjClose") or r.get("close"))
        if len(d) >= 10 and c:
            k = d[:7]
            if k not in out or d > out[k][0]:
                out[k] = (d, c)
    return {k: v[1] for k, v in sorted(out.items())}


def madd(m, n):
    y, mo = int(m[:4]), int(m[5:7]) + n
    while mo > 12:
        y, mo = y + 1, mo - 12
    while mo < 1:
        y, mo = y - 1, mo + 12
    return "%04d-%02d" % (y, mo)


def ret(px, m, n):
    a, b = px.get(m), px.get(madd(m, n))
    return None if not a or not b else round((b / a - 1) * 100, 2)


def row(a, g, wc, px):
    g1, gy = g.get("G1") or {}, g.get("GY") or {}
    if not gy and not g1:
        return None
    q = max(set(g1) | set(gy))
    hist = [v for k, v in gy.items() if k >= LONG_FROM]
    last4 = [g1.get(qadd(q, -k)) for k in range(4)]
    neg2 = g1.get(q) is not None and g1.get(qadd(q, -1)) is not None and g1[q] < 0 and g1[qadd(q, -1)] < 0
    w = wc.get(ISO2.get(a, "")) or {}
    p = px.get(a) or {}
    pm = max(p) if p else None
    if pm and pm < "%s-%02d" % (q[:4], int(q[6]) * 3):      # the index stopped before the quarter ended: no 12-month move
        pm = None
    return {"a": a, "n": NAMES.get(a, a), "q": q, "qq": g1.get(q), "qq_ann": ann(g1.get(q)), "qq_prev": g1.get(qadd(q, -1)), "yy": gy.get(q), "yy_1q": gy.get(qadd(q, -1)),
            "yy_1y": gy.get(qadd(q, -4)), "avg": round(sum(hist) / len(hist), 2) if hist else None, "pct": pct_rank(hist, gy.get(q)),
            "neg4": sum(1 for x in last4 if x is not None and x < 0), "recession": neg2, "group": a in GROUPS,
            "speeding": gy.get(q) is not None and gy.get(qadd(q, -4)) is not None and gy[q] > gy[qadd(q, -4)],
            "cpi": w.get("cpi"), "real": w.get("real"), "rate": w.get("rate"), "stock12": ret(p, madd(pm, -12), 12) if pm else None, "first": min(gy or g1)}


def growth_test(g, px):
    """Each quarter's figure, once known: countries ranked by the change in growth on a year (now less a year before). The fastest
    speeding-up third's stock markets against the slowest third's over the next AHEAD months, local currency, price only."""
    qs = sorted({q for a, d in g.items() if a not in GROUPS for q in d.get("GY", {})})
    rows = []
    for q in qs:
        m = known_month(q)
        pick = []
        for a, d in g.items():
            if a in GROUPS or a not in px:
                continue
            gy = d.get("GY") or {}
            if q not in gy or qadd(q, -4) not in gy:
                continue
            r = ret(px[a], m, AHEAD)
            if r is None:
                continue
            pick.append((gy[q] - gy[qadd(q, -4)], r))
        if len(pick) < 12:
            continue
        pick.sort()
        k = len(pick) // 3
        rows.append((q, sum(x[1] for x in pick[-k:]) / k, sum(x[1] for x in pick[:k]) / k, len(pick)))
    out = {}
    for name, lo, hi in (("early", "1900-Q1", SPLIT), ("late", SPLIT, "2100-Q1")):
        sel = [x for x in rows if lo <= x[0] < hi]
        if not sel:
            out[name] = {"n": 0}
            continue
        o = {"from": sel[0][0], "to": sel[-1][0], "n": len(sel), "areas": round(sum(x[3] for x in sel) / len(sel)),
             "fast": round(sum(x[1] for x in sel) / len(sel), 2), "slow": round(sum(x[2] for x in sel) / len(sel), 2),
             "fast_beat": round(100.0 * sum(1 for x in sel if x[1] > x[2]) / len(sel))}
        o["gap"] = round(o["fast"] - o["slow"], 2)
        out[name] = o
    e, l = out["early"], out["late"]
    if min(e.get("n", 0), l.get("n", 0)) < 20:
        out["verdict"] = "too few quarters to judge"
    elif all(x["gap"] >= 1.0 and x["fast_beat"] >= 55 for x in (e, l)):
        out["verdict"] = "held up in both periods"
    elif all(x["gap"] <= -1.0 and x["fast_beat"] <= 45 for x in (e, l)):
        out["verdict"] = "the slowing third did better in both periods"
    else:
        out["verdict"] = "no edge"
    out["rule"] = {"ahead_months": AHEAD, "lag_days": LAG_DAYS, "split": SPLIT}
    return out


def years(g):
    """each year: G20 growth, middle country's growth, share of countries with two quarters in a row of shrinking that year"""
    ys = sorted({q[:4] for a, d in g.items() if a not in GROUPS for q in d.get("GY", {})})
    out = []
    for y in ys:
        avg, rec = [], 0
        for a, d in g.items():
            if a in GROUPS:
                continue
            v = [d["GY"].get("%s-Q%d" % (y, k)) for k in range(1, 5)]
            if None in v:
                continue
            avg.append(sum(v) / 4)
            g1 = d.get("G1") or {}
            qq = [g1.get(qadd("%s-Q1" % y, k)) for k in range(-1, 4)]
            if any(qq[i] is not None and qq[i + 1] is not None and qq[i] < 0 and qq[i + 1] < 0 for i in range(4)):
                rec += 1
        if len(avg) < 15:
            continue
        avg.sort()
        gw = [(g.get("G20") or {}).get("GY", {}).get("%s-Q%d" % (y, k)) for k in range(1, 5)]
        out.append({"y": int(y), "n": len(avg), "mid": round(avg[len(avg) // 2], 2), "rec": round(100.0 * rec / len(avg)),
                    "g20": round(sum(gw) / 4, 2) if None not in gw else None})
    return out


def pack(s, since="1990-Q1"):
    ks = [k for k in sorted(s) if k >= since]
    if not ks:
        return None
    out, q = [], ks[0]
    while q <= ks[-1]:
        out.append(s.get(q))
        q = qadd(q, 1)
    return [ks[0], out]


def read_line(rows):
    us = next((r for r in rows if r["a"] == "USA"), None)
    w = next((r for r in rows if r["a"] == "G20"), None)
    if not us:
        return ""
    s = "The US economy grew %.1f%% on a year to %s (%.1f%% annualised in the quarter)." % (us["yy"], us["q"].replace("-", " "), us["qq_ann"] or 0)
    if w and w.get("yy") is not None:
        s += " The G20 grew %.1f%%." % w["yy"]
    c = [r for r in rows if not r["group"] and r["q"] >= qadd(us["q"], -1) and r["yy"] is not None]
    if c:
        hi, lo = max(c, key=lambda r: r["yy"]), min(c, key=lambda r: r["yy"])
        s += " Fastest: %s %.1f%%; slowest: %s %.1f%%." % (hi["n"], hi["yy"], lo["n"], lo["yy"])
        rec = [r["n"] for r in c if r["recession"]]
        s += (" Shrinking two quarters in a row: %s." % ", ".join(rec)) if rec else " No country shrank two quarters in a row."
    return s


def build(g, wc, px, today):
    rows = [x for x in (row(a, d, wc, px) for a, d in g.items()) if x]
    top = max((r["q"] for r in rows if not r["group"]), default="1900-Q1")
    stale = sorted(r["n"] for r in rows if r["q"] < qadd(top, -4))      # stopped publishing (Russia since 2021): left out of the table
    rows = [r for r in rows if r["q"] >= qadd(top, -4)]
    first = sorted([r for r in rows if r["a"] in FIRST], key=lambda r: FIRST.index(r["a"]))
    seen = set()
    first = [r for r in first if not (ISO2.get(r["a"]) == "XM" and "XM" in seen) and not seen.add(ISO2.get(r["a"], r["a"]))]
    rest = sorted([r for r in rows if r["a"] not in FIRST and not r["group"]], key=lambda r: -(r["yy"] if r["yy"] is not None else -99))
    rows = first + rest
    lines = {r["a"]: {"yy": pack(g[r["a"]].get("GY") or {}), "qq": pack(g[r["a"]].get("G1") or {})} for r in rows}
    newest = max((r["q"] for r in rows if not r["group"]), default=None)
    return {"today": today.isoformat(), "newest": newest, "rows": rows, "lines": lines, "years": years(g), "test": growth_test(g, px), "read": read_line(rows),
            "stale": stale, "counts": {"countries": sum(1 for r in rows if not r["group"]), "recession": sum(1 for r in rows if r["recession"] and not r["group"]),
                       "with_stock": sum(1 for r in rows if r["stock12"] is not None)}, "rules": {"long_from": LONG_FROM, "split": SPLIT, "lag_days": LAG_DAYS}}

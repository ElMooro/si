"""cm_core -- pure arithmetic for the commodity monitor (no AWS, no network), tested in tests/test_cm_core.py.

A series is a list of (date "YYYY-MM-DD", close) sorted by date with no gaps in values.
"""
from __future__ import annotations

from datetime import date, timedelta
import math

# (FMP symbol, name, group, unit, COT ticker or None)
UNIVERSE = [
    ("CLUSD", "WTI crude oil", "Energy", "$ a barrel", "CL"),
    ("BZUSD", "Brent crude oil", "Energy", "$ a barrel", "BZ"),
    ("NGUSD", "Natural gas", "Energy", "$ per mmBtu", "NG"),
    ("RBUSD", "Gasoline (RBOB)", "Energy", "$ a gallon", "RB"),
    ("HOUSD", "Heating oil", "Energy", "$ a gallon", "HO"),
    ("GCUSD", "Gold", "Metals", "$ an ounce", "GC"),
    ("SIUSD", "Silver", "Metals", "$ an ounce", "SI"),
    ("HGUSD", "Copper", "Metals", "$ a pound", "HG"),
    ("PLUSD", "Platinum", "Metals", "$ an ounce", "PL"),
    ("PAUSD", "Palladium", "Metals", "$ an ounce", "PA"),
    ("ALIUSD", "Aluminium", "Metals", "$ a tonne", None),
    ("ZCUSX", "Corn", "Grains", "cents a bushel", "ZC"),
    ("ZSUSX", "Soybeans", "Grains", "cents a bushel", "ZS"),
    ("KEUSX", "Wheat (Kansas City)", "Grains", "cents a bushel", "KE"),
    ("ZMUSD", "Soybean meal", "Grains", "$ a short ton", "ZM"),
    ("ZLUSX", "Soybean oil", "Grains", "cents a pound", "ZL"),
    ("ZOUSX", "Oats", "Grains", "cents a bushel", "ZO"),
    ("ZRUSD", "Rough rice", "Grains", "$ per hundredweight", "ZR"),
    ("KCUSX", "Coffee", "Softs", "cents a pound", "KC"),
    ("SBUSX", "Sugar", "Softs", "cents a pound", "SB"),
    ("CCUSD", "Cocoa", "Softs", "$ a tonne", "CC"),
    ("CTUSX", "Cotton", "Softs", "cents a pound", "CT"),
    ("OJUSX", "Orange juice", "Softs", "cents a pound", "OJ"),
    ("LBUSD", "Lumber", "Softs", "$ per 1,000 board feet", "LBR"),
    ("LEUSX", "Live cattle", "Livestock", "cents a pound", "LE"),
    ("GFUSX", "Feeder cattle", "Livestock", "cents a pound", "GF"),
    ("HEUSX", "Lean hogs", "Livestock", "cents a pound", "HE"),
    ("DCUSD", "Milk (Class III)", "Livestock", "$ per hundredweight", "DC"),
]
# reference rows: the S&P 500 first, then the dollar, so every commodity reads against both
REFS = [("ESUSD", "S&P 500 (front future)", "Reference", "index points", "ES"), ("DXUSD", "US dollar index (front future)", "Reference", "index", "DX")]
GROUPS = ["Reference", "Energy", "Metals", "Grains", "Softs", "Livestock"]
PERIODS = [("1d", 1), ("1w", 5), ("1m", 21), ("3m", 63), ("6m", 126), ("1y", 252), ("3y", 756), ("5y", 1260), ("10y", 2520)]
FIRST_YEAR = 1996


def clean(rows):
    out = {}
    for d, v in rows or []:
        try:
            v = float(v)
        except (TypeError, ValueError):
            continue
        if d and isinstance(d, str) and len(d) >= 10 and math.isfinite(v) and v > 0:
            out[d[:10]] = v
    return sorted(out.items())


def r(x, k=2):
    return None if x is None or not math.isfinite(x) else round(x, k)


def ret(s, n):
    if len(s) <= n:
        return None
    a, b = s[-1 - n][1], s[-1][1]
    return (b / a - 1) * 100 if a else None


def ytd(s):
    if not s:
        return None
    y = s[-1][0][:4]
    prev = [v for d, v in s if d[:4] < y]
    return (s[-1][1] / prev[-1] - 1) * 100 if prev else None


def window(s, days):
    """closes within the last `days` calendar days of the series"""
    if not s:
        return []
    cut = (date.fromisoformat(s[-1][0]) - timedelta(days=days)).isoformat()
    return [v for d, v in s if d > cut]


def range_pos(s, days=365):
    w = window(s, days)
    if len(w) < 20:
        return None, None, None
    hi, lo = max(w), min(w)
    pos = (s[-1][1] - lo) / (hi - lo) * 100 if hi > lo else 50.0
    return hi, lo, pos


def from_high(s):
    if not s:
        return None, None
    hi_d, hi = max(s, key=lambda p: p[1])
    return (s[-1][1] / hi - 1) * 100, hi_d


def sma(s, n):
    if len(s) < n:
        return None
    return sum(v for _, v in s[-n:]) / n


def vol_1y(s):
    w = [v for _, v in s[-253:]]
    if len(w) < 120:
        return None
    rs = [math.log(w[i] / w[i - 1]) for i in range(1, len(w)) if w[i - 1] > 0]
    m = sum(rs) / len(rs)
    return math.sqrt(sum((x - m) ** 2 for x in rs) / (len(rs) - 1)) * math.sqrt(252) * 100


def weekly(s):
    """last close of each ISO week, keyed by the Friday-ish date of that close"""
    out = {}
    for d, v in s:
        y, w, _ = date.fromisoformat(d).isocalendar()
        out[(y, w)] = (d, v)
    return [out[k] for k in sorted(out)]


def monthly(s):
    out = {}
    for d, v in s:
        out[d[:7]] = v
    return sorted(out.items())


def corr(a, b):
    n = len(a)
    if n < 20:
        return None
    ma, mb = sum(a) / n, sum(b) / n
    sa = math.sqrt(sum((x - ma) ** 2 for x in a))
    sb = math.sqrt(sum((x - mb) ** 2 for x in b))
    if not sa or not sb:
        return None
    return sum((x - ma) * (y - mb) for x, y in zip(a, b)) / (sa * sb)


def weekly_corr(s, t, weeks=52):
    """correlation of weekly % changes over the last `weeks` weeks, matched on the week"""
    ws = {date.fromisoformat(d).isocalendar()[:2]: v for d, v in weekly(s)}
    wt = {date.fromisoformat(d).isocalendar()[:2]: v for d, v in weekly(t)}
    keys = sorted(set(ws) & set(wt))[-(weeks + 1):]
    a, b = [], []
    for k0, k1 in zip(keys, keys[1:]):
        a.append(ws[k1] / ws[k0] - 1)
        b.append(wt[k1] / wt[k0] - 1)
    return corr(a, b)


def year_change(m):
    """[(YYYY-MM, % change from the same month a year before)] from monthly closes"""
    d = dict(m)
    out = []
    for k, v in m:
        prev = "%04d-%s" % (int(k[:4]) - 1, k[5:7])
        if prev in d and d[prev]:
            out.append((k, (v / d[prev] - 1) * 100))
    return out


def calendar_years(s, first=FIRST_YEAR):
    """{year: % change} from the last close of the year before to the last close of the year (current year: to date)"""
    last = {}
    for d, v in s:
        last[int(d[:4])] = v
    out = {}
    for y in sorted(last):
        if y >= first and (y - 1) in last:
            out[y] = (last[y] / last[y - 1] - 1) * 100
    return out


def seasonality(m, first=FIRST_YEAR, current=None):
    """average % change and share of years up for each calendar month (complete months from `first`)"""
    by = {k: v for k, v in m}
    rows = [[] for _ in range(12)]
    for k, v in m:
        if k == current:
            continue
        y, mo = int(k[:4]), int(k[5:7])
        if y < first:
            continue
        prev = "%04d-%02d" % (y - (mo == 1), 12 if mo == 1 else mo - 1)
        if prev in by and by[prev]:
            rows[mo - 1].append((v / by[prev] - 1) * 100)
    out = []
    for xs in rows:
        if len(xs) < 5:
            out.append(None)
            continue
        xs2 = sorted(xs)
        med = xs2[len(xs2) // 2] if len(xs2) % 2 else (xs2[len(xs2) // 2 - 1] + xs2[len(xs2) // 2]) / 2
        out.append({"avg": r(sum(xs) / len(xs)), "med": r(med), "up": r(100 * sum(1 for x in xs if x > 0) / len(xs), 0), "n": len(xs)})
    return out


def pctile(xs, v):
    xs = [x for x in xs if x is not None]
    if not xs or v is None:
        return None
    return 100.0 * sum(1 for x in xs if x <= v) / len(xs)


def row(sym, name, group, unit, s, today):
    last_d, last = s[-1]
    stale = (date.fromisoformat(today) - date.fromisoformat(last_d)).days > 6
    hi, lo, pos = range_pos(s)
    fh, fh_d = from_high([p for p in s if p[0] >= "%d-01-01" % FIRST_YEAR] or s)
    a200 = sma(s, 200)
    rets = {k: r(ret(s, n)) for k, n in PERIODS}
    rets["ytd"] = r(ytd(s))
    m = monthly(s)
    yc = year_change(m)
    yc_vals = [v for k, v in yc if k >= "%d-01" % FIRST_YEAR]
    return {
        "sym": sym, "name": name, "group": group, "unit": unit, "date": last_d, "stale": stale, "from": s[0][0], "last": r(last, 4),
        "ret": rets, "hi52": r(hi, 4), "lo52": r(lo, 4), "range52": r(pos, 0),
        "from_high": r(fh, 1), "high_date": fh_d, "vs200": r((last / a200 - 1) * 100 if a200 else None, 1),
        "vol": r(vol_1y(s), 1),
        "yc": r(yc[-1][1], 1) if yc else None,
        "yc_pct": r(pctile(yc_vals, yc[-1][1]) if yc else None, 0),
    }


def heat_rank(rows, key):
    xs = [x for x in rows if x["ret"].get(key) is not None and x["group"] != "Reference"]
    return [x["sym"] for x in sorted(xs, key=lambda x: -x["ret"][key])]


def cot_fields(m):
    """managed money (or large speculators) from a cot-desk market: net share of open interest, its 3-year rank, 4-week change"""
    if not isinstance(m, dict):
        return None
    g = m.get("g") or {}
    who, lab = None, None
    for k, label in (("mm", "managed money"), ("lf", "leveraged funds"), ("nc", "large speculators")):
        if isinstance(g.get(k), dict) and g[k].get("pct") is not None:
            who, lab = g[k], label
            break
    if not who:
        return None
    p = who.get("p") or {}
    return {"who": lab, "net_pct": who.get("pct"), "p3y": p.get("3y"), "p10y": p.get("10y"), "d4_pct": who.get("d4_pct"), "date": m.get("date"),
            "oi_usd": (m.get("usd") or {}).get("oi")}

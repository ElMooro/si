"""sx_build - pure logic of the Sector Exposure Research visuals (no network, no AWS).

Khalid, 2026-12-16: "Sector exposure Research needs visuals and heatmaps."

Every series is a list of (YYYY-MM-DD, close) daily closes. The S&P 500 is SPY (price, like the sector funds, so both
legs of every comparison leave dividends out). A sector's history before its fund started (the SPDR sector funds began
in December 1998, real estate in October 2015, communication services in June 2018) comes from the S&P 500 sector index
when one is supplied; its monthly changes are chained onto the fund's, never mixed inside one month.

A return over a window is the last close against the last close on or before the same calendar day that many weeks,
months or years back; "vs S&P 500" is the sector's return minus SPY's over exactly the same dates, in percentage points.
"""
from __future__ import annotations

from bisect import bisect_right
from datetime import date, timedelta
import math

BENCH = "SPY"
SECTORS = [  # fund, name, the S&P 500 sector index, the sector's name in the site's S&P 500 market map
    ("XLK", "Technology", "^SP500-45", "Technology"),
    ("XLF", "Financials", "^SP500-40", "Financials"),
    ("XLV", "Health Care", "^SP500-35", "Health Care"),
    ("XLY", "Consumer Discretionary", "^SP500-25", "Consumer Discretionary"),
    ("XLC", "Communication Services", "^SP500-50", "Communication Services"),
    ("XLI", "Industrials", "^SP500-20", "Industrials"),
    ("XLP", "Consumer Staples", "^SP500-30", "Consumer Staples"),
    ("XLE", "Energy", "^SP500-10", "Energy"),
    ("XLU", "Utilities", "^SP500-55", "Utilities"),
    ("XLRE", "Real Estate", "^SP500-60", "Real Estate"),
    ("XLB", "Materials", "^SP500-15", "Materials"),
]
WIN = [("d", "Day"), ("w", "Week"), ("m", "Month"), ("q", "3 months"), ("h", "6 months"), ("ytd", "Year to date"),
       ("y", "Year"), ("y3", "3 years"), ("y5", "5 years"), ("y10", "10 years")]
WIN_KEYS = [k for k, _ in WIN]
MONTHS_FROM = "1995-12"
YEARS_FROM = 1996
CORR_DAYS = 252


def clean(rows):
    out = {}
    for r in rows or []:
        try:
            d, v = r[0], float(r[1])
        except (TypeError, ValueError, IndexError):
            continue
        if isinstance(d, str) and len(d) >= 10 and v > 0 and math.isfinite(v):
            out[d[:10]] = v
    return sorted(out.items())


def shift_months(d: date, k: int) -> date:
    m = d.month - 1 - k
    y = d.year + m // 12
    m = m % 12 + 1
    leap = y % 4 == 0 and (y % 100 != 0 or y % 400 == 0)
    last = [31, 29 if leap else 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31][m - 1]
    return date(y, m, min(d.day, last))


def anchor(last: str, k: str) -> str:
    d = date.fromisoformat(last)
    months = {"m": 1, "q": 3, "h": 6, "y": 12, "y3": 36, "y5": 60, "y10": 120}
    if k == "w":
        return (d - timedelta(days=7)).isoformat()
    if k == "ytd":
        return "%d-12-31" % (d.year - 1)
    return shift_months(d, months[k]).isoformat()


def at_or_before(rows, dates, day):
    i = bisect_right(dates, day)
    return rows[i - 1] if i else None


def pct(a, b, nd=2):
    if a is None or b is None or not b:
        return None
    return round((a / b - 1) * 100, nd)


def window_returns(rows, last=None):
    """{window: % or None} read at `last` (default: the series' own last date). A window that starts before the
    series does is None, never a shorter window."""
    if len(rows) < 2:
        return {k: None for k in WIN_KEYS}
    dates = [d for d, _ in rows]
    end = at_or_before(rows, dates, last or dates[-1])
    if not end:
        return {k: None for k in WIN_KEYS}
    i = dates.index(end[0])
    out = {"d": pct(end[1], rows[i - 1][1]) if i else None}
    for k in WIN_KEYS[1:]:
        a = anchor(end[0], k)
        st = at_or_before(rows, dates, a)
        out[k] = pct(end[1], st[1]) if st and a >= dates[0] else None
    return out


def excess(r, b):
    return {k: (round(r[k] - b[k], 2) if r.get(k) is not None and b.get(k) is not None else None) for k in r}


def month_ends(rows):
    """{YYYY-MM: last close of that month}."""
    out = {}
    for d, v in rows:
        out[d[:7]] = v
    return out


def month_list(a: str, b: str):
    y, m = int(a[:4]), int(a[5:7])
    out = []
    while "%04d-%02d" % (y, m) <= b:
        out.append("%04d-%02d" % (y, m))
        m += 1
        if m > 12:
            y, m = y + 1, 1
    return out


def spliced_months(fund_rows, index_rows, months):
    """month-end levels over `months`: the fund's own month-ends from its first full month, the sector index's monthly
    changes chained on before that. None where neither covers the month. Also returns the month the fund takes over."""
    fm, im = month_ends(fund_rows), month_ends(index_rows or [])
    fund_from = None
    if fund_rows:
        first = fund_rows[0][0][:7]
        later = [m for m in months if m > first and m in fm]   # the first month-end after a full month of the fund
        fund_from = later[0] if later else None
    lv = [None] * len(months)
    if fund_from:
        k0 = months.index(fund_from)
        for k in range(k0, len(months)):
            lv[k] = fm.get(months[k], lv[k - 1] if k > k0 else None)
        for k in range(k0 - 1, -1, -1):                        # chain the index backwards from the fund's level
            a, b = im.get(months[k]), im.get(months[k + 1])
            if lv[k + 1] is None or not a or not b:
                break
            lv[k] = lv[k + 1] * a / b
    elif im:
        for k, m in enumerate(months):
            lv[k] = im.get(m)
    return [round(v, 4) if v else None for v in lv], fund_from


def chg(a, b, nd=2):
    return round((a / b - 1) * 100, nd) if a and b else None


def calendar_years(months, levels, first_year=YEARS_FROM):
    """{year: % change Dec to Dec (the last year to the latest month)}."""
    ix = {m: i for i, m in enumerate(months)}
    out = {}
    last_year = int(months[-1][:4])
    for y in range(first_year, last_year + 1):
        a = ix.get("%d-12" % (y - 1))
        b = ix.get("%d-12" % y, len(months) - 1 if y == last_year else None)
        if a is None or b is None:
            continue
        out[str(y)] = chg(levels[b], levels[a])
    return out


def rolling(levels, n):
    """% change over n months at every month (None until n months exist)."""
    return [chg(levels[k], levels[k - n]) if k >= n else None for k in range(len(levels))]


def minus(a, b):
    return [round(x - y, 2) if x is not None and y is not None else None for x, y in zip(a, b)]


def flips(series, months):
    """months where a 12-month excess series changed sign: [(month, 'up'|'down')]."""
    out, prev = [], None
    for m, v in zip(months, series):
        if v is None or v == 0:
            continue
        s = 1 if v > 0 else -1
        if prev is not None and s != prev:
            out.append((m, "up" if s > 0 else "down"))
        prev = s
    return out


def daily_returns(rows):
    return {rows[i][0]: rows[i][1] / rows[i - 1][1] - 1 for i in range(1, len(rows))}


def risk(series, bench, days=CORR_DAYS):
    """beta to the S&P 500, correlation, yearly volatility (%) and the worst fall from a high (%) over the last
    `days` common sessions."""
    rb = daily_returns(bench[-(days + 1):])
    out = {}
    for s, rows in series.items():
        rs = daily_returns(rows[-(days + 30):])
        common = sorted(set(rs) & set(rb))[-days:]
        if len(common) < 60:
            out[s] = None
            continue
        x = [rb[d] for d in common]
        y = [rs[d] for d in common]
        mx, my = sum(x) / len(x), sum(y) / len(y)
        vx = sum((a - mx) ** 2 for a in x) / (len(x) - 1)
        vy = sum((a - my) ** 2 for a in y) / (len(y) - 1)
        cv = sum((a - mx) * (b - my) for a, b in zip(x, y)) / (len(x) - 1)
        tail = [v for d, v in rows if d >= common[0]]
        peak, worst = 0.0, 0.0
        for v in tail:
            peak = max(peak, v)
            worst = min(worst, v / peak - 1)
        out[s] = {"beta": round(cv / vx, 2) if vx else None, "corr": round(cv / math.sqrt(vx * vy), 2) if vx and vy else None,
                  "vol": round(math.sqrt(vy * 252) * 100, 1), "dd": round(worst * 100, 1), "n": len(common)}
    return out


def corr_matrix(series, order, days=CORR_DAYS):
    rets = {s: daily_returns(series[s][-(days + 30):]) for s in order if series.get(s)}
    common = None
    for s in rets:
        common = set(rets[s]) if common is None else common & set(rets[s])
    common = sorted(common or [])[-days:]
    syms = [s for s in order if s in rets]
    if len(common) < 60:
        return {"syms": syms, "m": [], "n": len(common)}
    cols = {s: [rets[s][d] for d in common] for s in syms}

    def c(a, b):
        ma, mb = sum(a) / len(a), sum(b) / len(b)
        va = sum((x - ma) ** 2 for x in a)
        vb = sum((x - mb) ** 2 for x in b)
        return sum((x - ma) * (y - mb) for x, y in zip(a, b)) / math.sqrt(va * vb) if va and vb else None
    m = [[round(c(cols[a], cols[b]), 2) if a != b else 1.0 for b in syms] for a in syms]
    return {"syms": syms, "m": m, "n": len(common), "from": common[0], "to": common[-1]}


def weekly(rows):
    """last close of every ISO week: [(date, close)]."""
    out = {}
    for d, v in rows:
        y, w, _ = date.fromisoformat(d).isocalendar()
        out[(y, w)] = (d, v)
    return [out[k] for k in sorted(out)]


def rotation(series, bench, tail=10, slow=26, fast=4):
    """relative rotation: for each of the last `tail` weeks, x = the sector's 26-week return minus the S&P 500's
    (trend), y = the same over 4 weeks (momentum). Quadrants: leading (x>0, y>0), weakening (x>0, y<0), lagging
    (x<0, y<0), improving (x<0, y>0)."""
    wb = weekly(bench)
    bd = {d: v for d, v in wb}
    out = {}
    for s, rows in series.items():
        ws = [(d, v) for d, v in weekly(rows) if d in bd]
        pts = []
        for k in range(max(slow, len(ws) - tail), len(ws)):
            d, v = ws[k]
            a, b = ws[k - slow], ws[k - fast]
            x = chg(v, a[1]) - chg(bd[d], bd[a[0]]) if bd.get(a[0]) else None
            y = chg(v, b[1]) - chg(bd[d], bd[b[0]]) if bd.get(b[0]) else None
            if x is not None and y is not None:
                pts.append([d, round(x, 2), round(y, 2)])
        if pts:
            x, y = pts[-1][1], pts[-1][2]
            q = "leading" if x >= 0 and y >= 0 else "weakening" if x >= 0 else "lagging" if y < 0 else "improving"
            out[s] = {"pts": pts, "quad": q}
    return out


def turn(x12_now, x12_3m_ago, x3_now, x3_1m_ago):
    """a plain word for where a sector's lead over the S&P 500 is heading."""
    if x12_now is None or x3_now is None:
        return None
    if x12_3m_ago is not None and (x12_now > 0) != (x12_3m_ago > 0):
        return "crossed above" if x12_now > 0 else "crossed below"
    rising = x3_1m_ago is not None and x3_now > x3_1m_ago
    if x12_now < 0 and x3_now > 0 and rising:
        return "turning up"
    if x12_now > 0 and x3_now < 0 and not rising:
        return "turning down"
    if x12_now > 0 and x3_now > 0:
        return "leading"
    if x12_now < 0 and x3_now < 0:
        return "lagging"
    return "mixed"


def above_avg(rows, n=200):
    if len(rows) < n:
        return None
    avg = sum(v for _, v in rows[-n:]) / n
    return round((rows[-1][1] / avg - 1) * 100, 2)


def hi52(rows):
    if not rows:
        return None
    last = date.fromisoformat(rows[-1][0])
    a = shift_months(last, 12).isoformat()
    top = max(v for d, v in rows if d >= a)
    return round((rows[-1][1] / top - 1) * 100, 2)


def weights(market_map):
    """{fund: {"w": % of the S&P 500's market value, "mc", "n", "adv", "dec", "day", "members": [...]}} from the site's
    S&P 500 market map (data/market-map.json)."""
    agg = (market_map or {}).get("sector_agg") or {}
    tiles = (market_map or {}).get("tiles") or []
    total = sum(float(v.get("mc") or 0) for v in agg.values())
    out = {}
    for fund, _name, _idx, mm in SECTORS:
        a = agg.get(mm)
        if not a or not total:
            continue
        mem = sorted((t for t in tiles if t.get("s") == mm and isinstance(t.get("mc"), (int, float))), key=lambda t: -t["mc"])
        out[fund] = {"w": round(100 * float(a["mc"]) / total, 2), "mc": float(a["mc"]), "n": a.get("n"), "adv": a.get("adv"),
                     "dec": a.get("dec"), "day": a.get("chg_mcap_weighted"),
                     "members": [{"t": t["t"], "mc": t["mc"], "w": round(100 * t["mc"] / float(a["mc"]), 2),
                                  "d": t.get("c"), "wk": t.get("w"), "m": t.get("m1"), "q": t.get("m3"), "h": t.get("m6"),
                                  "y": t.get("y1"), "hi": t.get("hi")} for t in mem[:12]]}
    return out


def build(series, index_series, mmap, today):
    """the whole public document's sectors, years, months, correlation and rotation parts."""
    bench = series.get(BENCH) or []
    if len(bench) < 300:
        raise ValueError("S&P 500 (SPY) history missing")
    last = bench[-1][0]
    rb = window_returns(bench)
    months = month_list(MONTHS_FROM, last[:7])
    bl, _ = spliced_months(bench, None, months)
    b12, b3 = rolling(bl, 12), rolling(bl, 3)
    w = weights(mmap)
    rows, mrows = [], []
    yrs_b = calendar_years(months, bl)
    rows.append({"s": BENCH, "n": "S&P 500", "bench": True, "last": bench[-1][1], "at": last, "r": rb,
                 "x": {k: 0.0 if rb.get(k) is not None else None for k in rb}, "hi52": hi52(bench), "ma200": above_avg(bench),
                 "w": 100.0 if w else None, "years": yrs_b})
    mrows.append({"s": BENCH, "lv": bl, "r12": b12, "x12": [0.0 if v is not None else None for v in b12]})
    for fund, name, idx, _mm in SECTORS:
        rows_f = series.get(fund) or []
        if len(rows_f) < 2:
            continue
        r = window_returns(rows_f, last)
        lv, fund_from = spliced_months(rows_f, index_series.get(idx), months)
        r12, r3 = rolling(lv, 12), rolling(lv, 3)
        x12, x3 = minus(r12, b12), minus(r3, b3)
        k = len(months) - 1
        row = {"s": fund, "n": name, "idx": idx, "fund_from": fund_from, "first": rows_f[0][0], "last": rows_f[-1][1],
               "at": rows_f[-1][0], "stale": rows_f[-1][0] < last, "r": r, "x": excess(r, rb), "hi52": hi52(rows_f),
               "ma200": above_avg(rows_f), "years": calendar_years(months, lv),
               "x12": x12[k], "x12_3m": x12[k - 3] if k >= 3 else None, "x3": x3[k], "x3_1m": x3[k - 1] if k >= 1 else None}
        row["turn"] = turn(row["x12"], row["x12_3m"], row["x3"], row["x3_1m"])
        row["flips"] = flips(x12, months)[-6:]
        if fund in w:
            row.update({"w": w[fund]["w"], "mc": w[fund]["mc"], "members_n": w[fund]["n"], "adv": w[fund]["adv"],
                        "dec": w[fund]["dec"], "day_mm": w[fund]["day"], "members": w[fund]["members"]})
        row["xyears"] = {y: (round(v - yrs_b[y], 2) if v is not None and yrs_b.get(y) is not None else None)
                         for y, v in row["years"].items()}
        rows.append(row)
        mrows.append({"s": fund, "lv": lv, "r12": r12, "x12": x12})
    order = [BENCH] + [f for f, *_ in SECTORS]
    have = {s: series[s] for s in order if series.get(s)}
    rk = risk({s: v for s, v in have.items()}, bench)
    for row in rows:
        row["risk"] = rk.get(row["s"])
    rot = rotation({s: v for s, v in have.items() if s != BENCH}, bench)
    for row in rows:
        if row["s"] in rot:
            row["rot"] = rot[row["s"]]["quad"]
    daily = {}
    for s, v in have.items():
        tail = v[-260:]
        daily[s] = [[d, round(c, 4)] for d, c in tail]
    return {"as_of": last, "rows": rows, "months": months, "mrows": mrows, "corr": corr_matrix(have, order),
            "rotation": rot, "daily": daily}


def leaders(rows, k):
    """sectors best first over window k by their lead over the S&P 500 (S&P 500 itself left out)."""
    xs = [r for r in rows if not r.get("bench") and (r.get("x") or {}).get(k) is not None]
    return [r["s"] for r in sorted(xs, key=lambda r: -r["x"][k])]


def read(doc):
    """one plain paragraph: where the S&P 500 is, who leads, who turns."""
    rows = doc["rows"]
    b = rows[0]
    q = leaders(rows, "q")
    by = {r["s"]: r for r in rows}
    beat = sum(1 for r in rows[1:] if (r["x"] or {}).get("q") is not None and r["x"]["q"] > 0)
    up = [by[s]["n"] for s in by if by[s].get("turn") in ("turning up", "crossed above")]
    down = [by[s]["n"] for s in by if by[s].get("turn") in ("turning down", "crossed below")]
    parts = ["S&P 500 %s over 3 months, %s over a year." % (fmt(b["r"].get("q")), fmt(b["r"].get("y")))]
    if q:
        parts.append("Leaders over 3 months: %s; laggards: %s. %d of %d sectors beat the index." % (
            ", ".join("%s %s" % (by[s]["n"], fmtx(by[s]["x"]["q"])) for s in q[:2]),
            ", ".join("%s %s" % (by[s]["n"], fmtx(by[s]["x"]["q"])) for s in q[-2:][::-1]), beat, len(rows) - 1))
    if up:
        parts.append("Turning up against the index: %s." % ", ".join(up))
    if down:
        parts.append("Turning down: %s." % ", ".join(down))
    return " ".join(parts)


def fmt(v):
    return "n/a" if v is None else ("%+.1f%%" % v)


def fmtx(v):
    return "n/a" if v is None else ("%+.1f pts" % v)

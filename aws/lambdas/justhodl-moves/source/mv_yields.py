"""US Treasury yields for the phone (Khalid, 2027-01-01: "Also add us treasury auctions and us treasury yields to my app"): every
maturity as it stands and how far it moved, the curve against earlier days, the gaps between maturities and what is left after
inflation, with months since 1996. FRED carries the long record, the Treasury's own daily file the newest days. Pure."""
from bisect import bisect_right
from datetime import date, timedelta

MAT = [("1M", "1-month", "DGS1MO", "1 Mo"), ("3M", "3-month", "DGS3MO", "3 Mo"), ("6M", "6-month", "DGS6MO", "6 Mo"), ("1Y", "1-year", "DGS1", "1 Yr"), ("2Y", "2-year", "DGS2", "2 Yr"), ("3Y", "3-year", "DGS3", "3 Yr"),
       ("5Y", "5-year", "DGS5", "5 Yr"), ("7Y", "7-year", "DGS7", "7 Yr"), ("10Y", "10-year", "DGS10", "10 Yr"), ("20Y", "20-year", "DGS20", "20 Yr"), ("30Y", "30-year", "DGS30", "30 Yr")]
REAL = [("R5", "5-year after inflation", "DFII5", "5 YR"), ("R10", "10-year after inflation", "DFII10", "10 YR"), ("R30", "30-year after inflation", "DFII30", "30 YR")]
GAPS = [("10Y2Y", "10-year less 2-year", "10Y", "2Y"), ("10Y3M", "10-year less 3-month", "10Y", "3M"), ("30Y5Y", "30-year less 5-year", "30Y", "5Y")]
HOPE = [("E5", "Inflation expected over 5 years", "5Y", "R5"), ("E10", "Inflation expected over 10 years", "10Y", "R10")]
FRED = [m[2] for m in MAT + REAL]
WIN = ["1D", "1W", "1M", "3M", "YTD", "1Y", "5Y"]


def table(csv, names):
    """The Treasury's file of a year: {maturity: {day: yield}}."""
    l = [[c.strip().strip('"') for c in r.split(",")] for r in (csv or "").splitlines() if r.strip()]
    if len(l) < 2 or l[0][0] != "Date":
        return {}
    at = {h.lower(): i for i, h in enumerate(l[0])}
    out = {k: {} for k, h in names.items() if h.lower() in at}
    for r in l[1:]:
        try:
            m, d, y = r[0].split("/")
            day = f"{int(y):04d}-{int(m):02d}-{int(d):02d}"
        except ValueError:
            continue
        for k in out:
            i = at[names[k].lower()]
            try:
                out[k][day] = float(r[i])
            except (IndexError, ValueError):
                pass
    return out


def back(d, w):
    y, m, x = int(d[:4]), int(d[5:7]), int(d[8:10])
    if w == "1W":
        return (date(y, m, x) - timedelta(days=7)).isoformat()
    if w == "YTD":
        return f"{y - 1}-12-31"
    n = {"1M": 1, "3M": 3, "1Y": 12, "5Y": 60}[w]
    t = y * 12 + m - 1 - n
    return f"{t // 12:04d}-{t % 12 + 1:02d}-{x:02d}"                                        # "2026-02-31" still sorts after every day of that month


def at(rows, d, slack=10):
    """The reading that stood on a day: that day's or the last one before it, never one that is long gone."""
    i = bisect_right(rows, (d, 99.0)) - 1
    if i < 0:
        return None
    a, b = date.fromisoformat(rows[i][0]), date(int(d[:4]), int(d[5:7]), min(int(d[8:10]), 28))
    return rows[i] if (b - a).days <= slack else None


def moves(rows):
    """Changes in hundredths of a point."""
    d, v = rows[-1]
    out = [round((v - rows[-2][1]) * 100) if len(rows) > 1 else None]
    for w in WIN[1:]:
        p = at(rows, back(d, w))
        out.append(round((v - p[1]) * 100) if p else None)
    return out


def months(rows, first="1996-01"):
    """["1996-01", [last reading of each month, or None]]"""
    m = {}
    for d, v in rows:
        if d[:7] >= first:
            m[d[:7]] = v
    if not m:
        return None
    a, z = min(m), max(m)
    n = (int(z[:4]) - int(a[:4])) * 12 + int(z[5:]) - int(a[5:]) + 1
    k = [f"{(int(a[:4]) * 12 + int(a[5:]) - 1 + i) // 12:04d}-{(int(a[:4]) * 12 + int(a[5:]) - 1 + i) % 12 + 1:02d}" for i in range(n)]
    return [a, [m.get(x) for x in k]]


def one(k, n, rows):
    yr = rows[bisect_right(rows, (back(rows[-1][0], "1Y"), 99.0)):]
    lo, hi = min(yr, key=lambda r: r[1]), max(yr, key=lambda r: r[1])
    al = sorted(v for d, v in rows if d >= "1996")
    return {"k": k, "n": n, "v": rows[-1][1], "d": rows[-1][0], "ch": moves(rows), "lo": [lo[1], lo[0]], "hi": [hi[1], hi[0]], "rank": round(100 * bisect_right(al, rows[-1][1]) / len(al)), "from": max("1996", rows[0][0][:4])}


def less(a, b):
    m = dict(b)
    return [(d, round(v - m[d], 2)) for d, v in a if d in m]


def since(rows):
    """Since when the gap has been on this side of zero."""
    neg, i = rows[-1][1] < 0, len(rows) - 1
    while i > 0 and (rows[i - 1][1] < 0) == neg:
        i -= 1
    return rows[i][0] if i else None


def fresher(fr, par, real, vix=()):
    """FRED has a day's yields and VIX a working day late. Their own publishers' newest days are put behind FRED's last one, so that the
    key numbers and the moves stand on the same day as the yields screen. A source that does not agree with FRED on the days both have is
    not used. Returns how many days each series gained."""
    g = lambda t, k: t.get(k) or {}                                                            # noqa: E731
    minus = lambda a, b: {d: round(v - b[d], 2) for d, v in a.items() if d in b}                # noqa: E731
    ten, real10 = g(par, "10Y"), g(real, "R10")
    own = {"DGS2": g(par, "2Y"), "DGS10": ten, "DGS30": g(par, "30Y"), "DFII10": real10, "T10Y2Y": minus(ten, g(par, "2Y")), "T10Y3M": minus(ten, g(par, "3M")),
           "T10YIE": minus(ten, real10), "VIXCLS": {d: round(v, 2) for d, v in vix}}
    got = {}
    for k, new in own.items():
        old = fr.get(k) or []
        both = [(v, new[d]) for d, v in old[-15:] if d in new]
        if len(both) < 5 or sum(abs(x - y) > 0.0151 for x, y in both) > 1:
            continue
        more = sorted((d, v) for d, v in new.items() if d > old[-1][0])[:5]
        if more:
            fr[k], got[k] = old + more, len(more)
    return got


def build(fred, par, real):
    """fred: {series: [(day, v)]}; par, real: the Treasury's newest files as table() gives them."""
    line = {}
    for k, _, f, _ in MAT + REAL:
        m = dict(fred.get(f) or [])
        m.update((par if not k.startswith("R") else real).get(k) or {})
        if len(m) > 300:
            line[k] = sorted(m.items())
    if "10Y" not in line or len(line) < 9:
        return None
    last = line["10Y"][-1][0]
    ok = {k for k, r in line.items() if at(r, last)}                                          # one that stopped is left out, not shown as today's
    for k, n, a, b in GAPS + HOPE:
        if {a, b} <= ok:
            line[k] = less(line[a], line[b])
            ok.add(k)
    name = {k: n for k, n, *_ in MAT + REAL + GAPS + HOPE}
    pick = lambda l: [one(k, name[k], line[k]) for k, *_ in l if k in ok]                      # noqa: E731
    gaps = pick(GAPS)
    for g in gaps:
        g["since"] = since(line[g["k"]])
    curve = {"k": [k for k, *_ in MAT if k in ok], "now": [line[k][-1][1] for k, *_ in MAT if k in ok], "d": last}
    for w in ("1W", "1M", "1Y"):
        p = [at(line[k], back(last, w)) for k in curve["k"]]
        curve[w] = [x and x[1] for x in p]
        curve["d" + w] = next((x[0] for x in p if x), None)
    days = [d for d, _ in line["10Y"][-261:]]
    return {"d": last, "win": WIN, "rows": pick(MAT), "gaps": gaps, "real": pick(REAL), "hope": pick(HOPE), "curve": curve, "months": {k: months(line[k]) for k in line if k in ok},
            "days": days, "day": {k: [dict(line[k]).get(d) for d in days] for k in line if k in ok}}


def quarters(days, first="1996"):
    """A maturity's sales by quarter: ["1996-Q1", bids per dollar, dealers' part, yield], each the average of its sales."""
    q = {}
    for d, a in days.items():
        if d >= first:
            q.setdefault(f"{d[:4]}-Q{(int(d[5:7]) + 2) // 3}", []).append(a)
    mean = lambda l, k, n: (lambda v: round(sum(v) / len(v), n) if v else None)([x[k] for x in l if x.get(k) is not None])        # noqa: E731
    return [[k, mean(l, "btc", 2), mean(l, "pd", 1), mean(l, "y", 2)] for k, l in sorted(q.items())]

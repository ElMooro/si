"""justhodl-quant-tools, third batch (2026-12-19): six market timing tools hedge funds and institutions watch, as plain maths.
No input or output, no network.

Khalid, 2026-12-19 12:57 UTC: "Add more proven hedge funds and institutional investors tools that my system dont have. Start
with the most popular ones".

  calendar     turn of the month (last trading day + first 3), pre-holiday days, scheduled FOMC announcement days and the day
               before (Lucca and Moench's pre-FOMC drift), Halloween (November-April against May-October), Santa Claus rally
  vts          VIX term structure: the VIX over the 3-month VIX (VXV / VIX3M); above 1 = backwardation, short-dated fear
  skew         Cboe SKEW index (priced tail risk in S&P 500 options) and its percentile in its own history since 1990
  rai          risk appetite index: the average of seven 3-year z-scores of 63-day moves (stocks vs Treasuries, small vs large
               caps, copper vs gold, Australian dollar vs yen, cyclicals vs defensives, minus the change in the Baa spread, minus
               the VIX), the way bank strategists build risk-on / risk-off gauges
  val          Shiller CAPE and the excess CAPE yield (1/CAPE minus the 10-year real yield, Shiller's ECY) with the 10-year real
               return forecast an expanding regression made at each month end from outcomes known then
  liq          Fed net liquidity: Fed balance sheet minus the Treasury's account at the Fed minus overnight reverse repos, and
               its 4-week change

The tested records are qt_records.RECORD_TIMING; jh-chart-quant.js carries the same dict."""
from __future__ import annotations

import bisect
import csv
import io
import math
import re
from datetime import date, timedelta

START = "1996-01-01"
RAI_L = 63           # 63 trading days, about 3 months
RAI_W = 756          # z-score over the last 3 years
RAI_MIN = 252
RAI_NEED = 4         # need at least 4 of the 7 parts
VTS_TH = 1.0         # picked on 2008-2015: hold the S&P 500 while VIX / VIX3M is below 1
LIQ_L = 4            # picked on 2003-2012: weeks of change in net liquidity
UST_DUR = 8.3        # 10-year Treasury duration for the daily total return built from its yield
MON = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"]


def finite(x):
    return isinstance(x, (int, float)) and not (isinstance(x, float) and (math.isnan(x) or math.isinf(x)))


def r(x, nd=4):
    return round(x, nd) if finite(x) else None


class AsOf:
    """last value on or before a day (and how many calendar days old it is)."""

    def __init__(self, pts):
        pts = sorted((d[:10], float(v)) for d, v in pts if finite(v))
        self.d = [p[0] for p in pts]
        self.v = [p[1] for p in pts]

    def __call__(self, day, max_age=None):
        i = bisect.bisect_right(self.d, day) - 1
        if i < 0:
            return None
        if max_age is not None and (date.fromisoformat(day) - date.fromisoformat(self.d[i])).days > max_age:
            return None
        return self.v[i]

    def on(self, day):
        i = bisect.bisect_left(self.d, day)
        return self.v[i] if i < len(self.d) and self.d[i] == day else None


# ---------------------------------------------------------------------------------------------------------- parsers
def parse_cboe(text):
    """Cboe daily index history CSV (DATE,SKEW or DATE,OPEN,HIGH,LOW,CLOSE) -> [(YYYY-MM-DD, close)]."""
    out = []
    for row in list(csv.reader(io.StringIO(text or "")))[1:]:
        try:
            m, d, y = row[0].strip().split("/")
            v = float(row[-1])
        except (ValueError, IndexError):
            continue
        if v > 0:
            out.append(("%s-%s-%s" % (y, m.zfill(2), d.zfill(2)), v))
    return sorted(out)


def parse_shiller(text):
    """Shiller's monthly S&P 500 data (datasets/s-and-p-500 data.csv) -> list of dict rows."""
    def f(x):
        try:
            return float(x)
        except (TypeError, ValueError):
            return None
    rows = []
    for row in csv.DictReader(io.StringIO(text or "")):
        d = (row.get("Date") or "")[:7]
        if len(d) == 7:
            rows.append({"m": d, "cpi": f(row.get("Consumer Price Index")), "ly": f(row.get("Long Interest Rate")),
                         "rp": f(row.get("Real Price")), "rd": f(row.get("Real Dividend")), "cape": f(row.get("PE10"))})
    return rows


def _mon(s):
    return MON.index(s[:3].lower()) + 1


def parse_fomc_current(html):
    """Scheduled FOMC announcement days (the last day of each meeting) from the Fed's fomccalendars.htm; notation votes and
    unscheduled calls left out."""
    t = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", "|", html or ""))
    t = re.sub(r"(\| ?)+", "|", t)
    out = set()
    for blk in re.finditer(r"(\d{4}) FOMC Meetings\|(.*?)(?=\d{4} FOMC Meetings|$)", t):
        y = int(blk.group(1))
        pat = (r"\|((?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*(?:/(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)"
               r"[a-z]*)?)\|(\d{1,2})(?:-(\d{1,2}))?(\*?)( \([a-z ]+\))?(?=\|)")
        for m in re.finditer(pat, "|" + blk.group(2)):
            m1, d1, d2, _star, note = m.groups()
            if note:
                continue
            mo = _mon(m1.split("/")[-1]) if (d2 and "/" in m1) else _mon(m1.split("/")[0])
            try:
                out.add(date(y, mo, int(d2 or d1)).isoformat())
            except ValueError:
                continue
    return sorted(out)


# ---------------------------------------------------------------------------------------------------------- calendar
def weekday_gap(a, b):
    """weekdays strictly between two trading days (a market holiday when > 0)."""
    da, db = date.fromisoformat(a), date.fromisoformat(b)
    n, x = 0, da + timedelta(days=1)
    while x < db:
        if x.weekday() < 5:
            n += 1
        x += timedelta(days=1)
    return n


def calendar_flags(days, fomc, holidays=()):
    """per trading day: turn of month, pre-holiday, FOMC day, FOMC eve, Halloween half, Santa window. The last day's
    'next day' comes from the holiday list (so the final bar is classed right)."""
    n = len(days)
    fset = set(fomc)
    hol = set(holidays)
    # the month's last trading day needs the days after the last bar: extend with the coming trading days
    ext = list(days) + (next_trading_days(days[-1], holidays, 30) if n else [])
    pos, from_end = [0] * len(ext), [0] * len(ext)
    i = 0
    while i < len(ext):
        j = i
        while j < len(ext) and ext[j][:7] == ext[i][:7]:
            j += 1
        for k in range(i, j):
            pos[k], from_end[k] = k - i + 1, j - k
        i = j
    pre = [False] * n
    for k in range(n - 1):
        pre[k] = weekday_gap(days[k], days[k + 1]) > 0
    if n:
        x = date.fromisoformat(days[-1]) + timedelta(days=1)
        while x.weekday() >= 5:
            x += timedelta(days=1)
        pre[-1] = x.isoformat() in hol
    fday = [d in fset for d in days]
    feve = [False] * n
    for k in range(n - 1):
        feve[k] = fday[k + 1]
    out = []
    for k, d in enumerate(days):
        m = int(d[5:7])
        out.append({"tom": from_end[k] == 1 or pos[k] <= 3, "pre": pre[k], "fomc": fday[k], "feve": feve[k],
                    "hall": m in (11, 12, 1, 2, 3, 4), "santa": (m == 12 and from_end[k] <= 5) or (m == 1 and pos[k] <= 2)})
    return out


def next_trading_days(start, holidays, count=40):
    """the next weekdays after start that are not market holidays."""
    hol, out, x = set(holidays), [], date.fromisoformat(start)
    while len(out) < count:
        x += timedelta(days=1)
        if x.weekday() < 5 and x.isoformat() not in hol:
            out.append(x.isoformat())
    return out


def calendar_next(last_day, fomc, holidays):
    """what comes next: the next turn-of-month window, pre-holiday day, FOMC day and Santa window."""
    fut = next_trading_days(last_day, holidays, 60)
    seq = [last_day] + fut
    tom = None
    for k in range(len(seq) - 1):
        if seq[k][:7] != seq[k + 1][:7] and k > 0:
            tom = {"start": seq[k], "end": seq[min(len(seq) - 1, k + 3)]}
            break
    pre = None
    for k in range(len(seq) - 1):
        if k > 0 and weekday_gap(seq[k], seq[k + 1]) > 0:
            pre = {"day": seq[k], "closed": next(((date.fromisoformat(seq[k]) + timedelta(days=j)).isoformat()
                                                   for j in range(1, 5) if (date.fromisoformat(seq[k]) + timedelta(days=j)).isoformat() in set(holidays)), None)}
            break
    nf = next((d for d in sorted(fomc) if d > last_day), None)
    return {"tom": tom, "pre_holiday": pre, "fomc": nf}


# ---------------------------------------------------------------------------------------------------------- rolling z
def rolling_z(x, w=RAI_W, mn=RAI_MIN):
    out, buf, s, s2 = [None] * len(x), [], 0.0, 0.0
    h = 0
    for k, v in enumerate(x):
        if not finite(v):
            continue
        buf.append(v)
        s += v
        s2 += v * v
        if len(buf) - h > w:
            o = buf[h]
            h += 1
            s -= o
            s2 -= o * o
        m = len(buf) - h
        if m >= mn:
            mu = s / m
            var = max(0.0, s2 / m - mu * mu)
            out[k] = (v - mu) / math.sqrt(var) if var > 1e-18 else 0.0
    return out


def ust_tr(days, y10):
    """daily total return index of a 10-year Treasury from its yield (carry plus duration times the yield change)."""
    out = [1.0]
    for k in range(1, len(days)):
        a, b = y10(days[k - 1]), y10(days[k])
        out.append(out[-1] * (1 + (a / 100 / 252 - UST_DUR * (b - a) / 100)) if (a is not None and b is not None) else out[-1])
    return out


RAI_PARTS = [("stocks_bonds", "Stocks vs Treasuries"), ("small_large", "Small vs large caps"), ("copper_gold", "Copper vs gold"),
             ("aud_jpy", "Australian dollar vs yen"), ("cyc_def", "Cyclicals vs defensives"), ("credit", "Credit (Baa spread falling)"),
             ("vix", "Low VIX")]


def risk_appetite(days, spy, ust, gspc, rut, hg, gc, xly, xlp, aud, jpy, baa, vix):
    """(rai, parts z dict): see the module note. Inputs are AsOf lookups (spy and ust are lists on days)."""
    n = len(days)

    def lg(a, b):
        return math.log(a / b) if (a and b and a > 0 and b > 0) else None

    def rel(fa, fb):
        out = [None] * n
        for k in range(RAI_L, n):
            a = lg(fa(k), fa(k - RAI_L))
            b = lg(fb(k), fb(k - RAI_L)) if fb else 0.0
            out[k] = a - b if (a is not None and b is not None) else None
        return out
    comp = {
        "stocks_bonds": rel(lambda k: spy[k], lambda k: ust[k]),
        "small_large": rel(lambda k: rut(days[k], 5), lambda k: gspc(days[k], 5)),
        "copper_gold": rel(lambda k: hg(days[k], 5), lambda k: gc(days[k], 5)),
        "aud_jpy": rel(lambda k: (aud(days[k], 7) or 0) * (jpy(days[k], 7) or 0), None),
        "cyc_def": rel(lambda k: xly(days[k], 5), lambda k: xlp(days[k], 5)),
    }
    cr = [None] * n
    for k in range(RAI_L, n):
        a, b = baa(days[k], 7), baa(days[k - RAI_L], 7)
        cr[k] = -(a - b) if (a is not None and b is not None) else None
    comp["credit"] = cr
    comp["vix"] = [(-v if v is not None else None) for v in (vix(d, 7) for d in days)]
    Z = {c: rolling_z(v) for c, v in comp.items()}
    rai = []
    for k in range(n):
        vs = [Z[c][k] for c in Z if Z[c][k] is not None]
        rai.append(sum(vs) / len(vs) if len(vs) >= RAI_NEED else None)
    return rai, Z


# ---------------------------------------------------------------------------------------------------------- valuation
def valuation(rows):
    """monthly: CAPE, 10-year real yield (long rate minus trailing 10-year CPI inflation), excess CAPE yield, the real total
    return index and the 10-year real return forecast an expanding OLS on ECY made with outcomes known at the time."""
    rows = [dict(x) for x in rows if x.get("rp")]
    last = None
    for x in rows:
        if x.get("rd") is None:
            x["rd"] = last
        else:
            last = x["rd"]
    n = len(rows)
    tr = [1.0]
    for i in range(1, n):
        a, b = rows[i - 1], rows[i]
        tr.append(tr[-1] * (b["rp"] + (a["rd"] or 0) / 12) / a["rp"])
    for i, x in enumerate(rows):
        x["tr"] = tr[i]
        x["real10"] = None
        if i >= 120 and x.get("cpi") and rows[i - 120].get("cpi") and x.get("ly") is not None:
            x["real10"] = x["ly"] / 100 - ((x["cpi"] / rows[i - 120]["cpi"]) ** 0.1 - 1)
        x["ecy"] = (1 / x["cape"] - x["real10"]) if (x.get("cape") and x["real10"] is not None) else None

    def fwd(i, h):
        return (rows[i + h]["tr"] / rows[i]["tr"]) ** (12 / h) - 1 if i + h < n else None
    # expanding OLS of the next 10 years' real return on ECY with sums (outcome of month s known at s + 120)
    sx = sy = sxx = sxy = 0.0
    m = 0
    for t in range(n):
        s = t - 120
        if s >= 0 and rows[s]["ecy"] is not None:
            y = fwd(s, 120)
            if y is not None:
                xv = rows[s]["ecy"]
                sx += xv
                sy += y
                sxx += xv * xv
                sxy += xv * y
                m += 1
        rows[t]["f10"] = None
        rows[t]["mean10"] = sy / m if m else None
        if m >= 120 and rows[t]["ecy"] is not None:
            b = (sxy - sx * sy / m) / (sxx - sx * sx / m)
            rows[t]["f10"] = (sy / m - b * sx / m) + b * rows[t]["ecy"]
            rows[t]["beta"] = b
        rows[t]["y10"] = fwd(t, 120)
    return rows


def pct_rank(sorted_vals, v):
    return bisect.bisect_right(sorted_vals, v) / len(sorted_vals) if sorted_vals else None


# ---------------------------------------------------------------------------------------------------------- liquidity
def net_liquidity(walcl, wtregen, rrp):
    """weekly (Wednesday) net liquidity in $ billions: WALCL - WTREGEN (both $ millions) - RRPONTSYD ($ billions)."""
    tg, rp = AsOf(wtregen), AsOf(rrp)
    out = []
    for d, v in sorted(walcl):
        t = tg(d)
        rr = rp(d) or 0.0
        if finite(v) and t is not None:
            out.append((d, v / 1000 - t / 1000 - rr))
    return out


# ---------------------------------------------------------------------------------------------------------- build
def build_timing(days, spy, inp, fomc, holidays, start=START):
    """the market-wide timing file: daily since 1996 on S&P 500 trading days (plus monthly valuation) and today's readings.

    days / spy: SPY trading days and dividend-adjusted closes. inp: dict of point lists (fred:VIXCLS ... , gspc, rut, hg, gc,
    xly, xlp, aud, jpy, skew, shiller rows)."""
    F = {k: AsOf(v) for k, v in inp.items() if isinstance(v, list) and k != "shiller" and v and isinstance(v[0], (list, tuple))}
    get = lambda k: F.get(k) or AsOf([])  # noqa: E731
    n = len(days)
    ust = ust_tr(days, lambda d: get("DGS10")(d, 7))
    rai, Z = risk_appetite(days, spy, ust, get("gspc"), get("rut"), get("hg"), get("gc"), get("xly"), get("xlp"), get("aud"),
                           get("jpy"), get("BAA10Y"), get("VIXCLS"))
    vix, vxv, skw = get("VIXCLS"), get("VXVCLS"), get("skew")
    ratio = []
    printed = min(vix.d[-1], vxv.d[-1]) if vix.d and vxv.d else ""      # FRED has a day's VIX the day after: no reading before it prints
    for d in days:
        a, b = (vix(d, 4), vxv(d, 4)) if d <= printed else (None, None)
        ratio.append(a / b if (a and b and b > 0 and d >= "2007-12-04") else None)
    # SKEW percentile in its own history (expanding, from 1990)
    sk_hist = sorted(v for d, v in zip(skw.d, skw.v) if d < days[0]) if days else []
    sk_pct, sk_lvl, j = [], [], 0
    while j < len(skw.d) and skw.d[j] < (days[0] if days else ""):
        j += 1
    for d in days:
        while j < len(skw.d) and skw.d[j] <= d:
            bisect.insort(sk_hist, skw.v[j])
            j += 1
        v = skw(d, 5) if skw.d and d <= skw.d[-1] else None
        sk_lvl.append(v)
        sk_pct.append(pct_rank(sk_hist, v) if v is not None else None)
    # net liquidity: the Wednesday level is published on Thursday, so it counts from the next trading day
    nl = net_liquidity(inp.get("WALCL") or [], inp.get("WTREGEN") or [], inp.get("RRPONTSYD") or [])
    nl_d = [(date.fromisoformat(d) + timedelta(days=1)).isoformat() for d, _ in nl]
    nl_v = [v for _, v in nl]
    nl_ch = [None] * len(nl)
    for k in range(LIQ_L, len(nl)):
        nl_ch[k] = nl_v[k] - nl_v[k - LIQ_L]
    liq, liq_ch = [], []
    for d in days:
        i = bisect.bisect_right(nl_d, d) - 1
        liq.append(nl_v[i] if i >= 0 and (date.fromisoformat(d) - date.fromisoformat(nl_d[i])).days <= 10 else None)
        liq_ch.append(nl_ch[i] if i >= 0 and (date.fromisoformat(d) - date.fromisoformat(nl_d[i])).days <= 10 else None)
    flags = calendar_flags(days, fomc, holidays)
    keep = [k for k, d in enumerate(days) if d >= start]
    vrows = valuation(inp.get("shiller") or [])
    allv = sorted(x["ecy"] for x in vrows if x.get("ecy") is not None)
    allc = sorted(x["cape"] for x in vrows if x.get("cape"))
    vm = [x for x in vrows if x["m"] >= start[:7]]
    doc = {
        "d": [days[k] for k in keep],
        "vix": [r(vix(days[k], 4), 2) if vix.d and days[k] <= vix.d[-1] else None for k in keep],
        "vix3m": [r(vxv(days[k], 4), 2) if vxv.d and "2007-12-04" <= days[k] <= vxv.d[-1] else None for k in keep],
        "vts": [r(ratio[k], 4) for k in keep],
        "skew": [r(sk_lvl[k], 2) for k in keep],
        "skew_pct": [r(sk_pct[k], 3) for k in keep],
        "rai": [r(rai[k], 3) for k in keep],
        "liq": [r(liq[k] / 1000, 4) if liq[k] is not None else None for k in keep],     # $ trillions
        "liq_ch": [r(liq_ch[k], 1) for k in keep],                                       # $ billions over 4 weeks
        "cal": ["".join(c for c, key in (("t", "tom"), ("p", "pre"), ("f", "fomc"), ("e", "feve")) if flags[k][key]) for k in keep],
        "m": [x["m"] for x in vm],
        "cape": [r(x.get("cape"), 2) for x in vm],
        "ecy": [r(x.get("ecy") * 100, 3) if x.get("ecy") is not None else None for x in vm],
        "real10": [r(x.get("real10") * 100, 3) if x.get("real10") is not None else None for x in vm],
        "f10": [r(x.get("f10") * 100, 2) if x.get("f10") is not None else None for x in vm],
        "y10": [r(x.get("y10") * 100, 2) if x.get("y10") is not None else None for x in vm],
        "fomc": [d for d in sorted(fomc) if d >= "1994"],
    }
    # today
    last = days[-1] if days else ""
    lv = next((x for x in reversed(vrows) if x.get("cape") and x.get("ecy") is not None), None)
    full = None
    if lv:
        pairs = [(x["ecy"], x["y10"]) for x in vrows if x.get("ecy") is not None and x.get("y10") is not None]
        if len(pairs) > 120:
            mx = sum(p[0] for p in pairs) / len(pairs)
            my = sum(p[1] for p in pairs) / len(pairs)
            b = sum((p[0] - mx) * (p[1] - my) for p in pairs) / sum((p[0] - mx) ** 2 for p in pairs)
            full = my - b * mx + b * lv["ecy"]
    li = next((k for k in range(n - 1, -1, -1) if liq[k] is not None), None)
    ri = next((k for k in range(n - 1, -1, -1) if rai[k] is not None), None)
    vi = next((k for k in range(n - 1, -1, -1) if ratio[k] is not None), None)
    si = next((k for k in range(n - 1, -1, -1) if sk_lvl[k] is not None), None)

    def yago(arr, k, lag=252):
        return arr[k - lag] if (k is not None and k - lag >= 0) else None
    now = {
        "as_of": last,
        "vts": {"d": days[vi] if vi is not None else None, "vix": r(vix(days[vi], 4), 2) if vi is not None else None,
                "vix3m": r(vxv(days[vi], 4), 2) if vi is not None else None, "ratio": r(ratio[vi], 3) if vi is not None else None,
                "backwardation": bool(vi is not None and ratio[vi] >= VTS_TH), "year_ago": r(yago(ratio, vi), 3)},
        "skew": {"d": days[si] if si is not None else None, "level": r(sk_lvl[si], 2) if si is not None else None,
                 "pct": r(sk_pct[si], 3) if si is not None else None, "year_ago": r(yago(sk_lvl, si), 2)},
        "rai": {"d": days[ri] if ri is not None else None, "value": r(rai[ri], 2) if ri is not None else None,
                "year_ago": r(yago(rai, ri), 2),
                "parts": [{"id": c, "n": nm, "z": r(Z[c][ri], 2) if ri is not None else None} for c, nm in RAI_PARTS]},
        "val": {"m": lv["m"] if lv else None, "cape": r(lv["cape"], 2) if lv else None,
                "ecy": r(lv["ecy"] * 100, 2) if lv else None, "real10": r(lv["real10"] * 100, 2) if lv else None,
                "f10_real": r(full * 100, 2) if full is not None else None,
                "cape_pct": r(pct_rank(allc, lv["cape"]), 3) if lv else None, "ecy_pct": r(pct_rank(allv, lv["ecy"]), 3) if lv else None,
                "since": vrows[0]["m"] if vrows else None},
        "liq": {"d": nl[-1][0] if nl else None, "level_t": r(nl_v[-1] / 1000, 3) if nl else None,
                "ch4_b": r(nl_ch[-1], 1) if nl else None, "rising": bool(nl and nl_ch[-1] is not None and nl_ch[-1] > 0),
                "year_ago_t": r(nl_v[-53] / 1000, 3) if len(nl) > 53 else None},
        "calendar": dict(calendar_next(last, fomc, holidays), today=flags[-1] if flags else None),
    }
    return doc, now

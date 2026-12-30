"""sharadar_index - the S&P 500 as one company, and how high or low its members stand, from Khalid's private Sharadar bank.

Khalid, 2026-12-30 16:41 UTC: "also add indicators smilar to sp500 shiller pe ratio and sp500 ps ratio and ither important ratios also add
indicators for sp500 total companies profits and other indicators gauging the performance of the comoanies profit wise in the sp500";
16:42 UTC: "Also indicators for stocks above 200 ma and below 200 , stocks at all time.high, stocks at all time lows and any other
important metrics like that".  Shown by jh-chart-spx.js in the chart's S&P 500 drop box.

data/sp500-money.json   one row a week since 1998 (the week's last trading day; the running week's row is today's).  Over the S&P 500
  members OF THAT DAY: the sum of what they earned, sold, paid out in the last four quarters AS FIRST REPORTED AND KNOWN THAT DAY
  (Sharadar ARQ rows from their datekey on; the last annual report where four quarters are missing), and the index's ratios: the sum of
  the members' market values over the same companies' sales, book value, free cash flow, operating earnings.  Companies with two share
  classes count once.  Banks and insurers (sector Financial Services) stay out of the measures that mean nothing for them (free cash
  flow, EBITDA, debt, gross and operating margin): fields ending in x.
  `shiller`: Robert Shiller's monthly file since 1871 (price, 12-month earnings and dividends, his 10-year P/E).
data/sp500-levels.json  one row a trading day since 1998 (LCOLS): members above and below their averages, at all-time closing highs and
  lows, down 20% or more from their 52-week high, up on a year, and the same 200-day share over every US common stock.
  All-time = since the stock's first price.  Prices here start in 1998; for stocks older than that the highest and lowest closes before
  1998 come from Yahoo.  Older stocks that have left the market have no such price, so they are left out of the two all-time counts
  (`kn` = members whose whole history is known).  Splits are undone, dividends are not.
Only sums, ratios and counts leave the private bank: no price, no row, no company's figure."""
from __future__ import annotations

import bisect
import csv
import io
import time
import urllib.request
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta

import sharadar_bank as B
import sharadar_breadth as SB

VERSION = "1.0.0"
MONEY, LEVELS = "data/sp500-money.json", "data/sp500-levels.json"
STATE = "sharadar-bank/index/levels-state.json.gz"
SHILLER = "https://raw.githubusercontent.com/datasets/s-and-p-500/main/data/data.csv"
FLOW = ("revenue", "gp", "opinc", "ebit", "ebitda", "netinccmn", "ncfo", "capex", "fcf", "ncfdiv", "ncfcommon", "intexp")
STOCK = ("equity", "debt", "cashneq")
MCOLS = ["day", "n", "cov", "mv", "ni", "rev", "div", "bb", "eq", "fcfx", "capx", "ebitdax",                       # $ millions
         "pe", "ps", "pb", "pfcfx", "evx", "pemed", "dy", "by",
         "nm", "omx", "gmx", "fcfmx", "roe", "ndx", "icx", "loss", "rec", "recn", "top10"]
LCOLS = ["day", "n", "a200", "n200", "a50", "n50", "a20", "gc", "kn", "ath", "atl", "near", "dn20", "up1y", "n1y", "med",
         "u200", "un200", "unh", "unl", "un1y"]


def _d(s):
    return date.fromisoformat(s[:10])


# ------------------------------------------------------------------------------------------------ the index as one company
def timeline(doc):
    """One company's last four quarters at each day its figures changed: ([day], [record]) in order, nothing from the future."""
    def recs(part):
        out = []
        for cd, r in (doc.get(part) or {}).items():
            dk = ((r or {}).get("datekey") or "")[:10]
            end = ((r or {}).get("reportperiod") or cd)[:10]                        # the real period end: a fiscal year is filed under a rounded one
            if len(dk) == 10 and dk >= end:
                out.append((dk, end, r))
        return sorted(out, key=lambda x: (x[0], x[1]))
    q, y = recs("quarters"), recs("years")
    days, out, best = sorted({x[0] for x in q} | {x[0] for x in y}), [], None
    kd, seen, hq, iq, iy, ny = [], {}, [], 0, 0, None
    for d in days:
        while iq < len(q) and q[iq][0] <= d:
            seen[q[iq][1]] = q[iq][2]
            iq += 1
        while iy < len(y) and y[iy][0] <= d:
            if ny is None or y[iy][1] >= ny[0]:
                ny = (y[iy][1], y[iy][2])
            iy += 1
        cds = sorted(seen, reverse=True)[:4]
        rec = None
        if len(cds) == 4 and (_d(cds[0]) - _d(cds[3])).days <= 290 and (ny is None or (_d(ny[0]) - _d(cds[0])).days <= 45):
            rec = {"cd": cds[0]}
            for f in FLOW:
                v = [seen[c].get(f) for c in cds]
                rec[f] = sum(v) if all(isinstance(x, (int, float)) for x in v) else None
            for f in STOCK:
                rec[f] = seen[cds[0]].get(f)
            hq.append(rec["netinccmn"]) if (not kd or kd[-1] != cds[0]) and rec["netinccmn"] is not None else None
        elif ny is not None:
            rec = {"cd": ny[0]}
            rec.update({f: ny[1].get(f) for f in FLOW + STOCK})
            rec["annual"] = 1
        if rec is None:
            continue
        prev = best if best is not None else None
        rec["rec"] = None
        if "annual" not in rec and rec["netinccmn"] is not None and len(hq) >= 12:
            rec["rec"] = rec["netinccmn"] > 0 and rec["netinccmn"] >= max(hq)
        if prev is not None and prev["cd"] > rec["cd"]:
            continue
        best = rec
        kd.append(rec["cd"])
        out.append((d, rec))
    return [x[0] for x in out], [x[1] for x in out]


def money_row(day, members, tl, mv, fin):
    """tl {ticker: timeline}, mv {ticker: market value in $ millions that day}, fin = tickers of banks and insurers."""
    got, seen = [], set()
    for t in sorted(members):
        a, m = tl.get(t), mv.get(t)
        if not a or not isinstance(m, (int, float)) or m <= 0:
            continue
        i = bisect.bisect_right(a[0], day) - 1
        if i < 0:
            continue
        r = a[1][i]
        if (_d(day) - _d(r["cd"])).days > (460 if "annual" in r else 250) or r["netinccmn"] is None or not r["revenue"]:
            continue
        k = (r["cd"], r["revenue"], r["netinccmn"])                                   # two share classes of one company
        if k in seen:
            continue
        seen.add(k)
        got.append((m, r, t in fin))
    n = len(members)
    if not got:
        return [day, n] + [None] * (len(MCOLS) - 2)

    def tot(f, x=False, sign=1):
        v = [sign * r[f] for m, r, b in got if isinstance(r[f], (int, float)) and not (x and b)]
        return sum(v) / 1e6 if v else None

    def ratio(top, low, x=False, floor=0.0):
        """sum of top over sum of low, over the companies that have both"""
        a = b = 0.0
        for m, r, k in got:
            if x and k:
                continue
            p, q = top(m, r), low(m, r)
            if p is None or q is None:
                continue
            a += p
            b += q
        return a / b if b > floor else None
    f = lambda name, s=1: (lambda m, r: s * r[name] / 1e6 if isinstance(r[name], (int, float)) else None)  # noqa: E731
    val = lambda m, r: m  # noqa: E731
    nd = lambda m, r: (r["debt"] - (r["cashneq"] or 0)) / 1e6 if isinstance(r["debt"], (int, float)) else None  # noqa: E731
    ev = lambda m, r: None if nd(m, r) is None else m + nd(m, r)  # noqa: E731
    pct = lambda v, k=100: None if v is None else v * k  # noqa: E731
    ey = sorted(r["netinccmn"] / 1e6 / m for m, r, b in got)
    mid = ey[len(ey) // 2] if len(ey) % 2 else (ey[len(ey) // 2 - 1] + ey[len(ey) // 2]) / 2
    ni = sorted((r["netinccmn"] / 1e6 for m, r, b in got), reverse=True)
    known = [r["rec"] for m, r, b in got if r["rec"] is not None]
    v = {"n": n, "cov": len(got), "mv": sum(m for m, _, _ in got), "ni": sum(ni), "rev": tot("revenue"), "div": tot("ncfdiv", sign=-1),
         "bb": tot("ncfcommon", sign=-1), "eq": tot("equity"), "fcfx": tot("fcf", True), "capx": tot("capex", True, -1), "ebitdax": tot("ebitda", True),
         "pe": ratio(val, f("netinccmn")), "ps": ratio(val, f("revenue")), "pb": ratio(val, f("equity")), "pfcfx": ratio(val, f("fcf"), True),
         "evx": ratio(ev, f("ebitda"), True), "pemed": 1 / mid if mid > 0 else None, "dy": pct(ratio(f("ncfdiv", -1), val)), "by": pct(ratio(f("ncfcommon", -1), val)),
         "nm": pct(ratio(f("netinccmn"), f("revenue"))), "omx": pct(ratio(f("opinc"), f("revenue"), True)), "gmx": pct(ratio(f("gp"), f("revenue"), True)),
         "fcfmx": pct(ratio(f("fcf"), f("revenue"), True)), "roe": pct(ratio(f("netinccmn"), f("equity"))), "ndx": ratio(nd, f("ebitda"), True), "icx": ratio(f("ebit"), f("intexp"), True),
         "loss": sum(1 for x in ni if x < 0), "rec": sum(1 for x in known if x), "recn": len(known), "top10": pct(sum(ni[:10]) / sum(ni)) if sum(ni) > 0 else None}
    r = lambda x: None if x is None else (x if isinstance(x, int) else round(x, 0 if abs(x) >= 1e4 else 4))  # noqa: E731
    return [day] + [r(v[c]) for c in MCOLS[1:]]


def shiller(text):
    """[[YYYY-MM, price, 12-month earnings, 12-month dividend, ten-year P/E]] - blanks stay blank"""
    out = []
    for r in csv.DictReader(io.StringIO(text or "")):
        k = (r.get("Date") or "")[:7]
        if len(k) == 7 and B.num(r.get("SP500")):
            out.append([k, B.num(r.get("SP500")), B.num(r.get("Earnings")), B.num(r.get("Dividend")), B.num(r.get("PE10")) or None])
    return out


def read_shiller(old=None):
    try:
        req = urllib.request.Request(SHILLER, headers={"User-Agent": "Mozilla/5.0", "Accept": "*/*"})
        rows = shiller(urllib.request.urlopen(req, timeout=40).read().decode("utf-8", "replace"))
        if len(rows) >= max(1800, len(old or [])):
            return rows
    except Exception:  # noqa: BLE001
        pass
    return old or []


def tickers(s3):
    doc = B.get_json(s3, "sharadar-bank/tickers.json.gz", {}) or {}
    ix = {c: i for i, c in enumerate(doc.get("columns") or [])}
    out = {}
    for r in doc.get("rows") or []:
        if r[ix["table"]] == "SEP" and r[ix["ticker"]]:
            out[r[ix["ticker"]]] = {"fin": r[ix["sector"]] == "Financial Services", "first": (r[ix["firstpricedate"]] or "")[:10],
                                    "dead": str(r[ix["isdelisted"]]).upper() == "Y", "common": "Common Stock" in (r[ix["category"]] or "") and "Domestic" in (r[ix["category"]] or "")}
    return out


def week_ends(days):
    """the last trading day of each week; the running week's last day so far"""
    out = {}
    for d in sorted(days):
        y, w, _ = _d(d).isocalendar()
        out[(y, w)] = d
    return sorted(out.values())


def daily_days(s3, first):
    keys = []
    for y in range(int(first[:4]), time.gmtime().tm_year + 1):
        tok = None
        while True:
            kw = {"Bucket": B.BUCKET, "Prefix": "sharadar-bank/daily/d/%d/" % y}
            if tok:
                kw["ContinuationToken"] = tok
            p = s3.list_objects_v2(**kw)
            keys += [o["Key"] for o in p.get("Contents") or []]
            if not p.get("IsTruncated"):
                break
            tok = p.get("NextContinuationToken")
    return sorted(k.rsplit("/", 1)[1][:10] for k in keys if k.endswith(".json.gz"))


def steady(series, day):
    """One company's market value on a day, unless the vendor's share count slipped: a value over two and a half times the middle of the
    half year around it, for a company that is over 1% of the index, is replaced by that middle (one such, spring 2004)."""
    i = bisect.bisect_left(series, (day,))
    m = series[i][1]
    near = sorted(x for _, x in series[max(0, i - 13):i + 14])
    mid = near[len(near) // 2]
    return (m, mid) if m > 2.5 * mid and len(near) >= 8 else (m, None)


def money(s3, from_scratch=False, get=read_shiller):
    """Adds the weeks after the last finished one (all of them from scratch) and writes the document. Returns counts only."""
    old = B.get_json(s3, MONEY, {}) or {}
    rows = [] if from_scratch else [r for r in old.get("rows") or [] if r]
    if not rows and not from_scratch:
        return {"added": 0, "note": "waiting for the history to be put in place"}
    keep = rows[:-2]                                                # the last two weeks again: late filers, the running week
    last = keep[-1][0] if keep else "1997-12-01"
    ends = week_ends(daily_days(s3, "%d" % (int(last[:4]) - 1)))
    want = [d for d in ends if d > last]
    before = [d for d in ends if d <= last][-13:]                              # only to know what each company was worth until then
    sp = B.get_json(s3, "sharadar-bank/sp500.json", {}) or {}
    mem, tk = SB.members_by_day(sp, want), tickers(s3)
    names = sorted(set().union(*mem.values())) if mem else []
    with ThreadPoolExecutor(24) as ex:
        tl = dict(zip(names, ex.map(lambda t: timeline(B.get_json(s3, "sharadar-bank/sf1/t/%s.json.gz" % t.replace("/", "_"), {}) or {}), names)))
    i, fin = B.DAILY_COLS.index("marketcap"), {t for t in names if (tk.get(t) or {}).get("fin")}

    def values(d):
        doc = B.get_json(s3, B.day_key("daily", d), {}) or {}
        return {t: doc[t][i] for t in names if t in doc and isinstance(doc[t][i], (int, float))}
    with ThreadPoolExecutor(12) as ex:
        mv = dict(zip(before + want, ex.map(values, before + want)))
    series, fixed = {}, 0
    for d in before + want:
        for t, m in mv[d].items():
            series.setdefault(t, []).append((d, m))
    new = []
    for d in want:
        total = sum(mv[d].get(t, 0) for t in mem[d])
        for t in mem[d]:
            if mv[d].get(t, 0) > 0.01 * total:
                m, mid = steady(series[t], d)
                if mid is not None:
                    mv[d][t] = mid
                    fixed += 1
        row = money_row(d, mem[d], tl, mv[d], fin)
        if row[2]:
            new.append(row)
    out = keep + new
    sh = get(old.get("shiller"))
    B.put_json(s3, MONEY, {"engine": "justhodl-sharadar-bank", "module": "sharadar_index", "version": VERSION, "as_of": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                           "note": "JustHodl's sums and ratios over the S&P 500 members of each day, from reports as first filed (Sharadar, personal use). Money in $ millions, last four quarters. Fields ending in x leave out banks and insurers. shiller = [month, price, 12-month earnings, 12-month dividend, ten-year P/E].",
                           "cols": MCOLS, "first": out[0][0] if out else None, "last": out[-1][0] if out else None, "rows": out, "shiller": sh}, public=True)
    return {"weeks": len(out), "added": len(new), "last": out[-1][0] if out else None, "covered_last": out[-1][2] if out else 0, "values_mended": fixed, "shiller": len(sh)}


# ------------------------------------------------------------------------------------------------ how high or low the members stand
def slim(doc):
    """{ticker: [close adjusted for all, close adjusted for splits, close as traded]}"""
    return {t: (v[5], v[3], v[6]) for t, v in (doc or {}).items() if isinstance(v[5], (int, float)) and v[5] > 0}


def levels(day_docs, members, state, common, splits, start=None, first=None):
    """day_docs: [(day, slim)] in order. state {ticker: [highest, lowest close as traded, in today's shares; split factor; 1 = whole
    history known]}; first {ticker: day of its first price}. State is changed in place for days from `start` on. Returns one row a day from `start` on (LCOLS)."""
    H, S, rows = {}, {}, []
    for d, doc in day_docs:
        live, c, falls = start is None or d >= start, dict.fromkeys(LCOLS[1:], 0), []
        m = members.get(d) or frozenset()
        for t, (ca, cl, un) in (doc or {}).items():
            inm, us = t in m, t in common
            if not (inm or us or t in H or t in state):
                continue
            q = H.get(t)
            if q is None:
                q, S[t] = H.setdefault(t, deque(maxlen=252)), [0.0, 0.0, 0.0]
            s, k = S[t], len(q)
            hi = lo = None
            if live and k >= 251:
                hi, lo = max(q), min(q)
            for j, w in ((0, 20), (1, 50), (2, 200)):
                if k >= w:
                    s[j] -= q[-w]
                s[j] += ca
            ago = q[0] if k == 252 else None
            q.append(ca)
            k += 1
            if not live:
                continue
            if us:
                if k >= 200:
                    c["un200"] += 1
                    c["u200"] += ca > s[2] / 200
                if hi is not None:
                    c["un1y"] += 1
                    c["unh"] += ca > hi
                    c["unl"] += ca < lo
            if isinstance(un, (int, float)) and un > 0 and isinstance(cl, (int, float)) and cl > 0:
                f, z = cl / un, state.get(t)
                if z is None:
                    old = (first or {}).get(t) or d                                 # a renamed stock comes back under a new name: its past isn't here
                    z = state[t] = [un, un, f, int((_d(d) - _d(old)).days <= 10)]
                    new_hi = new_lo = False                                  # its first day: no record to beat
                else:
                    r = f / z[2] if z[2] else 1.0
                    if abs(r - 1) < 0.004:
                        r = splits.get((d, t)) or 1.0
                    z[0], z[1], z[2] = z[0] / r, z[1] / r, f
                    new_hi, new_lo = un > z[0] * 1.000001, un < z[1] * 0.999999
                    z[0], z[1] = max(z[0], un), min(z[1], un)
                if inm and z[3]:
                    c["kn"] += 1
                    c["ath"] += new_hi
                    c["atl"] += new_lo
                    c["near"] += un >= 0.95 * z[0]
            if not inm:
                continue
            c["n"] += 1
            if k >= 20:
                c["a20"] += ca > s[0] / 20
            if k >= 50:
                c["n50"] += 1
                c["a50"] += ca > s[1] / 50
            if k >= 200:
                c["n200"] += 1
                c["a200"] += ca > s[2] / 200
                c["gc"] += s[1] / 50 > s[2] / 200
            if hi is not None:
                fall = ca / max(hi, ca) - 1
                falls.append(fall)
                c["dn20"] += fall <= -0.2
                if ago:
                    c["n1y"] += 1
                    c["up1y"] += ca > ago
        if live and c["n"]:
            falls.sort()
            c["med"] = round(falls[len(falls) // 2] * 100, 2) if falls else None
            rows.append([d] + [c[x] for x in LCOLS[1:]])
    return rows


def split_map(s3):
    """{(day, ticker): new shares for one old share}"""
    a = B.get_json(s3, "sharadar-bank/actions.json.gz", {}) or {}
    return {(r[0], r[2]): float(r[4]) for r in a.get("rows") or [] if r[1] == "split" and isinstance(r[4], (int, float)) and r[4] > 0}


def write_levels(s3, rows, state):
    B.put_json(s3, STATE, {"last": rows[-1][0], "t": state})
    B.put_json(s3, LEVELS, {"engine": "justhodl-sharadar-bank", "module": "sharadar_index", "version": VERSION, "as_of": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                            "note": "JustHodl's counts over the S&P 500 members of each day, from Khalid's Sharadar history (personal use). kn = members whose whole price history is known; ath, atl, near are counted among them. Fields starting with u count every US common stock.",
                            "cols": LCOLS, "first": rows[0][0], "last": rows[-1][0], "rows": rows}, public=True)


def refresh_levels(s3, budget_s=240):
    t0, old, st = time.time(), B.get_json(s3, LEVELS, {}) or {}, B.get_json(s3, STATE, {}) or {}
    rows = old.get("rows") or []
    if not rows or not st.get("t") or st.get("last") != rows[-1][0]:
        return {"added": 0, "note": "waiting for the history to be put in place"}
    last = rows[-1][0]
    days = SB.bank_days(s3, "%d" % (int(last[:4]) - 2))
    new = [d for d, _ in days if d > last]
    if not new:
        return {"added": 0, "last": last}
    names = [d for d, _ in days]
    window = days[max(0, names.index(new[0]) - SB.LOOKBACK):]
    mem = SB.members_by_day(B.get_json(s3, "sharadar-bank/sp500.json", {}) or {}, [d for d, _ in window])
    tk = tickers(s3)
    common = {t for t, x in tk.items() if x["common"]}
    with ThreadPoolExecutor(12) as ex:
        docs = list(ex.map(lambda dk: slim(SB._load(s3, dk[1])), window))
    if time.time() - t0 > budget_s or any(not x for x in docs[-len(new):]):
        return {"added": 0, "last": last, "note": "a day could not be read in time, next run"}
    got = levels([(d, x) for (d, _), x in zip(window, docs)], mem, st["t"], common, split_map(s3), start=new[0], first={t: x["first"] for t, x in tk.items()})
    if not got:
        return {"added": 0, "last": last}
    write_levels(s3, rows + got, st["t"])
    return {"added": len(got), "last": got[-1][0]}

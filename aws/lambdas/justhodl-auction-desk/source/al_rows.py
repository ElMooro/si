"""al_rows - every Treasury auction since October 1979 on one footing.

One short row an auction: what was sold, the bids per dollar, where it cleared against the market and against the middle bid,
and who took it. Treasury's file changed its habits over 47 years, so three figures need care:

  cover   bids per dollar sold to the public. Published since November 1999. Before that it is worked out: the file's totals
          hold the Fed's and foreign central banks' own add-ons, which bid and win in full, so they come off both sides:
          (bid - (awarded - offered)) / offered. On the 291 note and bond sales of 1994-2008 where both exist the two agree
          to 0.01. Bills counted those add-ons another way until 2001, so a bill's cover is used only where Treasury
          published it (from October 1999).
  gap     the yield paid minus the market's yield for that maturity at the close before the sale, in hundredths of a point.
          It holds a day's market move too: it is not the dealers' own "tail", which needs a quote nobody publishes free.
  spread  the highest yield accepted minus the middle one. Wide = the last bids were far from the crowd.

Pure functions, no network."""
import bisect
import math
import re
from datetime import date

COUPON = (2, 3, 4, 5, 7, 10, 15, 20, 30)
TENOR = {"4-Week": "1M", "6-Week": "1M", "8-Week": "2M", "13-Week": "3M", "17-Week": "4M", "26-Week": "6M", "52-Week": "1Y",
         "2-Year": "2Y", "3-Year": "3Y", "4-Year": None, "5-Year": "5Y", "7-Year": "7Y", "10-Year": "10Y", "15-Year": None, "20-Year": "20Y", "30-Year": "30Y"}
REAL = {"5-Year": "5Y", "10-Year": "10Y", "20-Year": "20Y", "30-Year": "30Y"}
BILLS = {"4-Week": 28, "6-Week": 42, "8-Week": 56, "13-Week": 91, "17-Week": 119, "26-Week": 182, "52-Week": 364}
ORDER = ["4-Week", "6-Week", "8-Week", "13-Week", "17-Week", "26-Week", "52-Week", "2-Year", "3-Year", "4-Year", "5-Year", "7-Year", "10-Year", "15-Year", "20-Year", "30-Year"]
KINDS = {"BILL": "B", "NOMINAL_COUPON": "C", "TIPS": "T", "FRN": "F"}
SMALL = 1e9                                                      # test-size reopenings sell a few million to dealers alone


def num(v):
    try:
        x = float(v)
        return x if math.isfinite(x) else None
    except (TypeError, ValueError):
        return None


def rnd(v, n=2):
    return None if v is None else round(v, n) + 0.0


def years(term):
    """'9-Year 10-Month' -> 9.83"""
    m = re.match(r"(?:(\d+)-Year)?\s*(?:(\d+)-Month)?$", str(term or "").strip())
    return (int(m.group(1) or 0) + int(m.group(2) or 0) / 12.0) if m and (m.group(1) or m.group(2)) else None


def bucket(r):
    """the maturity an auction belongs to. Bills by the days they run; notes and bonds by the term on the day, and an odd term
    (9 years 10 months) by the term it was first sold with. A new five-year note sometimes tops up an old seven-year one: it is
    a five-year sale."""
    kind = r.get("instrument_kind")
    if kind == "BILL":
        t = str(r.get("term") or "")
        if t in BILLS:
            return t
        try:
            n = (date.fromisoformat(r["maturity_date"]) - date.fromisoformat(r["issue_date"])).days
        except (KeyError, TypeError, ValueError):
            return "Other"
        return next((k for k, d in BILLS.items() if d >= 42 and abs(n - d) <= 1), "Other")
    t = years(r.get("term"))
    y = t if t in COUPON else years(r.get("original_term")) or t
    if y is None:
        return "Other"
    b = min(COUPON, key=lambda q: abs(q - y))
    return "%d-Year" % b if abs(b - y) <= 0.75 else "Other"


class Curve:
    """yields by maturity and day; asked for the last close before a day, never the day itself"""

    def __init__(self, rows):
        self.v, self.d = {}, {}
        for day in sorted(rows):
            for k, x in rows[day].items():
                x = num(x)
                if x is not None:
                    self.v.setdefault(k, []).append(x)
                    self.d.setdefault(k, []).append(day)

    def at(self, k, day, step=0, stale=7):
        """the close `step` readings away from the last one before `day` (0 = the close before, 1 = the day's own close)"""
        ds = self.d.get(k)
        if not ds:
            return None
        i = bisect.bisect_left(ds, day) - 1
        if i < 0 or (date.fromisoformat(day) - date.fromisoformat(ds[i])).days > stale:
            return None
        j = i + step
        if not 0 <= j < len(ds) or (step == 1 and ds[j] != day):
            return None
        return self.v[k][j]


def cover(r, kind):
    b = num(r.get("btc"))
    if b:
        return b, "p"
    t, a, o = num(r.get("total_tendered")), num(r.get("total_accepted")), num(r.get("offering"))
    if not (t and a and o) or a > 3 * o or t < a:
        return None, None
    if kind == "B":
        return None, None
    return (t - max(0.0, a - o)) / o, "w"


def row(r, par, real):
    """canonical record of the desk -> the short row, or None when it is no ordinary result"""
    kind = KINDS.get(r.get("instrument_kind"))
    day, a, o = r.get("auction_date"), num(r.get("total_accepted")), num(r.get("offering"))
    if not kind or not day or not a or (kind != "B" and a < SMALL):
        return None
    b = bucket(r)
    cov, basis = cover(r, kind)
    hy, med, low = num(r.get("high_yield")), num(r.get("median_yield")), num(r.get("low_yield"))
    margin = num(r.get("high_discount_margin"))
    if kind == "F":
        hy = margin if margin is not None else hy
    q = {"d": day, "k": kind, "b": b, "term": r.get("term"), "cusip": r.get("cusip"), "re": 1 if r.get("reopening") else 0,
         "bn": rnd((o or a) / 1e9, 2), "add": rnd(max(0.0, a - o) / 1e9, 2) if o else None, "cov": rnd(cov, 2), "basis": basis,
         "y": rnd(hy, 4), "mat": r.get("maturity_date"), "issue": r.get("issue_date")}
    if kind == "B":
        h, m = num(r.get("high_discount_rate")), num(r.get("median_discount_rate"))
        spread = h - m if h is not None and m is not None and h >= m else None
    else:
        spread = hy - med if hy is not None and med is not None and hy >= med else None
    q["spr"] = rnd(100 * spread, 1) if spread is not None and spread < 3 else None
    curve, ten = (real, REAL.get(b)) if kind == "T" else (par, TENOR.get(b) if kind in "BC" else None)
    if ten and curve and hy is not None:
        p0 = curve.at(ten, day)
        p5, p1 = curve.at(ten, day, -5), curve.at(ten, day, 1)
        g = 100 * (hy - p0) if p0 is not None else None
        q["gap"] = rnd(g, 1) if g is not None and abs(g) < 150 else None
        q["pre"] = rnd(100 * (p0 - p5), 1) if p0 is not None and p5 is not None else None
        q["move"] = rnd(100 * (p1 - p0), 1) if p0 is not None and p1 is not None else None
    pd, di, ind = num(r.get("pd")), num(r.get("direct")), num(r.get("indirect"))
    if pd is not None and ind is not None and pd + (di or 0) + ind > 0:
        s = pd + (di or 0) + ind
        q["pd"], q["dir"], q["ind"] = rnd(100 * pd / s, 1), rnd(100 * (di or 0) / s, 1), rnd(100 * ind / s, 1)
        t = num(r.get("pd_tendered"))
        q["hit"] = rnd(100 * pd / t, 1) if t else None
    al = num(r.get("allocation_pct"))
    q["al"] = rnd(al, 1) if al is not None and 0 < al <= 100 else None
    return {k: v for k, v in q.items() if v is not None}


def rows(records, par_rows, real_rows=None):
    par, real = Curve(par_rows or {}), Curve(real_rows or {})
    out = {}
    for r in records:
        q = row(r, par, real)
        if q:
            out[(q["d"], q.get("cusip"))] = q
    return sorted(out.values(), key=lambda q: (q["d"], ORDER.index(q["b"]) if q["b"] in ORDER else 99, q["k"]))

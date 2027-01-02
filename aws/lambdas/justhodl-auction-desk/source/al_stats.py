"""al_stats - auctions beside market tops, crashes and money squeezes, and an honest test of whether they said anything first.

Every date comes from a rule, so nobody picks the cases that fit:
  top      a record close of the S&P 500 that was followed by a fall of 10% or more before the next record
  shock    the first day the S&P 500 stands 10% or more under its best close of the last ten sessions, with no such day in the
           quarter before: the fast falls people call black swans
  money    the Chicago Fed's National Financial Conditions Index, weekly since 1971. Zero is its own average: below zero money
           is easier to get than usual (ample liquidity), above zero it is scarcer. At a top it is the mean of the four weeks
           before; a shock counts as "money dried up" when the index stood above zero in any of the eight weeks from its start.

Every auction is measured against the last twelve of the same maturity, so 1987 and today can stand side by side."""
import bisect
import math
import random
from datetime import date, timedelta

from market_events import MON, Money, events, month_name, shocks, tops  # noqa: F401 - the shared dates (aws/shared)

LOOK, LEAST = 12, 8
BEFORE, AFTER = 90, 60
SIGN = {"cov": 1, "gap": -1, "spr": -1, "pd": -1, "ind": 1}
MAIN = ("cov", "gap", "spr")
MEASURES = (("s", "Demand score"), ("cov", "Bids per dollar"), ("gap", "Price paid against the market"), ("spr", "Bids close together"), ("pd", "Little left with dealers"), ("ind", "Outside buyers"))
ERAS = (("1981 to 1995", "1981-06-01", "1996-01-01"), ("1996 to 2010", "1996-01-01", "2011-01-01"), ("2011 to today", "2011-01-01", "9999"))


def r(x, n=2):
    return None if x is None or not math.isfinite(x) else round(x, n) + 0.0


def mean(v):
    return sum(v) / len(v) if v else None


def sd(v):
    m = mean(v)
    return math.sqrt(sum((x - m) ** 2 for x in v) / len(v)) if len(v) > 1 else None


def add(day, n):
    return (date.fromisoformat(day) + timedelta(days=n)).isoformat()


def gap_days(a, b):
    return (date.fromisoformat(b) - date.fromisoformat(a)).days


# ---------------------------------------------------------------- one auction against its last twelve
def one_price(q):
    """True when every winner paid the same price: 2- and 5-year notes from September 1992, inflation-linked notes always, the rest
    from November 2 1998. Before, each winner paid their own bid and bid closer to the crowd, so how far apart bids lie can't be
    compared across the change (checked against Treasury's own auction_format on every sale since 1979)"""
    return q["d"] >= "1998-11-02" or q["k"] == "T" or (q["b"] in ("2-Year", "5-Year") and q["d"] >= "1992-09-01")


def score(rows):
    """adds z (each figure against the last twelve of that maturity, + always means stronger demand), u (their average) and s
    (the mean of the bids, price and closeness readings; the bids reading is required and one other)"""
    hist = {}
    for q in rows:
        h = hist.setdefault((q["k"], q["b"]), [])
        z, u = {}, {}
        if q["b"] != "Other":
            prior = [p for p in h[-20:] if p["d"] < q["d"] and gap_days(p["d"], q["d"]) <= 1100 * (3 if q["k"] != "B" else 1)]
            for k, sign in SIGN.items():
                if k not in q:
                    continue
                v = [p[k] for p in prior if k in p and (k != "spr" or one_price(p) == one_price(q))][-LOOK:]
                if len(v) < LEAST:
                    continue
                m, s = mean(v), sd(v)
                u[k] = r(m, 2)
                if s and s > 1e-9:
                    z[k] = r(max(-3.0, min(3.0, sign * (q[k] - m) / s)), 2)
        q["z"], q["u"] = z, u
        have = [z[k] for k in MAIN if k in z]
        if "cov" in z and len(have) >= 2:
            q["s"] = r(mean(have), 2)
        h.append(q)
    return rows


class Line:
    """a measure over a set of auctions, asked for its mean in any window"""

    def __init__(self, rows, key):
        v = [(q["d"], q["s"] if key == "s" else q["z"][key]) for q in rows if (key == "s" and "s" in q) or (key != "s" and key in q["z"])]
        self.d = [a for a, _ in v]
        self.c = [0.0]
        for _, x in v:
            self.c.append(self.c[-1] + x)

    def mean(self, a, b, least=3):
        """mean of the auctions with a <= day < b"""
        i, j = bisect.bisect_left(self.d, a), bisect.bisect_left(self.d, b)
        return (self.c[j] - self.c[i]) / (j - i) if j - i >= least else None

    def n(self, a, b):
        return bisect.bisect_left(self.d, b) - bisect.bisect_left(self.d, a)


# ---------------------------------------------------------------- how auctions looked around them
def around(ev, L, today):
    d = ev["d"]
    out = {}
    for w, a, b in (("before", add(d, -BEFORE), d), ("after", d, add(d, AFTER))):
        out[w] = {k: r(l.mean(a, b, 2 if w == "after" else 3), 2) for k, l in L.items()}
        out[w]["n"] = L["cov"].n(a, b)
    out["done"] = add(d, AFTER) <= today
    return out


def usual(L, today, first):
    """the same windows taken at every week of the record: what "nothing special" looks like"""
    weeks, d = [], first
    while add(d, AFTER) <= today:
        weeks.append(d)
        d = add(d, 7)
    out = {}
    for w, a, b in (("before", -BEFORE, 0), ("after", 0, AFTER)):
        for k, l in L.items():
            v = [l.mean(add(d, a), add(d, b), 3) for d in weeks]
            out[(w, k)] = [x for x in v if x is not None]
            out[(w, k, "all")] = v
    return out


def luck(vals, pool, draws=4000, seed=7):
    """share of random picks of as many weeks whose mean lies as far out as these events (both sides counted)"""
    if len(vals) < 3 or len(pool) < 200:
        return None
    rnd, m, c = random.Random(seed), mean(vals), mean(pool)
    far = abs(m - c)
    hit = sum(abs(mean([pool[rnd.randrange(len(pool))] for _ in vals]) - c) >= far for _ in range(draws))
    return hit / draws


def groups(evs, base, side):
    """per group of events, window and measure: mean, what is usual, how likely by luck"""
    out = []
    for g in ("top_ample", "top_tight", "shock_tight", "shock_easy"):
        E = [e for e in evs if e["group"] == g]
        for w in ("before", "after"):
            for k, _ in MEASURES:
                v = [e[side][w][k] for e in E if e[side][w].get(k) is not None and (w == "before" or e[side]["done"])]
                pool = base.get((w, k)) or []
                if not v or not pool:
                    continue
                p = luck(v, pool)
                s = sorted(pool)
                out.append({"g": g, "w": w, "k": k, "n": len(v), "mean": r(mean(v)), "lo": r(min(v)), "hi": r(max(v)), "usual": r(mean(pool)),
                            "band": [r(s[int(0.1 * len(s))]), r(s[int(0.9 * len(s))])], "luck": r(p, 4) if p is not None else None, "below": sum(x < mean(pool) for x in v)})
    return out


def path(l, d, a=-180, b=120, step=6, span=45):
    """the measure's mean over the last `span` days, every `step` days around a date"""
    out = []
    for x in range(a, b + 1, step):
        t = add(d, x)
        out.append(r(l.mean(add(t, -span), add(t, 1), 2), 2))
    return out


# ---------------------------------------------------------------- did it say anything first?
def nw(x, y, lags):
    """slope's t with overlapping months allowed for (Newey and West)"""
    n, mx, my = len(x), mean(x), mean(y)
    sx = sum((a - mx) ** 2 for a in x)
    if n < 40 or sx <= 0:
        return None
    b = sum((a - mx) * (c - my) for a, c in zip(x, y)) / sx
    e = [(c - my - b * (a - mx)) * (a - mx) for a, c in zip(x, y)]
    v = sum(q * q for q in e)
    for l in range(1, lags + 1):
        v += 2 * (1 - l / (lags + 1)) * sum(e[i] * e[i - l] for i in range(l, n))
    return b * sx / math.sqrt(v) if v > 0 else None


def foretell(L, px, first="1981-06-01", span=90):
    """on the first of every month: the mean reading of the last quarter's auctions against what the S&P 500 did next"""
    days, close = [a for a, _ in px], [b for _, b in px]
    y, m, rows = int(first[:4]), int(first[5:7]), []
    while True:
        d = "%d-%02d-01" % (y, m)
        if d > days[-1]:
            break
        i = bisect.bisect_left(days, d) - 1
        q = {"d": d}
        for n, h in (("m3", 91), ("m6", 182), ("m12", 365)):
            e = add(d, h)
            if e <= days[-1]:
                j = bisect.bisect_right(days, e) - 1
                q[n] = close[j] / close[i] - 1
                q["w" + n] = min(close[i:j + 1]) / close[i] - 1
        for k, l in L.items():
            q[k] = l.mean(add(d, -span), d, 3)
        rows.append(q)
        m += 1
        if m > 12:
            y, m = y + 1, 1
    out = []
    for k in L:
        rec = {"k": k, "eras": []}
        for name, a, b in ERAS:
            v = [q for q in rows if a <= q["d"] < b and q.get(k) is not None]
            e = {"era": name}
            for h, lag in (("m3", 2), ("m6", 5), ("m12", 11)):
                w = [q for q in v if h in q]
                e["n"] = max(e.get("n", 0), len(w))
                e["t_" + h] = r(nw([q[k] for q in w], [q[h] for q in w], lag), 1) if len(w) >= 40 else None
            w = [q for q in v if "wm6" in q]
            e["t_fall"] = r(nw([q[k] for q in w], [q["wm6"] for q in w], 5), 1) if len(w) >= 40 else None
            rec["eras"].append(e)
        v = [q for q in rows if q.get(k) is not None and "m6" in q]
        cut = sorted(q[k] for q in v)
        if len(cut) >= 60:
            lo, hi = cut[len(cut) // 5], cut[4 * len(cut) // 5]
            rec["cuts"] = [r(lo), r(hi)]
            for n, w in (("weak", [q for q in v if q[k] <= lo]), ("all", v), ("strong", [q for q in v if q[k] >= hi])):
                rec[n] = {"n": len(w), "m6": r(100 * mean([q["m6"] for q in w]), 1), "up": r(100 * mean([1.0 if q["m6"] > 0 else 0.0 for q in w]), 0),
                          "fell10": r(100 * mean([1.0 if q["wm6"] <= -0.10 else 0.0 for q in w]), 0)}
        for h in ("t_m3", "t_m6", "t_m12", "t_fall"):
            ts = [e[h] for e in rec["eras"] if e[h] is not None]
            if len(ts) >= 2 and (all(t >= 2 for t in ts) or all(t <= -2 for t in ts)):
                rec.setdefault("held", []).append(h)
        out.append(rec)
    return out, rows


def switch(l, px, cash, span=90, learn=24, dividend=0.018, cost=0.0006):
    """the reading as a rule: each month hold the S&P 500 when the last quarter's reading is at or above the middle of all
    readings known by then, else 3-month bills. cash: [(day, yearly rate in %)]. Dividends are taken as 1.8% a year"""
    days, close, cd, cv = [a for a, _ in px], [b for _, b in px], [a for a, _ in cash], [b for _, b in cash]
    d, m, known, pos = "%s-01" % l.d[0][:7], 0, [], []
    y, m = int(d[:4]), int(d[5:7])
    while d <= days[-1]:
        x = l.mean(add(d, -span), d, 3)
        if x is not None:
            pos.append((d, x >= sorted(known)[len(known) // 2] if len(known) >= learn else None))
            known.append(x)
        m += 1
        if m > 12:
            y, m = y + 1, 1
        d = "%d-%02d-01" % (y, m)
    out = []
    for name, a, b in (("to 2010", "0000", "2011-01-01"), ("2011 to today", "2011-01-01", "9999")):
        q, h, pq, ph, wq, wh, n, prev, diff = 1.0, 1.0, 1.0, 1.0, 0.0, 0.0, 0, None, []
        for (d0, on), (d1, _) in zip(pos, pos[1:]):
            if on is None or not a <= d0 < b:
                continue
            i, j = bisect.bisect_left(days, d0) - 1, bisect.bisect_left(days, d1) - 1
            s = close[j] / close[i] - 1 + dividend / 12
            c = cv[max(0, bisect.bisect_left(cd, d0) - 1)] / 1200.0
            t = (s if on else c) - (cost if prev is not None and prev != on else 0.0)
            prev, n = on, n + 1
            q, h = q * (1 + t), h * (1 + s)
            pq, ph = max(pq, q), max(ph, h)
            wq, wh = min(wq, q / pq - 1), min(wh, h / ph - 1)
            diff.append(t - s)
        if n >= 60:
            out.append({"era": name, "months": n, "rule": r(100 * (q ** (12.0 / n) - 1), 1), "hold": r(100 * (h ** (12.0 / n) - 1), 1), "rule_worst": r(100 * wq, 0), "hold_worst": r(100 * wh, 0),
                        "t": r(mean(diff) / (sd(diff) / math.sqrt(n)), 1) if sd(diff) else None})
    return out


def alarm(l, money, today, first, bar, span=60):
    """every time bids scattered as widely as in the money squeezes, and whether money was scarce then (the index above zero
    between eight weeks before the bar was reached and the last week under it)"""
    hits, d, last = [], first, None
    while d <= today:
        x = l.mean(add(d, -span), add(d, 1), 3)
        if x is not None and x <= bar:
            if last is None or gap_days(last, d) > 60:
                hits.append({"d": d, "low": r(x)})
            hits[-1]["low"], hits[-1]["end"], last = min(hits[-1]["low"], r(x)), d, d
        d = add(d, 7)
    for h in hits:
        n = money.worst(add(h["d"], -56), 56 + gap_days(h["d"], h["end"]))
        h["money"], h["squeeze"] = n, bool(n is not None and n > 0)
    return hits


def alike(now, evs, base, today, keys=("cov", "gap", "spr")):
    """distance of today's 60 days from the 60 days after (and the 90 before) each date, in units of the usual week-to-week
    spread, and the share of ordinary weeks that were at least as close. A small distance means little when half of all weeks share it"""
    for w in ("before", "after"):
        sds = {k: sd(base[(w, k)]) for k in keys}
        P = [p for p in zip(*[base[(w, k, "all")] for k in keys]) if None not in p]
        if not P or any(now.get(k) is None or not sds[k] for k in keys):
            continue

        def dist(v):
            return math.sqrt(mean([((v[i] - now[k]) / sds[k]) ** 2 for i, k in enumerate(keys)]))
        ordinary = sorted(dist(p) for p in P)
        for e in evs:
            v = [e["notes"][w].get(k) for k in keys]
            if None in v or (w == "after" and gap_days(e["d"], today) < 2 * AFTER) or (w == "before" and gap_days(e["d"], today) < AFTER):
                continue
            x = dist(v)
            e.setdefault("like", {})[w] = {"dist": r(x), "closer": r(100.0 * bisect.bisect_right(ordinary, x) / len(ordinary), 0)}
    return evs

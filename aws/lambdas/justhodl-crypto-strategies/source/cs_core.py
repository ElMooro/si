"""cs_core 1.0.0 - the rules crypto funds trade by, tested on every day there is, for a small investor who wants the biggest gain for the
smallest fall (Khalid, 2026-12-17: "Im more focused on biggest gains smallest risk in all asset classes"). Pure Python, no reads.

How a rule is tested: its position is set at a day's close from what was known then and earns the NEXT day's move. Money not in the coin
earns Treasury bills (the BIL fund, 0 before 2007). Every change of position pays the crypto cost table of strict_test (0.50% a side to
2017, 0.25% since). Two periods judged apart: the early one and the recent one the textbook rules had not seen. Luck: the same positions
are slid round the calendar 400 times; the share of slides that would have earned as much is the chance that the timing is luck."""
import math
import random
from datetime import date, timedelta

DAY0 = date(2010, 7, 18)
HALVINGS = ["2012-11-28", "2016-07-09", "2020-05-11", "2024-04-20", "2028-04-15"]


def cost(d):
    return 0.005 if d < "2018" else 0.0025


def days_between(a, b):
    a, b = date.fromisoformat(a), date.fromisoformat(b)
    return [(a + timedelta(i)).isoformat() for i in range((b - a).days + 1)]


def fill(rows, days):
    """a series on the calendar: the last value known at each day (None before the first)"""
    m = dict((r[0], r[1]) for r in rows)
    early = [r for r in rows if r[0] < days[0]]
    last, out = (early[-1][1] if early else None), []
    for d in days:
        v = m.get(d)
        if v is not None:
            last = v
        out.append(last)
    return out


def sma(xs, n):
    out, s, q = [], 0.0, 0
    for i, x in enumerate(xs):
        if x is None:
            out.append(None)
            s, q = 0.0, 0
            continue
        s += x
        q += 1
        if q > n:
            s -= xs[i - n]
        out.append(s / n if q >= n else None)
    return out


def vol(ps, n=30):
    """yearly swing (standard deviation of daily moves x root 365) over n days"""
    r = [None] + [math.log(b / a) if a and b else None for a, b in zip(ps, ps[1:])]
    out = [None] * len(ps)
    for i in range(n, len(ps)):
        w = r[i - n + 1:i + 1]
        if None in w:
            continue
        m = sum(w) / n
        out[i] = math.sqrt(sum((x - m) ** 2 for x in w) / (n - 1) * 365)
    return out


def rank_so_far(xs, least=365):
    """share of the past (that day included) at or below each value; nothing before a year of values"""
    from bisect import bisect_right, insort
    seen, out = [], []
    for x in xs:
        if x is None:
            out.append(None)
            continue
        insort(seen, x)
        out.append(bisect_right(seen, x) / len(seen) if len(seen) >= least else None)
    return out


def latch(on, off):
    """in from the day `on` is true until the day `off` is true"""
    out, s = [], None
    for a, b in zip(on, off):
        if a is None or b is None:
            out.append(None if s is None else s)
            continue
        if s is None:
            s = 0
        if s and b:
            s = 0
        elif not s and a:
            s = 1
        out.append(s)
    return out


def yes(xs):
    return [None if x is None else (1 if x else 0) for x in xs]


def gt(a, b, k=1.0):
    return [None if x is None or y is None else x > y * k for x, y in zip(a, b)]


def up_over(ps, n):
    return [None if i < n or not ps[i - n] else ps[i] > ps[i - n] for i in range(len(ps))]


def price_rules(ps):
    """rules that need nothing but the coin's own closes: {id: weights 0 to 1}"""
    m200, m140, m350, m50, v = sma(ps, 200), sma(ps, 140), sma(ps, 350), sma(ps, 50), vol(ps)
    hi55 = [None if i < 55 else ps[i] > max(ps[i - 55:i]) for i in range(len(ps))] if None not in ps else None
    lo20 = [None if i < 55 else ps[i] < min(ps[i - 20:i]) for i in range(len(ps))] if None not in ps else None
    w40 = [None if x is None else min(1.0, 0.40 / x) if x else 1.0 for x in v]
    w20 = [None if x is None else min(1.0, 0.20 / x) if x else 1.0 for x in v]
    a, b, c = up_over(ps, 28), up_over(ps, 91), up_over(ps, 365)
    t200 = yes(gt(ps, m200))
    mul = lambda x, y: [None if p is None or q is None else p * q for p, q in zip(x, y)]  # noqa: E731
    three = [None if None in (x, y, z) else (x + y + z) / 3.0 for x, y, z in zip(a, b, c)]
    out = {"hold": [1] * len(ps), "ma200": t200, "band200": latch(gt(ps, m200, 1.05), [None if x is None or y is None else x < y * 0.95 for x, y in zip(ps, m200)]),
           "ma140": yes(gt(ps, m140)), "ma350": yes(gt(ps, m350)), "cross": yes(gt(m50, m200)), "mom28": yes(a), "mom91": yes(b), "mom365": yes(c),
           "three": three, "vol40": w40, "trendvol": mul(t200, w40), "trendvol20": mul(t200, w20), "threevol": mul(three, w40)}
    if hi55:
        out["breakout"] = latch(hi55, lo20)
    return out


def step_week(ws):
    """a weight that changes every day would trade every day: sized rules are reset only when 10 points away from what is held"""
    out, h = [], None
    for w in ws:
        if w is None:
            out.append(None)
            continue
        if h is None or abs(w - h) >= 0.10 or (w == 0 and h):
            h = round(w, 3)
        out.append(h)
    return out


SIZED = {"vol40", "trendvol", "trendvol20", "threevol", "mvrvrank"}


def btc_rules(days, ps, x):
    """x: mvrv, fg (fear and greed), fund (yearly funding rate, 7-day average), stable (dollars in stablecoins), spx (S&P 500 with
    dividends), hash (hash rate); each on the same days or None"""
    out = price_rules(ps)
    n = len(ps)
    mv = x.get("mvrv")
    if mv:
        out["mvrv"] = latch([None if v is None else v < 1.0 for v in mv], [None if v is None else v > 3.5 for v in mv])
        rk = rank_so_far(mv)
        out["mvrvrank"] = [None if r is None else round(1 - r, 3) for r in rk]
    m200 = sma(ps, 200)
    out["mayer"] = latch([None if m is None else p < 1.5 * m for p, m in zip(ps, m200)], [None if m is None else p > 2.4 * m for p, m in zip(ps, m200)])
    if x.get("hash"):
        h30, h60 = sma(x["hash"], 30), sma(x["hash"], 60)
        out["ribbon"] = yes(gt(h30, h60))
    hv = [date.fromisoformat(h).toordinal() for h in HALVINGS]
    out["halving"] = [1 if any(h - 365 <= date.fromisoformat(d).toordinal() < h + 548 for h in hv) else 0 for d in days]
    if x.get("fg"):
        out["fear"] = latch([None if v is None else v <= 20 for v in x["fg"]], [None if v is None else v >= 75 for v in x["fg"]])
    if x.get("fund"):
        out["funding"] = [None if v is None else (0 if v > 0.30 else 1) for v in x["fund"]]
    if x.get("stable"):
        s = x["stable"]
        out["stable"] = [None if i < 91 or not s[i - 91] or s[i] is None else (1 if s[i] > s[i - 91] else 0) for i in range(n)]
    if x.get("spx"):
        sp = x["spx"]
        ts = yes(gt(sp, sma(sp, 290)))   # 200 trading days are about 290 calendar days
        out["stocks"] = ts
        out["both"] = [None if a is None or b is None else a * b for a, b in zip(ts, out["ma200"])]
    return {k: (step_week(v) if k in SIZED else v) for k, v in out.items()}


def ret(ps):
    return [0.0] + [b / a - 1 if a and b else 0.0 for a, b in zip(ps, ps[1:])]


def play(ws, rs, cs, days, i0, i1, free=False):
    """growth of $1 from day i0's close to day i1's close: [(value)] one a day, plus share of time in and trades a year"""
    g, h = [1.0], None
    trades = turn = 0.0
    w_in = 0.0
    for i in range(i0 + 1, i1 + 1):
        w = ws[i - 1] or 0.0
        t = abs(w - (h if h is not None else 0.0))
        if t > 1e-9:
            turn += t
            trades += 1
        c = 0.0 if free else t * cost(days[i - 1])
        r = (1 - c) * (1 + w * rs[i] + (1 - w) * cs[i]) - 1
        g.append(g[-1] * (1 + r))
        w_in += w
        h = w
    n = max(1, i1 - i0)
    return g, w_in / n, trades / n * 365


def stats(g, cs, i0):
    n = len(g) - 1
    if n < 300:
        return None
    rs = [b / a - 1 for a, b in zip(g, g[1:])]
    m = sum(rs) / n
    sd = math.sqrt(sum((r - m) ** 2 for r in rs) / (n - 1)) * math.sqrt(365)
    peak, dd, under, longest = g[0], 0.0, 0, 0
    for v in g:
        if v >= peak:
            peak, under = v, 0
        else:
            under += 1
            longest = max(longest, under)
            dd = min(dd, v / peak - 1)
    ex = (m - sum(cs[i0 + 1:i0 + 1 + n]) / n) * 365
    ann = g[-1] ** (365.0 / n) - 1 if g[-1] > 0 else -1.0
    return {"ann": round(ann, 4), "vol": round(sd, 4), "worst": round(dd, 4), "sharpe": round(ex / sd, 2) if sd else None,
            "gain_per_fall": round(ann / -dd, 2) if dd < 0 else None, "x": round(g[-1], 3), "under": longest}


def luck(ws, rs, cs, i0, i1, n=400, seed=7):
    """share of slides of the same positions round the calendar that earn at least as much from timing"""
    w = [ws[i - 1] or 0.0 for i in range(i0 + 1, i1 + 1)]
    e = [rs[i] - cs[i] for i in range(i0 + 1, i1 + 1)]
    m = len(w)
    if m < 400 or max(w) - min(w) < 1e-9:
        return None
    cut, c = [], 0
    pre = [0.0]
    for v in e:
        pre.append(pre[-1] + v)
    runs, a = [], 0
    for i in range(1, m + 1):
        if i == m or w[i] != w[a]:
            if w[a]:
                runs.append((a, i, w[a]))
            a = i

    def score(k):
        s = 0.0
        for a, b, v in runs:
            a2, b2 = (a + k), (b + k)
            if a2 >= m:
                s += v * (pre[b2 - m] - pre[a2 - m])
            elif b2 > m:
                s += v * (pre[m] - pre[a2] + pre[b2 - m])
            else:
                s += v * (pre[b2] - pre[a2])
        return s
    real = score(0)
    rng = random.Random(seed)
    hit = sum(1 for _ in range(n) if score(rng.randrange(60, m - 60)) >= real)
    return round((hit + 1) / (n + 1), 3)


def first(ws):
    for i, w in enumerate(ws):
        if w is not None:
            return i
    return None


def judge(e, l, he, hl, pe, pl):
    """one word for a rule against holding: more = more gain AND a smaller fall in both periods; calmer = more gain for the fall in both,
    but less money; mixed = helped in one period only; no = neither"""
    if not e or not l:
        return "new"
    more = e["ann"] >= he["ann"] and l["ann"] >= hl["ann"] and e["worst"] > he["worst"] and l["worst"] > hl["worst"]
    gp = lambda s: s["gain_per_fall"] if s["gain_per_fall"] is not None else 99  # noqa: E731
    a, b = gp(e) > gp(he) * 1.1, gp(l) > gp(hl) * 1.1
    sh = (e["sharpe"] or 0) > (he["sharpe"] or 0) and (l["sharpe"] or 0) > (hl["sharpe"] or 0)
    if more:
        return "more"
    if a and b and sh:
        return "calmer"
    if a or b:
        return "mixed"
    return "no"


def table(rules, ps, cash, days, split, start=None, least=None):
    """every rule against holding over the same days: whole, early, recent"""
    rs, cs = ret(ps), ret(cash)
    si = days.index(split)
    end = len(days) - 1
    out = {}
    for k, ws in rules.items():
        i0 = max(first(ws) or 0, start or 0)
        if end - i0 < 700:
            continue
        r = {"from": days[i0]}
        for nm, a, b in (("whole", i0, end), ("early", i0, si), ("late", max(si, i0), end)):
            if b - a < 365:
                continue
            g, tin, tr = play(ws, rs, cs, days, a, b)
            s = stats(g, cs, a)
            h = stats(play([1] * len(ws), rs, cs, days, a, b)[0], cs, a)
            if s:
                s.update({"in": round(tin, 3), "trades": round(tr, 1), "p": luck(ws, rs, cs, a, b), "hold": {q: h[q] for q in ("ann", "worst", "sharpe", "gain_per_fall", "vol")}})
                r[nm] = s
        e, l = r.get("early"), r.get("late")
        r["verdict"] = "base" if k == "hold" else judge(e, l, e and e["hold"], l and l["hold"], 0, 0)
        w = ws[-1] or 0
        j = len(ws) - 1
        while j > i0 and (ws[j - 1] or 0) == w:
            j -= 1
        r["now"] = {"w": round(w, 3), "since": days[j], "px": round(ps[j], 6)}
        out[k] = r
    return out


def years(ws, rs, cs, days, i0):
    out = {}
    g, _, _ = play(ws, rs, cs, days, i0, len(days) - 1)
    for i in range(1, len(g)):
        y = days[i0 + i][:4]
        out[y] = out.get(y, 1.0) * g[i] / g[i - 1]
    return {y: round(v - 1, 4) for y, v in out.items()}


def weekly(g, days, i0, step=7):
    ix = list(range(len(g) - 1, -1, -step))[::-1]
    return {"d": [days[i0 + i] for i in ix], "v": [float("%.5g" % g[i]) for i in ix]}


def mixes(spx, btc, gold, cash, days, i0, trend, split):
    """the S&P 500 with a small part in Bitcoin, set back to its share at each month's end"""
    rs = {"s": ret(spx), "b": ret(btc), "g": ret(gold) if gold else None, "c": ret(cash)}
    si = days.index(split)
    end = len(days) - 1
    plans = [("s%g" % w, {"s": 1 - w / 100, "b": w / 100}, None) for w in (0, 1, 2.5, 5, 10, 20, 30, 50)]
    plans += [("t%g" % w, {"s": 1 - w / 100, "b": w / 100}, trend) for w in (5, 10, 20)]
    if gold:
        plans += [("g5", {"s": .85, "g": .10, "b": .05}, None), ("g10", {"s": .70, "g": .20, "b": .10}, None), ("gold20", {"s": .80, "g": .20}, None)]
    out = []
    for k, w, tr in plans:
        row = {"id": k, "w": w, "trend": bool(tr)}
        for nm, a, b in (("whole", i0, end), ("early", i0, si), ("late", si, end)):
            g, v = [1.0], dict(w)
            tot = 1.0
            for i in range(a + 1, b + 1):
                for q in v:
                    r = rs[q][i] if not (tr and q == "b" and not (tr[i - 1] or 0)) else rs["c"][i]
                    v[q] *= 1 + r
                new = sum(v.values())
                if days[i][:7] != days[i - 1][:7]:
                    fee = sum(abs(v[q] - new * w[q]) * (cost(days[i]) if q == "b" else 0.0003) for q in v)
                    new -= fee
                    v = {q: new * w[q] for q in w}
                tot = new
                g.append(tot)
            row[nm] = stats(g, rs["c"], a)
            if nm == "whole":
                row["curve"] = weekly(g, days, i0, 14)["v"]
        out.append(row)
    return out

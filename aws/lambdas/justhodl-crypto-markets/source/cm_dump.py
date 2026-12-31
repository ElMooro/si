"""cm_dump 1.0.0 - how often Bitcoin fell hard after each warning sign, and what that says today (pure).

A fall counts when the lowest close of the next 30 or 90 days is at least 20% (or 30%) under the day's close. For each sign: the share of days it was on
that a fall followed, against every other day, before and since 2018, with the calendar slid 400 times for luck. The score is the share for days like today:
inside or outside the stretch 16 to 28 months after a halving, the one sign that parted good days from bad in both periods. It rests on four halvings and
the stretch was picked knowing them, so the page says so. Everything else is shown with its own figures and moves nothing."""
import math
import random
from datetime import date

import crypto_study as S

HALF = ("2012-11-28", "2016-07-09", "2020-05-11", "2024-04-20")
FROM, TO, SPLIT = 480, 850, "2018-01-01"
CASES = (("90_20", 90, -.2), ("90_30", 90, -.3), ("30_20", 30, -.2))


def lows(p, h):
    return [min(p[i + 1:i + h + 1]) / p[i] - 1 if i + h < len(p) else None for i in range(len(p))]


def signs(days, p, m):
    """[(id, name, what it looks at, [True/False/None a day])], each from what was known that day"""
    n = len(p)
    lr = [0.0] + [math.log(b / a) for a, b in zip(p, p[1:])]
    vol = [None if i < 30 else math.sqrt(sum(q * q for q in lr[i - 29:i + 1]) / 30 * 365) for i in range(n)]
    s200 = S.sma(p, 200)
    hi = [max(p[max(0, i - 364):i + 1]) for i in range(n)]
    mv, vr = S.rank_so_far(m["mvrv"]), S.rank_window(vol, 1095)
    net = [None if i < 60 or not m["supply"][i] else sum((m["in"][j] or 0) - (m["out"][j] or 0) for j in range(i - 29, i + 1)) / m["supply"][i] for i in range(n)]
    nr = S.rank_window(net, 1095)
    a, b = S.sma(m["hash"], 30), S.sma(m["hash"], 60)
    age = []
    for d in days:
        h = [x for x in HALF if x <= d]
        age.append((date.fromisoformat(d) - date.fromisoformat(h[-1])).days if h else None)

    def back(k, f):
        return [f(p[i] / p[i - k]) if i >= k else None for i in range(n)]

    def over(v, f):
        return [None if x is None else f(x) for x in v]
    return age, vol, [
        ("half", "16 to 28 months after a halving", "The stretch in which each past cycle fell. Four halvings only", [None if x is None else FROM <= x <= TO for x in age]),
        ("calm", "Quiet market", "Daily swings lower than on 80 of 100 days of three years", over(vr, lambda x: x < .2)),
        ("wild", "Wild market", "Daily swings higher than on 80 of 100 days of three years", over(vr, lambda x: x > .8)),
        ("dear", "Dear against what holders paid", "Higher than on 90 of 100 days so far", over(mv, lambda x: x > .9)),
        ("cheap", "Cheap against what holders paid", "Lower than on 80 of 100 days so far", over(mv, lambda x: x < .2)),
        ("far", "60% over the 200-day average", "The price has run far ahead", [None if s is None else q > 1.6 * s for q, s in zip(p, s200)]),
        ("under", "Under the 200-day average", "The long trend is down", [None if s is None else q < s for q, s in zip(p, s200)]),
        ("down", "20% or more under the year's high", "The fall has started", [q / x < .8 for q, x in zip(p, hi)]),
        ("run", "Up 40% in 30 days", "A fast climb", back(30, lambda x: x > 1.4)),
        ("double", "Doubled in a year", "A long climb", back(365, lambda x: x > 2)),
        ("inflow", "Coins piling up on exchanges", "Net transfers in, higher than on 80 of 100 days of three years", over(nr, lambda x: x > .8)),
        ("miners", "Miners switching off", "Mining power of 30 days under that of 60", [None if x is None or y is None else x < y for x, y in zip(a, b)])]


def share(on, y, a, z, n=400):
    ix = [i for i in range(a, z) if on[i] is not None and y[i] is not None]
    o, q = [on[i] for i in ix], [y[i] for i in ix]
    x, r = [v for v, w in zip(q, o) if w], [v for v, w in zip(q, o) if not w]
    if len(x) < 60 or len(r) < 60:
        return {"days": len(x)}
    gap, m, tot, hit = sum(x) / len(x) - sum(r) / len(r), len(o), sum(q), 0
    at, rng = [k for k in range(m) if o[k]], random.Random(7)
    for _ in range(n):
        s = rng.randrange(20, m - 20)
        t = sum(q[(k + s) % m] for k in at)
        g = t / len(x) - (tot - t) / len(r)
        hit += g >= gap if gap > 0 else g <= gap
    return {"days": len(x), "on": round(sum(x) / len(x), 3), "off": round(sum(r) / len(r), 3), "p": round((hit + 1) / (n + 1), 3)}


def doc(days, p, m, insure=None):
    age, vol, sg = signs(days, p, m)
    n, i0, si = len(p), 365, days.index(SPLIT)
    out, now, rows = {}, {}, []
    y = {k: [None if v is None else v <= lv for v in lows(p, h)] for k, h, lv in CASES}
    inside = bool(sg[0][3][-1])
    for k, h, lv in CASES:
        q = [v for v in y[k][i0:] if v is not None]
        same = [v for v, s in zip(y[k][i0:], sg[0][3][i0:]) if v is not None and s is not None and bool(s) == inside]
        now[k] = {"like": round(sum(same) / len(same), 3), "usual": round(sum(q) / len(q), 3)}
    for i, nm, what, on in sg:
        e, l = share(on, y["90_20"], i0, si), share(on, y["90_20"], si, n)
        same = "on" in e and "on" in l and (e["on"] - e["off"]) * (l["on"] - l["off"]) > 0
        v = "short" if "on" not in e or "on" not in l else "edge" if same and e["p"] <= .05 and l["p"] <= .05 else "hint" if same else "none"
        rows.append({"id": i, "n": nm, "what": what, "on": None if on[-1] is None else bool(on[-1]), "early": e, "late": l, "verdict": v})
    years = {}
    for d, v in zip(days[i0:], y["90_20"][i0:]):
        if v is not None:
            z = years.setdefault(d[:4], [0, 0])
            z[0] += v
            z[1] += 1
    out.update(as_of=days[-1], price=p[-1], score=round(100 * now["90_20"]["like"]), usual=round(100 * now["90_20"]["usual"]), inside=inside, age=age[-1], window=[FROM, TO], now=now, signs=rows,
               years={k: round(v[0] / v[1], 3) for k, v in years.items()}, options=insure, vol=round(100 * vol[-1], 1), on=sum(1 for r in rows if r["on"]), n=len(rows))
    out["line"] = "%d in 100 chance of a 20%% fall within 90 days, on days like this; usual %d" % (out["score"], out["usual"])
    return out

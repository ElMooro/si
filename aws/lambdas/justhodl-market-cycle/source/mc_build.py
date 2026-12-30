"""mc_build - from dated markets to the documents the page reads. Pure: no network, no clock."""
from bisect import bisect_left

import mc_catalog as K
import mc_core as C
from mc_core import BEAR, BULL, OTHER

NEAR = .85                                                       # a pullback that went this far and turned back


def r(x, k=1):
    return None if x is None else round(x, k)


def sig(x, k=6):
    return None if x is None else float("%.*g" % (k, x))


def pct(a, b):
    return 100 * (b / a - 1)


def change(m, days):
    """per cent since the last close at least `days` days ago"""
    i = m.at(m.o[-1] - days)
    return None if i < 0 or m.o[-1] - days - m.o[i] > 40 else pct(m.v[i], m.v[-1])


def phases(m):
    """[start, 1 bull / 0 bear, days, per cent, day it was confirmed] - the last one runs to today; first the day the count begins"""
    out = []
    for ph in m.phases:
        b = ph["b"] if ph["b"] is not None else len(m.v) - 1
        out.append([m.days[ph["a"]], int(ph["k"] == BULL), m.o[b] - m.o[ph["a"]], r(pct(m.v[ph["a"]], m.v[b])), m.days[ph["c"]], sig(m.v[ph["a"]])])
    return out


def today(m, markets, odds):
    i = len(m.v) - 1
    ph, top, u = m.state(i)
    if ph is None:
        return None
    k, bull = ph["k"], ph["k"] == BULL
    age = m.o[i] - m.o[ph["a"]]
    done, _ = m.lives(k)
    kin = [x.lives(k) for x in markets if x.pool == m.pool and x is not m]
    mean = C.mean_life(done, kin)
    p0 = odds.p0(k, u)
    q = C.quantiles(p0, mean)
    flip = m.v[top] * (1 - m.fall) if bull else m.v[top] / (1 - m.fall)
    ended, reached = odds.count(k, min(max(u, .0101), 1))
    left = [[m.days[x["a"]], m.o[x["b"]] - m.o[x["a"]], m.o[x["b"]] - m.o[x["a"]] - age] for x in m.phases if x["k"] == k and x["e"] is not None and m.o[x["b"]] - m.o[x["a"]] > age]
    lens = sorted(done)
    return {"state": k, "since": m.days[ph["a"]], "since_px": sig(m.v[ph["a"]]), "confirmed": m.days[ph["c"]], "age": age, "gain": r(pct(m.v[ph["a"]], m.v[i])),
            "ext": m.days[top], "ext_px": sig(m.v[top]), "from_ext": r(pct(m.v[top], m.v[i])), "used": r(100 * min(max(u, 0), 1), 0),
            "flip": sig(flip), "to_flip": r(pct(m.v[i], flip)), "in": r(100 * p0, 0), "in_of": [ended, reached],
            "q": [int(round(x)) for x in q], "until": [C.iso(m.o[i] + x) for x in q], "mean": int(round(mean)),
            "soon": [r(100 * C.within(p0, mean, d), 0) for d in (91, 182, 365)],
            "own": len(done), "kin": sum(len(d) for d, _ in kin), "thin": len(done) < C.NEED, "longer": len(left), "left": left,
            "typical": int(C.median(lens)) if lens else None, "shortest": lens[0] if lens else None, "longest": lens[-1] if lens else None}


def row(m, markets, odds):
    t = today(m, markets, odds)
    if not t:
        return None
    fresh = {}
    for x in (BULL, BEAR):
        d, _ = m.lives(x)
        fresh[x] = {"n": len(d), "days": int(C.median(d)) if d else None}
    return {"id": m.id, "name": m.name, "group": m.group, "pool": m.pool, "about": m.about, "fall": int(round(100 * m.fall)), "rise": int(round(100 / (1 - m.fall) - 100)),
            "first": m.days[0], "asof": m.days[-1], "px": sig(m.v[-1]), "chg": [r(change(m, d)) for d in (7, 30, 91, 365)], "kinds": fresh, **t, "ph": phases(m)}


def near_misses(markets):
    out = []
    for m in markets:
        for k, over, deep, ended, a, b in m.pull:
            if not ended and deep >= NEAR:
                out.append([m.id, int(k == BULL), m.days[a], m.days[b], r(pct(m.v[a], m.v[b]), 2), int(100 * deep), C.iso(over)])
    return sorted(out, key=lambda x: x[3], reverse=True)


def share(markets):
    """[month, markets in a confirmed bull market, markets counted], every month in which at least eight could be told"""
    last = max(m.o[-1] for m in markets)
    y, mo, out = 1960, 1, []
    while True:
        y, mo = (y + 1, 1) if mo == 12 else (y, mo + 1)
        t = C.num("%04d-%02d-01" % (y, mo)) - 1
        end = t >= last
        t = min(t, last)
        n = b = 0
        for m in markets:
            i = m.at(t)
            if i < 0 or (m.turns and m.turns[0][2] > i) or not m.turns:
                continue
            j = bisect_left([c for _, _, c in m.turns], i + 1) - 1
            n += 1
            b += m.turns[j][0] == BULL
        if n >= 8:
            out.append([C.iso(t)[:7], b, n])
        if end:
            return out


def confirmations(markets):
    """how late the news of a turn comes, and how much of the new phase was still ahead on that day"""
    out = {}
    for k in (BULL, BEAR):
        lag, moved, left = [], [], []
        for m in markets:
            for ph in m.phases:
                if ph["k"] == k and ph["e"] is not None:
                    lag.append(m.o[ph["c"]] - m.o[ph["a"]])
                    moved.append(pct(m.v[ph["a"]], m.v[ph["c"]]))
                    left.append(pct(m.v[ph["c"]], m.v[ph["b"]]) if ph["b"] > ph["c"] else 0)
        out[k] = {"n": len(lag), "days": int(C.median(lag)), "moved": r(C.median(moved)), "left": r(C.median(left)), "none": r(100 * sum(abs(x) < 1 for x in left) / len(left), 0)}
    return out


def record(markets, rows):
    spx = markets[0]
    sets = {"spx": lambda m: m is spx, "stocks": lambda m: m.pool == "stocks", "other": lambda m: m.pool != "stocks", "all": lambda m: True}
    tidy = lambda g: g and {k: r(v, 3) if k.startswith("score") else r(v, 0) for k, v in g.items()}  # noqa: E731
    out = {"test": {}, "age": {}, "said_in": {}, "said_year": {}}
    late = C.num("2005-01-01")
    for k in (BULL, BEAR):
        R = [x for x in rows if x[1] == k]
        out["test"][k] = {n: tidy(C.grade([x for x in R if f(x[0])])) for n, f in sets.items()}
        out["test"][k].update(before=tidy(C.grade([x for x in R if x[3] < late])), since=tidy(C.grade([x for x in R if x[3] >= late])))
        out["age"][k] = {n: [dict(x, years=r(x["years"], 0), chance=r(x["chance"], 0)) for x in C.by_age([m for m in markets if f(m)], k)] for n, f in sets.items()}
        E = (0, .1, .2, .3, .4, .5, .6, .7, .8, 1.01)
        out["said_in"][k] = [[r(a, 0), r(b, 0), n] for a, b, n in C.calibration(R, lambda x: x[5], lambda x: x[9], E)]
        out["said_year"][k] = [[r(a, 0), r(b, 0), n] for a, b, n in C.calibration(R, lambda x: C.within(x[5], x[6], 365), lambda x: x[8] <= 365, E)]
    return out


def follows(markets, last):
    out = []
    for a, b in (("1996-01-01", "2011-01-01"), ("2011-01-01", None)):
        rows = [[m.id] + [r(x[k]) for k in ("follow", "follow_fall", "hold", "hold_fall")] for m in markets for x in [C.follow(m, a, b or "2999-01-01")] if x]
        out.append({"from": a, "to": b or last, "n": len(rows), "beat": sum(x[1] > x[3] for x in rows), "shallower": sum(x[2] > x[4] for x in rows), "rows": rows})
    return out


def weekly(m):
    """about one close a week, plus every close where something turned, so the chart meets the dates in the tables"""
    keep = {len(m.v) - 1, m.ext} | {i for ph in m.phases for i in (ph["a"], ph["c"])}
    wk = None
    for i in range(len(m.v)):
        w = (m.o[i] - 1) // 7
        if w != wk and i:
            keep.add(i - 1)
        wk = w
    return [[m.days[i], sig(m.v[i], 5)] for i in sorted(keep)]


def one(m, rows):
    """a market's own document: weekly closes, its phases, and what the range would have said along the way"""
    said = [[C.iso(x[3]), int(x[1] == BULL)] + [int(round(z)) for z in x[7]] + [x[8], r(100 * x[5], 0)] for x in rows if x[0] is m]
    return {"id": m.id, "name": m.name, "about": m.about, "fall": int(round(100 * m.fall)), "rise": int(round(100 / (1 - m.fall) - 100)), "asof": m.days[-1], "wk": weekly(m), "ph": phases(m), "said": said}


def build(markets):
    """(main document, {id: market document}). The S&P 500 comes first, then the others by what they did over a year."""
    odds = C.Odds()
    for m in markets:
        for e in m.pull:
            odds.add(e)
    rows = C.walk(markets)
    table = [x for x in (row(m, markets, odds) for m in markets) if x]
    table[1:] = sorted(table[1:], key=lambda x: -(x["chg"][3] if x["chg"][3] is not None else -999))
    last = max(m.days[-1] for m in markets)
    doc = {"as_of": last, "rows": table, "groups": K.GROUPS, "kinds": K.POOL_WORDS, "near": near_misses(markets), "share": share(markets), "confirm": confirmations(markets),
           "follow": follows(markets, last), **record(markets, rows),
           "looks": sum(x[8] is not None for x in rows), "pulls": {k: [odds.ended[k], len(odds.deep[k])] for k in (BULL, BEAR)}}
    return doc, {m.id: one(m, rows) for m in markets}


def settle(rows, fall):
    """a last close that jumps more than 60% of the way to a turn in one day waits for a second close, in case it is a bad print"""
    import math
    if len(rows) > 2 and abs(math.log(rows[-1][1] / rows[-2][1])) > -.6 * math.log(1 - fall):
        return rows[:-1], rows[-1]
    return rows, None


def join(live, old, until):
    """the live source from where it begins, the older one before that (scaled to meet it when the two stand at different levels)"""
    m = dict(live)
    if not old:
        return sorted(m.items())
    o = dict(old)
    meet = next((d for d in sorted(m) if d in o and (d >= until or until > "2100")), None)
    k = m[meet] / o[meet] if meet and abs(m[meet] / o[meet] - 1) > .03 else 1
    if until < "2100":
        m = {d: v for d, v in m.items() if d >= until}
    for d, v in old:
        if d < until and d not in m:
            m[d] = v * k
    return sorted(m.items())

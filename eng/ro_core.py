"""The arithmetic of the risk switch: lining series up on US trading days, votes into a score, the score into a call, and the record of a
call. Pure Python, no reading and no writing.

One rule runs through all of it: a day's vote may use only what was published by that day's close. A number that appears a day later is
moved a day later (`lag`)."""
import math
from bisect import bisect_right

BAND = .30                                                       # the call turns on above +0.30 and off below -0.30; between them it stays
AHEAD, FALL = 63, -.07                                           # three months of sessions; the S&P 500 at least 7% lower on some close inside them
EARLY, LATE = ("1996-01-01", "2010-12-31"), ("2011-01-01", "9999")
COST = .0005                                                     # paid on each switch


def ok(v):
    return v is not None and v == v


def align(rows, days, lag=0, limit=10):
    """the last value known on each US day, at most `limit` rows of the joined calendar old, then moved `lag` sessions later"""
    rows = [(d, v) for d, v in dict(rows).items() if ok(v)]
    rows.sort()
    ks, vs = [d for d, _ in rows], [v for _, v in rows]
    out = []
    for d in days:
        i = bisect_right(ks, d) - 1
        if i < 0:
            out.append(None)
            continue
        old = 0 if ks[i] == d else bisect_right(days, d) - bisect_right(days, ks[i])
        out.append(vs[i] if old <= limit else None)
    return [None] * lag + out[:len(out) - lag] if lag else out


def fill(x):
    last, out = None, []
    for v in x:
        last = v if ok(v) else last
        out.append(last)
    return out


def two(a, b, f):
    return [f(x, y) if ok(x) and ok(y) else None for x, y in zip(a, b)]


def one(a, f):
    return [f(x) if ok(x) else None for x in a]


def ago(x, n):
    return [None] * n + x[:len(x) - n]


def mean(x, n, need=None):
    """average of the last n sessions, where at least `need` of them have a value"""
    need, s, c, out = need or int(n * .9), 0.0, 0, []
    for i, v in enumerate(x):
        if ok(v):
            s, c = s + v, c + 1
        if i >= n and ok(x[i - n]):
            s, c = s - x[i - n], c - 1
        out.append(s / c if c >= need else None)
    return out


def median(x, n, need):
    out = []
    for i in range(len(x)):
        w = sorted(v for v in x[max(0, i - n + 1):i + 1] if ok(v))
        out.append((w[len(w) // 2] + w[(len(w) - 1) // 2]) / 2 if len(w) >= need else None)
    return out


def spread(x, n):
    """standard deviation of the last n values, all present"""
    out = []
    for i in range(len(x)):
        w = x[i - n + 1:i + 1] if i >= n - 1 else []
        if len(w) == n and all(ok(v) for v in w):
            m = math.fsum(w) / n
            out.append(math.sqrt(math.fsum((v - m) ** 2 for v in w) / (n - 1)))
        else:
            out.append(None)
    return out


def par_index(y, years=10):
    """what a Treasury bought new each day at that day's yield would have grown to: coupons and price, from the yield alone"""
    y, out = [v / 100 if ok(v) else None for v in fill(y)], [100.0]
    for a, b in zip(y, y[1:]):
        if a is None or b is None:
            out.append(out[-1])
            continue
        c, t, r = a / 2, 2 * years, b / 2
        p = (c * (1 - (1 + r) ** -t) / r if r > 0 else c * t) + (1 + r) ** -t
        out.append(out[-1] * (p + a / 252))
    return out


# ---------- votes, score, call ----------
def sign(v):
    return None if not ok(v) else 1 if v > 0 else -1 if v < 0 else 0


def score(votes, need=3):
    """the plain average of the votes that exist that day: one metric, one vote"""
    out = []
    for row in zip(*votes):
        v = [x for x in row if x is not None]
        out.append(sum(v) / len(v) if len(v) >= need else None)
    return out


def switch(sc, band=BAND):
    """1 on, 0 off. It changes only when the score leaves the band on the other side."""
    cur, out = None, []
    for v in sc:
        if ok(v):
            cur = 1 if v > band + 1e-9 else 0 if v < -band - 1e-9 else (1 if v >= 0 else 0) if cur is None else cur
        out.append(cur)
    return out


def needed(n, band=BAND):
    """how many of n votes turn the call on, and at how many it turns off"""
    on = next(k for k in range(n + 1) if (2 * k - n) / n > band + 1e-9)
    return on, n - on


def spells(state, days, since):
    """every stretch of one call: (first index, last index, call)"""
    out, i0 = [], next((i for i, s in enumerate(state) if s is not None), None)
    if i0 is None:
        return out
    a = i0
    for i in range(i0 + 1, len(state) + 1):
        if i == len(state) or state[i] != state[a]:
            if days[min(i, len(state) - 1)] >= since:
                out.append((a, i - 1, state[a]))
            a = i
    return out


# ---------- records ----------
def ahead(px, n=AHEAD):
    """three months later, and the lowest close on the way, both against today"""
    r, m = [None] * len(px), [None] * len(px)
    for i in range(len(px) - n):
        r[i], m[i] = px[i + n] / px[i] - 1, min(px[i + 1:i + n + 1]) / px[i] - 1
    return r, m


def weeks(days):
    """the last session of each week"""
    from datetime import date
    wk = [date.fromisoformat(d).isocalendar()[:2] for d in days]
    return [i for i in range(len(days)) if i + 1 == len(days) or wk[i + 1] != wk[i]]


def months(days):
    return [i for i in range(len(days)) if i + 1 == len(days) or days[i + 1][:7] != days[i][:7]]


def inside(ix, days, span):
    return [i for i in ix if span[0] <= days[i] <= span[1]]


def odds(on, ix, ret, low, fall=FALL):
    """how often the S&P 500 fell that far within three months, after ON and after OFF, and how much of that gap luck explains: the same
    calls slid along the years, every possible distance, so that their length and number stay as they are"""
    k = [i for i in ix if on[i] is not None and ret[i] is not None]
    a, b = [i for i in k if on[i]], [i for i in k if not on[i]]
    if len(k) < 150 or min(len(a), len(b)) < 20:
        return None
    n, S, F = len(k), 0, 0
    for j, i in enumerate(k):
        S |= (1 if on[i] else 0) << j
        F |= (1 if low[i] <= fall else 0) << j
    full, nf, ns = (1 << n) - 1, F.bit_count(), len(a)

    def gap(s):
        hit = (s & F).bit_count()
        return (nf - hit) / (n - ns) - hit / ns
    true, beat, tried = gap(S), 0, 0
    for t in range(13, n - 13):
        beat, tried = beat + (gap(((S << t) | (S >> (n - t))) & full) >= true - 1e-12), tried + 1
    pct = lambda z: round(100 * z, 1)                             # noqa: E731
    return {"n": n, "on": pct(ns / n), "fall_on": pct((S & F).bit_count() / ns), "fall_off": pct((nf - (S & F).bit_count()) / (n - ns)), "fall_all": pct(nf / n),
            "ret_on": pct(sum(ret[i] for i in a) / ns), "ret_off": pct(sum(ret[i] for i in b) / (n - ns)), "luck": pct(beat / tried) if tried else None}


def order(x, ix, low, fall=FALL):
    """of all pairs of one week before such a fall and one without, how many of 100 the score puts in the right order (50 is a coin)"""
    k = sorted((x[i], low[i] <= fall) for i in ix if ok(x[i]) and low[i] is not None)
    n1 = sum(f for _, f in k)
    n0 = len(k) - n1
    if not n1 or not n0:
        return None
    s = i = 0
    while i < len(k):
        j = i
        while j < len(k) and k[j][0] == k[i][0]:
            j += 1
        s, i = s + (i + 1 + j) / 2 * sum(f for _, f in k[i:j]), j
    return round(100 - 100 * (s - n1 * (n1 + 1) / 2) / (n1 * n0), 1)


def line(rets, base):
    q = top = 1.0
    dd = 0.0
    for r in rets:
        q *= 1 + r
        top = max(top, q)
        dd = min(dd, q / top - 1)
    n, ex = len(rets), [r - b for r, b in zip(rets, base)]
    m = math.fsum(ex) / n
    sd = math.sqrt(math.fsum((e - m) ** 2 for e in ex) / (n - 1))
    return {"year": round(100 * (q ** (252 / n) - 1), 1), "worst": round(100 * dd, 1), "sharpe": round(m / sd * 252 ** .5, 2) if sd else None}


def follow(state, ret, bill, days, span):
    """the S&P 500 held only while the call is ON, from the next session; Treasury bills otherwise. Beside it: holding all along, and the
    same share of stocks every day"""
    k = [i for i in range(1, len(days)) if span[0] <= days[i] <= span[1] and ok(ret[i])]
    w = [1 if state[i - 1] is None else state[i - 1] for i in k]
    r, b = [ret[i] for i in k], [bill[i] or 0.0 for i in k]
    sw = [abs(x - y) for x, y in zip(w, [w[0]] + w)]
    share = sum(w) / len(w)
    return {"from": days[k[0]], "to": days[k[-1]], "in": round(100 * share), "switches": round(sum(sw) / (len(k) / 252), 1),
            "call": line([x * y + (1 - x) * z - s * COST for x, y, z, s in zip(w, r, b, sw)], b), "hold": line(r, b), "even": line([share * y + (1 - share) * z for y, z in zip(r, b)], b)}


def under(state, px, days, span):
    """one asset on the days after an ON call and on the days after an OFF call"""
    out = {}
    for s, name in ((1, "on"), (0, "off")):
        r, last = [], None
        for i in range(len(days)):
            if not ok(px[i]):
                continue
            if last is not None and span[0] <= days[i] <= span[1] and state[i - 1] == s:
                r.append(px[i] / last - 1)
            last = px[i]
        if len(r) < 120:
            return None
        q = top = 1.0
        dd = 0.0
        for x in r:
            q *= 1 + x
            top = max(top, q)
            dd = min(dd, q / top - 1)
        m = math.fsum(r) / len(r)
        sd = math.sqrt(math.fsum((x - m) ** 2 for x in r) / (len(r) - 1)) * 252 ** .5
        out[name] = {"days": len(r), "year": round(100 * (q ** (252 / len(r)) - 1), 1), "swing": round(100 * sd, 1), "worst": round(100 * dd, 1)}
    return out

"""crypto_study 1.0.0 - the calendar, averages, ranks and the test of a daily reading that the crypto engines share (pure).

How a reading is tested: on every day it was on, what did the price do over the next month, quarter and half year, against every other day.
Neighbouring days share most of their future, so days are not cases: the same on-and-off pattern is slid round the calendar 400 times and
the figure given is the share of slides with a gap at least as wide in the same direction."""
import random
from datetime import date, timedelta  # noqa: F401  (date is used by its readers)

HOR = (30, 90, 180)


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


def ret(ps):
    return [0.0] + [b / a - 1 if a and b else 0.0 for a, b in zip(ps, ps[1:])]


def med(xs):
    xs = sorted(xs)
    n = len(xs)
    return (xs[n // 2] + xs[(n - 1) // 2]) / 2 if n else 0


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


def rank_window(xs, n=730, least=300):
    """share of the last n days at or below each value: for readings whose usual level drifts over the years"""
    from bisect import bisect_right, insort, bisect_left
    out, q, seen = [], [], []
    for x in xs:
        q.append(x)
        if x is not None:
            insort(seen, x)
        if len(q) > n:
            old = q[-n - 1]
            if old is not None:
                seen.pop(bisect_left(seen, old))
        out.append(None if x is None or len(seen) < least else bisect_right(seen, x) / len(seen))
    return out


def ahead(ps, h):
    return [ps[i + h] / ps[i] - 1 if i + h < len(ps) and ps[i] and ps[i + h] else None for i in range(len(ps))]


def study(on, fwd, days, split, i0=0, n=400, seed=11):
    """{early, late, whole: {days, runs, up, mid, avg, rest_mid, rest_avg, rest_up, p}}: on = list of True/False/None"""
    out = {}
    si = days.index(split)
    for nm, a, b in (("whole", i0, len(days)), ("early", i0, si), ("late", max(si, i0), len(days))):
        ix = [i for i in range(a, b) if on[i] is not None and fwd[i] is not None]
        if len(ix) < 300:
            continue
        o = [bool(on[i]) for i in ix]
        f = [fwd[i] for i in ix]
        x = [v for v, q in zip(f, o) if q]
        y = [v for v, q in zip(f, o) if not q]
        runs = sum(1 for k in range(len(o)) if o[k] and (k == 0 or not o[k - 1]))
        if len(x) < 8 or len(y) < 100:
            out[nm] = {"days": len(x), "runs": runs}
            continue
        gap = sum(x) / len(x) - sum(y) / len(y)
        rng, m, hit = random.Random(seed), len(o), 0
        tot = sum(f)
        on_ix = [k for k in range(m) if o[k]]
        for _ in range(n):
            s = rng.randrange(20, m - 20)
            z = sum(f[(k + s) % m] for k in on_ix)
            g = z / len(x) - (tot - z) / len(y)
            hit += (g >= gap) if gap > 0 else (g <= gap)
        out[nm] = {"days": len(x), "runs": runs, "up": round(sum(1 for v in x if v > 0) / len(x), 3), "mid": round(med(x), 4), "avg": round(sum(x) / len(x), 4),
                   "rest_up": round(sum(1 for v in y if v > 0) / len(y), 3), "rest_mid": round(med(y), 4), "rest_avg": round(sum(y) / len(y), 4), "p": round((hit + 1) / (n + 1), 3)}
    return out


def verdict(t, want):
    """want: 1 if the reading is said to come before gains, -1 before falls. edge = right way in both periods and beyond luck in both;
    hint = right way in both, not beyond luck; else none"""
    e, l = t.get("early") or {}, t.get("late") or {}
    if "avg" not in e or "avg" not in l:
        return "short"
    a, b = (e["avg"] - e["rest_avg"]) * want, (l["avg"] - l["rest_avg"]) * want
    if a > 0 and b > 0:
        return "edge" if e["p"] <= .05 and l["p"] <= .05 else "hint"
    return "none"


def test_row(i, name, what, on, ps, days, split, want, about, i0=0, hor=HOR):
    r = {"id": i, "name": name, "what": what, "want": want, "about": about, "on": None if on[-1] is None else bool(on[-1]), "h": {}}
    for h in hor:
        r["h"][str(h)] = study(on, ahead(ps, h), days, split, i0)
    k = len(on) - 1
    while k > 0 and on[k - 1] == on[-1]:
        k -= 1
    r["since"] = days[k]
    vs = [verdict(r["h"][str(h)], want) for h in hor]
    r["verdict"] = "edge" if vs.count("edge") >= 2 else "hint" if sum(v in ("edge", "hint") for v in vs) >= 2 else "short" if vs.count("short") >= 2 else "none"
    r["split"] = split
    return r


def pack(days, v, i0=0, dig=5):
    """a daily series, weekly before the last two years"""
    n = len(days)
    ix = [i for i in range(i0, n) if v[i] is not None and (i >= n - 731 or (n - 1 - i) % 7 == 0)]
    return {"d": [days[i] for i in ix], "v": [float("%.*g" % (dig, v[i])) for i in ix]}


def ago(v, n):
    return v[-1 - n] if len(v) > n else None

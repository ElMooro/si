"""core - the sums of the Leading indicators page: months, turns, and the test of every indicator on history. Pure: no network, no files.

One rule for every indicator, set before looking at a result: it says "weaker ahead" while its latest three months stand below the three months
before (an index that is already smooth: below its value three months ago). Nothing is used before the month it was published in."""
from __future__ import annotations

import numpy as np

FIRST, SPLIT, START = "1955-01", "2011-01", "1996-01"


def mi(m):
    """'2026-11' -> months since year 0"""
    return int(m[:4]) * 12 + int(m[5:7]) - 1


def mm(i):
    return "%04d-%02d" % (i // 12, i % 12 + 1)


class Grid:
    def __init__(self, last, first=FIRST):
        self.a, self.b = mi(first), mi(last)
        self.n = self.b - self.a + 1
        self.m = [mm(i) for i in range(self.a, self.b + 1)]

    def i(self, m):
        return mi(m) - self.a

    def put(self, d):
        """{month: value} on the grid"""
        x = np.full(self.n, np.nan)
        for m, v in d.items():
            j = mi(m) - self.a
            if 0 <= j < self.n and v is not None and np.isfinite(v):
                x[j] = float(v)
        return x


def last(x):
    k = np.flatnonzero(np.isfinite(x))
    return int(k[-1]) if len(k) else None


def fill(x, n):
    """a quarterly figure stands for the quarter: carried at most n months on"""
    o = x.copy()
    for k in range(1, n + 1):
        y = np.r_[np.full(k, np.nan), x[:-k]]
        o = np.where(np.isfinite(o), o, y)
    return o


def mean3(x):
    o = np.full(len(x), np.nan)
    o[2:] = (x[2:] + x[1:-1] + x[:-2]) / 3
    return o


def change(x, h, how):
    """how: 'diff' in its own points, 'pct' in per cent"""
    o = np.full(len(x), np.nan)
    if h < len(x):
        a, b = x[h:], x[:-h]
        with np.errstate(all="ignore"):
            o[h:] = a - b if how == "diff" else np.where(b > 0, 100 * (a / b - 1), np.nan)
    return o


def pace(x, how, smooth):
    """the reading every test uses: the last three months against the three before"""
    return change(mean3(x) if smooth else x, 3, how)


def known(x, lag):
    """what was out at the end of each month"""
    return x.copy() if not lag else np.r_[np.full(lag, np.nan), x[:-lag]]


def place(x):
    """where the newest value stands in its own past, 0 to 100"""
    v = x[np.isfinite(x)]
    return None if len(v) < 60 else float(100 * (v[:-1] < v[-1]).mean())


def spells(p):
    """-> [(first month below nought, last month, still open)] of a pace, for stretches of three months or more"""
    out, s = [], None
    for i, v in enumerate(p):
        if np.isfinite(v) and v < 0:
            s = i if s is None else s
        elif np.isfinite(v):
            if s is not None and i - s >= 3:
                out.append((s, i - 1, False))
            s = None
    e = last(p)
    if s is not None and e is not None and e - s >= 2:
        out.append((s, e, True))
    return out


def side(p):
    """-> (now: -1 weaker, 1 stronger, index of the month this began) or None"""
    e = last(p)
    if e is None:
        return None
    s = -1 if p[e] < 0 else 1
    i = e
    while i > 0 and np.isfinite(p[i - 1]) and (-1 if p[i - 1] < 0 else 1) == s:
        i -= 1
    return s, i


def falls(days, px, size=.10):
    """S&P 500 falls of a tenth or more from the highest close of the year before: [(top day, bottom day, depth, still open)]. A fall is over
    when the old top is passed again, or when the index has risen a fifth from the low."""
    out, i, n = [], 0, len(px)
    top = 0
    while i < n:
        if px[i] >= px[top] or i - top > 252:
            w = max(0, i - 252)
            top = w + int(np.argmax(px[w:i + 1])) if px[i] < px[top] else i
        if px[i] <= px[top] * (1 - size):
            low = i
            while i < n and px[i] < px[top] and px[i] < px[low] * 1.2:
                low = i if px[i] < px[low] else low
                i += 1
            out.append((days[top], days[low], float(px[low] / px[top] - 1), i >= n))
            top = min(i, n - 1)
            continue
        i += 1
    return out


def ahead_fall(g, days, px, h=12, size=.10):
    """for each month end: did the S&P 500 close a tenth lower within the next h months? nan while the months are not all in"""
    m = np.array([mi(d[:7]) - g.a for d in days])
    o = np.full(g.n, np.nan)
    end = {k: j for j, k in enumerate(m)}
    for t in range(g.n):
        if t in end and t + h in end and t + h < m[-1]:                          # the newest month is still running
            j, k = end[t], end[t + h]
            o[t] = float(px[j + 1:k + 1].min() <= px[j] * (1 - size))
    return o


def ahead_rec(g, rec, h=12):
    """for each month outside a recession: does one start within the next h months?"""
    R = np.zeros(g.n)
    for a, b in rec:
        R[max(0, g.i(a)):max(0, g.i(b) + 1)] = 1
    o = np.full(g.n, np.nan)
    for t in range(g.n - h):
        if not R[t]:
            o[t] = float(R[t + 1:t + 1 + h].any())
    return o


def order(s, y, k):
    """out of 100 pairs of months, one before a fall and one not: how many the reading puts in the right order (50 = a coin)"""
    k = k & np.isfinite(s) & np.isfinite(y)
    a, b = s[k & (y > 0)], s[k & (y == 0)]
    if len(a) < 6 or len(b) < 24:
        return None
    b = np.sort(b)
    return float(100 * ((np.searchsorted(b, a, "left") + np.searchsorted(b, a, "right")) / 2).mean() / len(b))


def shifted(s, y, ks, n=400, seed=7):
    """luck: how often the same reading, slid to another point of history, does at least as well in the worse of the periods. A slide keeps the
    reading's own rhythm, which a shuffle would destroy."""
    real = [order(s, y, k) for k in ks]
    if any(v is None for v in real):
        return None
    j = np.flatnonzero(np.isfinite(s))
    v = s[j[0]:j[-1] + 1]
    rng, hit, done = np.random.default_rng(seed), 0, 0
    if len(v) < 120:
        return None
    for q in rng.integers(24, len(v) - 24, n):
        t = np.full(len(s), np.nan)
        t[j[0]:j[-1] + 1] = np.roll(v, int(q))
        w = [order(t, y, k) for k in ks]
        if all(x is not None for x in w):
            done += 1
            hit += min(w) >= min(real)
    return (hit + 1) / (done + 1) if done >= 100 else None


def lead(p, t, most=24):
    """months of warning at month t: how long the reading, as it was out then, had already said "weaker". 0 = it had not; None = no reading yet"""
    if t >= len(p) or not np.isfinite(p[t]):
        return None
    k = 0
    while k < most and t - k >= 0 and np.isfinite(p[t - k]) and p[t - k] < 0:
        k += 1
    return k


def alarms(p, y, k):
    """each time the reading had said "weaker" for three months running: how many times, how many were followed, what is usual"""
    n = hit = 0
    run = 0
    for i, v in enumerate(p):
        run = run + 1 if np.isfinite(v) and v < 0 else 0
        if run == 3 and k[i] and np.isfinite(y[i]):
            n += 1
            hit += y[i] > 0
    z = y[k & np.isfinite(y) & np.isfinite(p)]
    return {"n": int(n), "hit": int(hit), "usual": round(float(z.mean()), 3) if len(z) else None}


def judge(g, p, fall, rec, tops, starts, corrected=False):
    """the whole record of one reading p (already as known at each month end; below nought = weaker)"""
    i = np.arange(g.n)
    a, b = (i >= g.i(START)) & (i < g.i(SPLIT)), i >= g.i(SPLIT)
    s = -p
    r = {"fall": [order(s, fall, a), order(s, fall, b)], "rec": order(s, rec, i >= 0), "rec2": [order(s, rec, i < g.i("1985-01")), order(s, rec, i >= g.i("1985-01"))], "rec_n": sum(1 for t in starts if lead(p, t) is not None)}
    r["luck"] = shifted(s, fall, [a, b])
    r["rec_luck"] = shifted(s, rec, [i >= 0])
    r["tops"] = [lead(p, t) for t in tops]
    r["starts"] = [lead(p, t) for t in starts]
    r["alarm"] = alarms(p, fall, i >= g.i(START))
    z = p[(i >= g.i(START)) & np.isfinite(p)]
    r["weak"] = round(float((z < 0).mean()), 3) if len(z) else None
    r["v"] = verdict(r)
    if corrected:                                                              # a line corrected and smoothed afterwards always looks wiser than it was: it can lean, never pass
        r["corrected"], r["v"] = True, "leaned" if r["v"] == "led" else r["v"]
    return r


def verdict(r):
    a, b = r["fall"]
    if b is None:
        return "short"
    if a is None:
        return "short"
    if a >= 60 and b >= 60 and r["luck"] is not None and r["luck"] <= .05:
        return "led"
    if a >= 55 and b >= 55:
        return "leaned"
    if a >= 60 and b < 55:
        return "before"
    return "no"


def lead_index(parts, first=120):
    """one index out of many monthly readings, the way the Conference Board joins its ten: each month's move of a part is divided by how much that
    part usually moves (known up to then, never later), the moves are averaged and added up. parts: [(array, how)], how = 'pct', 'diff' or
    'level' (a spread or a survey counts by where it stands). -> (index, the parts' monthly shares in it)"""
    n = len(parts[0][0])
    C = np.full((len(parts), n), np.nan)
    for k, (x, how) in enumerate(parts):
        if how == "pct":
            d = np.full(n, np.nan)
            with np.errstate(all="ignore"):
                d[1:] = 200 * (x[1:] - x[:-1]) / (x[1:] + x[:-1])                # the same size up and down
        elif how == "diff":
            d = change(x, 1, "diff")
        else:
            d = x.copy()
        j = np.flatnonzero(np.isfinite(d))
        for t in range(n):
            z = j[j <= t]
            if len(z) < 60 or not np.isfinite(d[t]):
                continue
            v = np.abs(d[z])
            sd = v[v <= np.quantile(v, .98)].mean() * 1.2533                     # a robust size: one lockdown month must not shrink all later ones
            C[k, t] = np.clip(d[t] / sd, -6, 6) if sd > 0 else np.nan
    m = np.isfinite(C).sum(0)
    want = np.array([max(max(4, len(parts) // 2), .75 * m[max(0, t - 6):t + 1].max()) for t in range(n)])     # a month most parts haven't reported yet is no month
    step = np.where(m >= want, np.nansum(np.where(np.isfinite(C), C, 0), 0) / np.maximum(m, 1), np.nan)
    ok = np.flatnonzero(np.isfinite(step))
    out = np.full(n, np.nan)
    if len(ok):
        out[ok[0]:ok[-1] + 1] = 100 * np.exp(np.cumsum(np.nan_to_num(step[ok[0]:ok[-1] + 1])) / 200)
    return out, C / np.maximum(m, 1) / 2


def share_rising(P):
    """P: one row a country, the pace as known. -> share rising (0 to 100) where at least eight countries have a reading"""
    n = np.isfinite(P).sum(0)
    return np.where(n >= 8, 100 * (np.where(np.isfinite(P), P, -1) > 0).sum(0) / np.maximum(n, 1), np.nan)

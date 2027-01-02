"""crashes - what every ticker of his did before and during the 2008 financial crisis and the Covid crash, and how today compares.

Khalid, 2026-12-27: "Their full name is what its supposed to be. And when i tested them it was against 08 financial crisis and covid crash and
most if tickers if they are in a list its bcs they beling there one way or another".

A ticker has TURNED when it has moved off its best of the last three years by at least one of its own usual 13-week moves, on the side it takes in a
crash, and stands on that side of its own 40-week average. Which side that is comes from the two crashes themselves (a stock falls, a credit spread jumps), so both will always look
good here: the falls in FAIR, and the weeks it stood turned while nothing followed, are the honest test and always stand beside it.
Every figure counts from the week it was published."""
from __future__ import annotations

import numpy as np

import grid as G

STEP, BACK, EDGE, EARLY, GAP, LONG = 1.0, 156, 8, 4, 13, 130                 # the ticker's own usual moves; the weeks a best may lie back; the weeks ahead of the top that count as early
TWO = (("2008", "2007-10-09", "2009-03-09"), ("Covid", "2020-02-19", "2020-03-23"))
FAIR = (("1990", "1990-07-16", "1990-10-11"), ("1998", "1998-07-17", "1998-08-31"), ("2000", "2000-03-24", "2002-10-09"), ("2011", "2011-04-29", "2011-10-03"),
        ("2015", "2015-05-21", "2016-02-11"), ("2018", "2018-09-20", "2018-12-24"), ("2022", "2022-01-03", "2022-10-12"), ("2025", "2025-02-19", "2025-04-08"))
HELD = .5                                              # less than this, against what the same number of weeks usually does to it, and it held still
OFTEN = .4                                             # turned in more weeks than this, it is no warning
SLOW = 200                                             # one figure a year says nothing about weeks


def _roll(X, w, best):
    """The best of the last w weeks (this one counted), row by row; weeks without a figure are passed over."""
    pad = -np.inf if best is np.maximum else np.inf
    A = np.where(np.isfinite(X), X, pad)
    out, k = A.copy(), 1
    while k < w:                                       # doubling: windows of k, then 2k ...
        j = min(k, w - k)
        s = np.full_like(out, pad)
        s[:, j:] = out[:, :-j]
        out = best(out, s)
        k += j
    return np.where(np.isfinite(out), out, np.nan)


def _mean(L, w):
    ok = np.isfinite(L)
    n = np.cumsum(ok, 1, dtype=np.float64)
    s = np.cumsum(np.where(ok, L, 0), 1, dtype=np.float64)
    n[:, w:], s[:, w:] = n[:, w:] - n[:, :-w], s[:, w:] - s[:, :-w]
    with np.errstate(all="ignore"):
        return np.where(n >= .7 * w, s / n, np.nan)


def _usual(L):
    """The usual size of a 13-week move over the ten years up to each week, from a year and a half of them on."""
    c = L - G.shift(L, 13)
    ok = np.isfinite(c)
    q = np.where(ok, c, 0).astype(np.float64)
    n = np.cumsum(ok, 1, dtype=np.float64)
    s = np.cumsum(q * q, 1)
    n0, s0 = np.zeros_like(n), np.zeros_like(s)
    n0[:, 520:], s0[:, 520:] = n[:, :-520], s[:, :-520]
    m, e = n - n0, s - s0
    with np.errstate(all="ignore"):
        return np.where((m >= 39) & (e > 0), np.sqrt(e / m), np.nan).astype(np.float32)


def _drift(x):
    """What it usually gained in a week over the ten years before."""
    k = np.flatnonzero(np.isfinite(x))
    return float(x[k[-1]] - x[k[0]]) / (k[-1] - k[0]) if len(k) > 52 else 0.0


def level(t):
    with np.errstate(all="ignore"):
        L = np.where(np.array([t.rt[s] for s in t.names])[:, None], t.X, np.log(np.where(t.X > 0, t.X, np.nan)))
    return L.astype(np.float32)


class Crashes:
    def __init__(c, t, T):
        g = c.g = t.g
        c.t, c.spx = t, T["spx"]
        L, c.sp = level(t), np.array([t.sp[s] for s in t.names])
        c.L, c.U = L, _usual(L)
        at = lambda d: int(np.searchsorted(g.days, G.dn(d), side="right")) - 1       # the week that holds the day, as far as it had come
        c.at = {n: (at(a), at(b)) for n, a, b in TWO + FAIR if G.dn(a) > g.days[0] and at(b) < g.n - 1}
        n = len(t.names)
        slow = c.sp > SLOW
        wait = np.where(c.sp <= 8, 1, np.where(c.sp <= 45, 6, 17))                    # a monthly figure shows a crash weeks after it
        c.move, c.size = {}, {}
        for k, (a, b) in c.at.items():
            e = np.minimum(b + wait, g.n - 1)
            m = L[np.arange(n), e] - L[:, a]
            run = np.array([_drift(L[i, max(0, a - 520):a + 1]) for i in range(n)])        # a figure that always grows only counts for what it did beyond that
            with np.errstate(all="ignore"):
                z = (m - run * (e - a)) / (c.U[:, a] * np.sqrt(np.maximum(e - a, 4) / 13))
            m[slow], z[slow] = np.nan, np.nan
            c.move[k], c.size[k] = m, z
        # the side it takes: where it went in both; in one alone when it was not there, or stood still, in the other
        s = [np.where(np.abs(c.size[k]) >= HELD, np.sign(c.size[k]), 0) if k in c.size else np.zeros(n) for k, _, _ in TWO]
        s = [np.where(np.isfinite(x), x, 0) for x in s]
        c.side = np.where(s[0] * s[1] >= 0, np.sign(s[0] + s[1]), 0).astype(np.int8)
        c.mixed = s[0] * s[1] < 0
        c.first = s[0].astype(np.int8)
        c.after = [c.at[k][1] + 18 if k in c.at else g.n for k, _, _ in TWO]
        c.seen = [np.isfinite(c.size[k]) if k in c.size else np.zeros(n, bool) for k, _, _ in TWO]
        hi, lo = _roll(L, BACK, np.maximum), _roll(L, BACK, np.minimum)
        up = c.side[:, None] < 0
        edge = np.where(up, _roll(L, BACK - EDGE, np.maximum) < hi, _roll(L, BACK - EDGE, np.minimum) > lo)   # its best lies as far back as we look: a long trend, not a turn
        with np.errstate(all="ignore"):
            far = np.where(up, hi - L, L - lo) / c.U
        far[c.side == 0] = np.nan
        far[slow] = np.nan
        c.far = far
        mean = _mean(L, 40)                                                          # the 40-week average, ten months
        c.known = np.isfinite(far) & np.isfinite(mean)
        with np.errstate(all="ignore"):
            c.on = c.known & (far >= STEP) & (np.where(up, mean - L, L - mean) > 0) & ~edge
        c.lead = {k: c._lead(a) for k, (a, _) in c.at.items()}
        # how often it stood turned in the weeks outside the two crashes and the two years before them
        out = np.ones(g.n, bool)
        for k, _, _ in TWO:
            if k in c.at:
                out[max(0, c.at[k][0] - 26):c.at[k][1] + 1] = False
        c.out = out
        with np.errstate(all="ignore"):
            c.usual = (c.on & out).sum(1) / (c.known & out).sum(1)

    def _lead(c, a):
        """Weeks before the top since when the ticker stood turned (a break of up to GAP weeks counts as one spell), when it still did at the
        top; 0: it had not turned; nan: not there yet."""
        on = c.on[:, max(0, a - LONG):a + 1][:, ::-1]
        out = np.zeros(len(on))
        for i in np.flatnonzero(on[:, 0]):
            k = np.flatnonzero(on[i])
            j = np.flatnonzero(np.diff(k) > GAP)
            w = int(k[j[0]] if len(j) else k[-1])
            out[i] = w if w >= EARLY else 0
        out[~c.known[:, a]] = np.nan
        return out

    def bars(c, i, a):
        """Turned or not from 78 weeks before a day to 26 after, two weeks a bit, as 13 hexadecimal letters."""
        w = np.zeros(104, bool)
        x = c.on[i, max(0, a - 78):a + 26]
        w[max(0, 78 - a):max(0, 78 - a) + len(x)] = x
        return "%013x" % int("".join("1" if w[k] or w[k + 1] else "0" for k in range(0, 104, 2)), 2)

    def vote(c, i, S, good):
        """A row that says nothing by itself, for a subject whose rise is good (1) or bad (-1) news: the way it went in 2008, once that was over, and in both once Covid was."""
        S, quiet = S.copy(), np.abs(S) <= .05
        a, b = c.after
        S[a:b][quiet[a:b]] = -c.first[i] * good
        S[b:][quiet[b:]] = -c.side[i] * good
        return S

    def part(c, i):
        """The part a ticker plays: E early in both, e early in one, W warned in one and never seen the other, C moved with the crashes, S held still, M went two ways, Y too young, F one figure a year."""
        a, b = (c.lead.get(k, np.full(len(c.side), np.nan))[i] for k, _, _ in TWO)
        if c.sp[i] > SLOW:
            return "F"
        if not c.seen[0][i] and not c.seen[1][i]:
            return "Y"
        if c.mixed[i]:
            return "M"
        if c.side[i] == 0:
            return "S"
        if a > 0 and b > 0:
            return "E"
        if a > 0 or b > 0:
            return "e" if np.isfinite(a) and np.isfinite(b) else "W"
        return "C"

    def row(c, i):
        """[part, side, weeks early in 2008, move in 2008, weeks early before Covid, move in Covid, turned now, share of other weeks it stood turned, the other falls: 1 early, 0 not, - not there,
        turned or not around 2008, around Covid, and in the last two years]"""
        rt = c.t.rt[c.t.names[i]]
        o = [c.part(i), int(c.side[i])]
        for k, _, _ in TWO:
            v, m = (c.lead[k][i], c.move[k][i]) if k in c.at else (np.nan, np.nan)
            o += [int(v) if np.isfinite(v) else None, None if not np.isfinite(m) else float("%.3g" % (m if rt else (np.exp(m) - 1) * 100))]
        o += [int(c.on[i, -1]) if c.known[i, -1] else None, None if not np.isfinite(c.usual[i]) else int(round(100 * c.usual[i])),
              "".join("-" if k not in c.lead or not np.isfinite(c.lead[k][i]) else "1" if c.lead[k][i] > 0 else "0" for k, _, _ in FAIR)]
        if c.side[i] and c.sp[i] <= SLOW:
            o += [c.bars(i, c.at[k][0]) if k in c.at and np.isfinite(c.lead[k][i]) else "" for k, _, _ in TWO] + [c.bars(i, c.g.n - 26)]
        return o

    def share(c, m, once=None):
        """The share of a list's tickers that stand turned, week by week (each thing counted once); for a list of under eight, how far they have turned."""
        m = [i for i in (once or m) if c.side[i] != 0]
        if not m:
            return None, None
        k = c.known[m]
        n = k.sum(0)
        need = max(1, .3 * len(m))
        with np.errstate(all="ignore"):
            if len(m) >= 8:
                x, how = 100 * c.on[m].sum(0) / n, "share"
            else:
                x, how = np.where(k, np.clip(np.nan_to_num(c.far[m]), 0, 6), 0).sum(0) / n, "far"
        return np.where(n >= need, x, np.nan), how

    def last_top(c):
        """The S&P 500's last record close week, for laying today beside the two."""
        v = c.spx
        return int(np.nanargmax(np.where(np.isfinite(v), v, -np.inf)))

    def curve(c, x, a, before=78, after=30):
        w = np.full(before + after + 1, np.nan)
        for j, i in enumerate(range(a - before, a + after + 1)):
            if 0 <= i < len(x):
                w[j] = x[i]
        return w

    def later(c, x, fell, gap=26):
        """Outside the two crashes: the separate times the list stood at least as turned as now, how many of them a fall of 10% followed within 26 weeks, and how often it follows any week."""
        now = x[-1]
        ok = c.out & np.isfinite(x) & np.isfinite(fell)
        if not np.isfinite(now) or ok.sum() < 260:
            return None
        hot, times, hit, last = ok & (x >= now), 0, 0, -10 ** 6
        for i in np.flatnonzero(hot):
            if i - last > gap:
                times += 1
                hit += int(fell[i] > 0)
                last = i
        return [times, hit, float("%.3g" % fell[ok].clip(0, 1).mean()), int(c.g.year[np.flatnonzero(ok)[0]])]


def board(c, lists, names, fell):
    """Every ticker of his that turned before both crashes, one line for each thing it is read from, and how many of his lists hold it."""
    t, n = c.t, {}
    for lid, ids in lists.items():
        for k in {t.key.get(s, s) for s in ids if s in t.ix}:
            n[k] = n.get(k, 0) + 1
    plain = lambda s: ("/" in s or "-" in s, t.key.get(s, s) != s, not names.get(s), len(s))                 # a code read from another one never stands for it
    best = {}
    for i, s in enumerate(t.names):
        k = t.key.get(s, s)
        if c.part(i) != "E" or not np.isfinite(c.usual[i]) or c.usual[i] > OFTEN:
            continue
        o = best.get(k)
        if o is None or plain(s) < plain(o):
            best[k] = s
    same = {}                                                    # a yield, its bond and one minus it are one warning: the plainest code stands for them
    for k, s in best.items():
        r = c.row(t.ix[s])
        same.setdefault((r[9], r[10]), []).append([s, names.get(s) or "", n.get(k, 0), r])
    rows = []
    for g in same.values():
        g.sort(key=lambda r: (*plain(r[0])[:3], -r[2], len(r[0])))
        rows.append(g[0][:2] + [sum(r[2] for r in g), g[0][3], len(g)])
    rows.sort(key=lambda r: (-min(r[3][2], r[3][4])))
    every = list(range(len(t.names)))
    d = doc(c, every, t.key, fell)
    d["rows"] = rows
    return d


def doc(c, m, keys, fell):
    """What a list's page draws: the two crashes, the other falls and today laid over each other, and the parts its tickers play."""
    first = {}
    for i in m:
        first.setdefault(keys.get(c.t.names[i], c.t.names[i]), i)
    once = list(first.values())
    x, how = c.share(m, once)
    if x is None or not np.isfinite(x[-104:]).any():
        return None
    r = lambda w: [None if v != v else round(float(v), 0 if how == "share" else 2) for v in w]
    top = c.last_top()
    lines = {k: r(c.curve(x, a)[::2]) for k, (a, _) in c.at.items()}
    lines = {k: v for k, v in lines.items() if sum(q is not None for q in v[:40]) >= 26}
    seen = x[c.out & np.isfinite(x)]
    out = {"how": how, "n": len([i for i in once if c.side[i] != 0]), "now": r([x[-1]])[0], "usual": r([np.median(seen)])[0] if len(seen) else None, "top": c.g.dates[top], "since": c.g.n - 1 - top,
           "lines": lines, "today": r(c.curve(x, top)[::2]), "at": {k: r([x[a]])[0] for k, (a, _) in c.at.items() if np.isfinite(x[a])},
           "later": c.later(x, fell)}
    out["then"] = {k: r([x[a + c.g.n - 1 - top]])[0] for k, (a, _) in c.at.items() if a <= top and np.isfinite(x[a + c.g.n - 1 - top])}      # as many weeks after those tops as today is after the last one
    parts = [c.part(i) for i in once]
    ok = [i for i in once if all(np.isfinite(c.lead[k][i]) for k, _, _ in TWO if k in c.lead) and c.side[i]]
    out["luck"] = [parts.count("E"), len(ok), round(float(np.nansum([c.usual[i] ** 2 for i in ok])), 1)]                    # early in both; how many could have been; how many each one's usual share of turned weeks would give
    out["parts"] = {p: parts.count(p) for p in dict.fromkeys(parts)}
    return out

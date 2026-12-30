"""Seasons of one name: what each calendar month did in every year, how often it repeated, and whether it did so in both halves of its
record.  Pure arithmetic, no network.  Returns are total returns (dividends in, splits out), in percent."""
from __future__ import annotations

import math

MIN_YEARS = 10                 # fewer years of a month than this are shown, never judged
MONTHS = ("January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December")
CELL = ("n", "up", "med", "avg", "gain", "loss", "best", "best_year", "worst", "worst_year", "vs_sp", "beat", "own", "t", "t1", "t2", "last", "avg10", "verdict")
WEEKS = 52


def med(v):
    s = sorted(v)
    n = len(s)
    return None if not n else s[n // 2] if n % 2 else (s[n // 2 - 1] + s[n // 2]) / 2


def mean(v):
    return sum(v) / len(v) if v else None


def tstat(v):
    n = len(v)
    if n < 3:
        return 0.0
    m = sum(v) / n
    sd = math.sqrt(sum((x - m) ** 2 for x in v) / (n - 1))
    return m / (sd / math.sqrt(n)) if sd > 1e-9 else 0.0


def ym(day):
    return int(day[:4]) * 12 + int(day[5:7]) - 1


def label(k):
    return "%04d-%02d" % (k // 12, k % 12 + 1)


def month_returns(rows, first=None):
    """[(day, close with dividends)] ascending -> {month number: percent}; a month counts only when the month before it has a close"""
    last, out = {}, {}
    for d, v in rows:
        last[ym(d)] = v
    for k in sorted(last):
        if k - 1 in last and (first is None or k >= first) and last[k - 1] > 0:
            r = 100 * (last[k] / last[k - 1] - 1)
            if abs(r) <= 400:                              # a five-fold month is a bad print or a split nobody recorded
                out[k] = r
    return out


def week_of(day, doy):
    return min(WEEKS - 1, (doy - 1) // 7)


def doy(day):
    y, m, d = int(day[:4]), int(day[5:7]), int(day[8:10])
    n = (0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334)[m - 1] + d
    return n + (1 if m > 2 and (y % 4 == 0 and (y % 100 != 0 or y % 400 == 0)) else 0)


def weekly(rows):
    """{year: [log move in each of the 52 weeks of the year]}"""
    out, prev = {}, None
    for d, v in rows:
        if prev and prev > 0 and v > 0:
            y = int(d[:4])
            w = out.setdefault(y, [0.0] * WEEKS)
            x = math.log(v / prev)
            if abs(x) < 1.6:
                w[week_of(d, doy(d))] += x
        prev = v
    return out


def path(years, keep):
    """the average year, as a percent from its first day at the end of each week"""
    ys = [years[y] for y in keep if y in years]
    if not ys:
        return None
    c, out = 0.0, []
    for i in range(WEEKS):
        c += sum(y[i] for y in ys) / len(ys)
        out.append(round(100 * (math.exp(c) - 1), 2))
    return out


def verdict(n, t, t1, t2, rule):
    """held: the month beat (or trailed) the name's ordinary month in the first half of its years AND again in the second half.
    once: strong over all years, but one half carries it.  none: no more than chance would leave."""
    if n < MIN_YEARS:
        return "short"
    a, b = rule
    if min(t1, t2) >= b and t >= a:
        return "held_up"
    if max(t1, t2) <= -b and t <= -a:
        return "held_down"
    if t >= 2:
        return "once_up"
    if t <= -2:
        return "once_down"
    return "none"


def rd(x, k=2):
    return None if x is None else round(x, k)


def cells(r, sp, rule):
    """twelve rows of CELL for one name.  r and sp: {month number: percent}"""
    usual = mean(list(r.values()))
    out = []
    for m in range(12):
        ks = sorted(k for k in r if k % 12 == m)
        v = [r[k] for k in ks]
        n = len(v)
        if not n:
            out.append(None)
            continue
        d = [x - usual for x in v]
        half = n - n // 2                                  # the older half is the longer one when the years are odd
        t, t1, t2 = tstat(d), tstat(d[:half]), tstat(d[half:])
        gains, losses = [x for x in v if x > 0], [x for x in v if x <= 0]
        x = [r[k] - sp[k] for k in ks if k in sp]
        hi, lo = max(range(n), key=lambda i: v[i]), min(range(n), key=lambda i: v[i])
        out.append([n, len(gains), rd(med(v)), rd(mean(v)), rd(mean(gains)), rd(mean(losses)), rd(v[hi]), ks[hi] // 12, rd(v[lo]), ks[lo] // 12,
                    rd(mean(x)), sum(1 for q in x if q > 0) if x else None, rd(mean(d)), rd(t), rd(t1), rd(t2), rd(v[-1]), rd(mean(v[-10:])), verdict(n, t, t1, t2, rule)])
    return out


def stretches(r):
    """three months in a row from each calendar month: average, middle, times up, times"""
    out = []
    for m in range(12):
        v = []
        for k in r:
            if k % 12 == m and k + 1 in r and k + 2 in r:
                v.append(100 * ((1 + r[k] / 100) * (1 + r[k + 1] / 100) * (1 + r[k + 2] / 100) - 1))
        out.append([rd(mean(v)), rd(med(v)), sum(1 for x in v if x > 0), len(v)] if v else None)
    return out


def grid(r):
    """[[year, January .. December]] newest first, one decimal"""
    ys = sorted({k // 12 for k in r}, reverse=True)
    return [[y] + [rd(r.get(y * 12 + m), 1) for m in range(12)] for y in ys]

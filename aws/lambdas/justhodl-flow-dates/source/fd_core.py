"""fd_core -- the arithmetic under the dates engine: returns between two sessions, a Treasury return line from yields, and the
one test every claim on the page has to pass. Pure Python, no I/O.

The test. A pattern is judged on two separate stretches, 1996-2010 and 2011 to today. Each time, the average move around the
date is compared with the average of every other stretch of the same length, so "stocks usually rise" never counts as a
pattern. It holds only when both stretches lean the same way and both are too large to be luck (t of 2 or more)."""
import math
from bisect import bisect_right

ERAS = (("early", 1996, 2010), ("late", 2011, 9999))


def r(x, n=2):
    return None if x is None or not math.isfinite(x) else round(x, n)


def mean(v):
    return sum(v) / len(v) if v else None


def sd(v):
    if len(v) < 2:
        return None
    m = mean(v)
    return math.sqrt(sum((x - m) ** 2 for x in v) / (len(v) - 1))


def median(v):
    v = sorted(v)
    n = len(v)
    return None if not n else v[n // 2] if n % 2 else (v[n // 2 - 1] + v[n // 2]) / 2


def quantile(v, q):
    v = sorted(v)
    if not v:
        return None
    p = q * (len(v) - 1)
    i = int(p)
    return v[i] + (v[min(i + 1, len(v) - 1)] - v[i]) * (p - i)


def corr(x, y):
    n = len(x)
    if n < 8:
        return None, None
    mx, my = mean(x), mean(y)
    sxy = sum((a - mx) * (b - my) for a, b in zip(x, y))
    sx, sy = sum((a - mx) ** 2 for a in x), sum((b - my) ** 2 for b in y)
    if sx <= 0 or sy <= 0:
        return None, None
    c = sxy / math.sqrt(sx * sy)
    return c, (c * math.sqrt((n - 2) / (1 - c * c)) if abs(c) < 1 else None)


def ols(X, y):
    """least squares by normal equations; X rows hold their own constant. -> (coefficients, t values, residual sd)"""
    k, n = len(X[0]), len(y)
    A = [[sum(row[i] * row[j] for row in X) for j in range(k)] + [1.0 if i == j else 0.0 for j in range(k)] for i in range(k)]
    for i in range(k):
        p = max(range(i, k), key=lambda q: abs(A[q][i]))
        if abs(A[p][i]) < 1e-14:
            return None
        A[i], A[p] = A[p], A[i]
        d = A[i][i]
        A[i] = [v / d for v in A[i]]
        for q in range(k):
            if q != i and A[q][i]:
                f = A[q][i]
                A[q] = [a - f * b for a, b in zip(A[q], A[i])]
    inv = [row[k:] for row in A]
    xy = [sum(row[i] * v for row, v in zip(X, y)) for i in range(k)]
    b = [sum(inv[i][j] * xy[j] for j in range(k)) for i in range(k)]
    e = [v - sum(c * z for c, z in zip(b, row)) for row, v in zip(X, y)]
    s2 = sum(v * v for v in e) / max(1, n - k)
    return b, [c / math.sqrt(s2 * inv[i][i]) if s2 * inv[i][i] > 0 else None for i, c in enumerate(b)], math.sqrt(s2)


def par_price(coupon, y, years=10.0):
    """price of a semi-annual bond with this coupon at this yield, both in percent, par 1"""
    c, h, n = coupon / 200, y / 200, int(round(years * 2))
    if abs(h) < 1e-9:
        return 1 + c * n
    v = (1 + h) ** -n
    return c * (1 - v) / h + v


def bond_line(yields, days):
    """total return of a 10-year Treasury bought at par each day and sold the next session, from the daily par yield"""
    Y, out, p, prev, last = dict(yields), {}, 100.0, None, None
    for d in days:
        y = Y.get(d)
        if y is not None:
            if prev is not None:
                gap = max(1, (_ord(d) - _ord(last)))
                p *= par_price(prev, y) + prev / 100 * gap / 365.0
            prev, last = y, d
        if prev is not None:
            out[d] = p
    return out


def _ord(iso):
    y, m, d = int(iso[:4]), int(iso[5:7]), int(iso[8:10])
    a = (14 - m) // 12
    yy, mm = y + 4800 - a, m + 12 * a - 3
    return d + (153 * mm + 2) // 5 + 365 * yy + yy // 4 - yy // 100 + yy // 400


class Line:
    """closes on the S&P 500's own sessions; a missing session keeps the last close, never a later one"""

    def __init__(self, rows, days, stale=4):
        have = sorted((d, float(v)) for d, v in rows if v)
        keys, self.v = [d for d, _ in have], []
        pos = {d: i for i, d in enumerate(days)}
        for d in days:
            i = bisect_right(keys, d) - 1
            ok = i >= 0 and (keys[i] == d or _ord(d) - _ord(keys[i]) <= stale)
            self.v.append(have[i][1] if ok else None)
        self.days, self.pos = days, pos

    def ret(self, i, j):
        if i < 0 or j >= len(self.v) or self.v[i] is None or self.v[j] is None:
            return None
        return self.v[j] / self.v[i] - 1

    @property
    def last(self):
        for i in range(len(self.v) - 1, -1, -1):
            if self.v[i] is not None:
                return i
        return None


def spread(a, b):
    return None if a is None or b is None else a - b


def event_test(line, idx, a, b, minus=None):
    """average move from session a to session b around each date, against every stretch of that length in the same years"""
    f = (lambda i: spread(line.ret(i + a, i + b), minus.ret(i + a, i + b))) if minus else (lambda i: line.ret(i + a, i + b))
    out = {}
    for name, y0, y1 in ERAS:
        x = [v for v in (f(i) for i in idx if y0 <= int(line.days[i][:4]) <= y1) if v is not None]
        base = [v for v in (f(i) for i in range(len(line.days)) if y0 <= int(line.days[i][:4]) <= y1) if v is not None]
        if len(x) < 8 or not base:
            out[name] = None
            continue
        s, m, mb = sd(x), mean(x), mean(base)
        out[name] = {"n": len(x), "mean": r(100 * m), "median": r(100 * median(x)), "up": r(100 * sum(v > 0 for v in x) / len(x), 0),
                     "base": r(100 * mb), "base_up": r(100 * sum(v > 0 for v in base) / len(base), 0), "worst": r(100 * min(x), 1), "best": r(100 * max(x), 1),
                     "t": r((m - mb) / (s / math.sqrt(len(x))) if s else None)}
    out["verdict"] = verdict((out["early"] or {}).get("t"), (out["late"] or {}).get("t"))
    return out


def verdict(t1, t2, bar=2.0):
    """holds: both stretches lean the same way and both clear the bar; one stretch only; or nothing"""
    if t1 is None and t2 is None:
        return "too_short"
    if t1 is None or t2 is None:
        return "one_period" if abs(t1 if t2 is None else t2) >= bar else "no_edge"
    if t1 * t2 > 0 and min(abs(t1), abs(t2)) >= bar:
        return "holds"
    return "one_period" if max(abs(t1), abs(t2)) >= bar else "no_edge"

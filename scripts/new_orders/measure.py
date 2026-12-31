"""What a new orders figure says: growing or shrinking, speeding up or slowing, and where that stands in its own history.  Pure sums, no network.

amt  an amount or an index of orders: read as the change of the last three months on the same three a year earlier, per cent
bal  a survey balance (more factories with rising or full orders less the others): read as it stands, three-month average, 0 = no change
idx  a survey index where 50 = no change: read as its distance from 50, three-month average
lvl  a balance about how full the order books are: factories nearly always answer "thin", so it is read against its own average since the start"""
import math

import numpy as np

Y0 = 1910


def at(m):
    return (int(m[:4]) - Y0) * 12 + int(m[5:7]) - 1


def month(i):
    return "%d-%02d" % (Y0 + i // 12, i % 12 + 1)


N = at("2060-12") + 1


def line(d):
    """{month: value} -> array on the one calendar; a quarterly series stays on its quarters' last months"""
    x = np.full(N, np.nan)
    for m, v in (d or {}).items():
        if v is not None:
            x[at(m)] = v
    return x


def last(x):
    i = np.nonzero(np.isfinite(x))[0]
    return int(i[-1]) if len(i) else None


def gap(x):
    """1 for a monthly series, 3 for a quarterly one"""
    i = np.nonzero(np.isfinite(x))[0][-13:]
    return 3 if len(i) > 3 and np.median(np.diff(i)) == 3 else 1


def held(x, most=3):
    """a quarter's figure stands until the next one"""
    y = x.copy()
    for k in range(1, most):
        s = np.r_[np.full(k, np.nan), x[:-k]]
        y = np.where(np.isnan(y), s, y)
    return y


def mean3(x):
    """three-month average; two of three months are enough"""
    s = np.stack([x, np.r_[np.nan, x[:-1]], np.r_[np.nan, np.nan, x[:-2]]])
    n = np.isfinite(s).sum(0)
    with np.errstate(invalid="ignore"):
        return np.where((n >= 2) & np.isfinite(x), np.nansum(s, 0) / np.maximum(n, 1), np.nan)


def ago(x, k):
    return np.r_[np.full(k, np.nan), x[:-k]]


def yoy(x):
    a = ago(x, 12)
    with np.errstate(invalid="ignore", divide="ignore"):
        return np.where(a > 0, 100 * (x / a - 1), np.nan)


def reading(x, kind):
    """the one line a gauge is judged by"""
    q = gap(x) == 3
    s = x if q else mean3(x)
    if kind == "amt":
        return yoy(s)
    if kind == "idx":
        return s - 50
    if kind == "lvl":
        return s - np.nanmean(x)
    return s


def place(x, i=None, since=None):
    """0 = the lowest of its own history to that month, 100 = the highest"""
    i = last(x) if i is None else i
    v = x[(at(since) if since else 0):i + 1]
    v = v[np.isfinite(v)]
    return None if len(v) < 24 or not math.isfinite(x[i]) else float(100 * ((v < x[i]).sum() + .5 * ((v == x[i]).sum() - 1)) / max(1, len(v) - 1))


PHASE = {"up_fast": "Growing and speeding up", "up_slow": "Growing but slowing", "down_less": "Shrinking, but less than before", "down_fast": "Shrinking and getting worse"}


def phase(r, i=None):
    """by the sign of the reading and of its change over three months"""
    i = last(r) if i is None else i
    if i is None or not math.isfinite(r[i]):
        return None
    before = r[i - 3]
    if not math.isfinite(before):
        return None
    return ("up_fast" if r[i] >= before else "up_slow") if r[i] > 0 else ("down_less" if r[i] >= before else "down_fast")


def ratio(a, b):
    with np.errstate(invalid="ignore", divide="ignore"):
        return np.where(b > 0, a / b, np.nan)


def facts(x, kind, since="1996-01"):
    """the figures one row of a table needs"""
    i = last(x)
    r = reading(x, kind)
    j = last(r)
    if i is None or j is None:
        return None
    g = gap(x)
    out = {"m": month(i), "v": x[i], "r": r[j], "r_m": month(j), "ph": phase(r, j), "pct": place(r, j), "from": month(int(np.nonzero(np.isfinite(x))[0][0])), "q": g == 3}
    out["r3"], out["r12"] = r[j - 3], r[j - 12]
    if kind == "amt":
        out["y1"] = yoy(x)[i]
        p = x[i - g]
        out["m1"] = 100 * (x[i] / p - 1) if p and math.isfinite(p) else None
    else:
        out["y1"], out["m1"] = x[i] - x[i - 12], x[i] - x[i - g]
    return {k: (None if isinstance(v, float) and not math.isfinite(v) else v) for k, v in out.items()}


def shares(parts, total):
    """how many points of the total's yearly change each part brings; the rest is what is left"""
    s, t = {k: mean3(v) for k, v in parts.items()}, mean3(total)
    i = min(last(v) for v in list(s.values()) + [t])
    d = {k: 100 * (v[i] - v[i - 12]) / t[i - 12] for k, v in s.items()}
    whole = 100 * (t[i] / t[i - 12] - 1)
    return month(i), whole, d, whole - sum(d.values())

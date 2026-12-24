"""features - the readings laid out day by day, each scaled by its own past only."""
from __future__ import annotations

import numpy as np

import series as Q

START = "1993-01-08"
MIN_PAST = 104          # weeks of its own past a reading needs before it is scaled
LOOK = (28, 91, 364)
CLIP = 4.0


def grid(as_of, start=START):
    """every Friday from `start`, then the day itself."""
    a, b = Q.dn(start), Q.dn(as_of)
    g = np.arange(a, b + 1, 7)
    return g if g[-1] == b else np.append(g, b)


def with_newest(days, horizons=(28, 91)):
    """the days whose outcome became known only today join the lessons, so there is something new to learn every day."""
    return np.unique(np.append(days, [days[-1] - h for h in horizons]))


def expanding(x):
    """mean and spread of each column up to and including each row (nan ignored)."""
    ok = np.isfinite(x)
    v = np.where(ok, x, 0.0)
    n = np.cumsum(ok, axis=0)
    with np.errstate(all="ignore"):
        m = np.cumsum(v, axis=0) / n
        sd = np.sqrt(np.maximum(np.cumsum(v * v, axis=0) / n - m * m, 0))
    return n, m, sd


def scaled(x, center=True):
    n, m, sd = expanding(x)
    with np.errstate(all="ignore"):
        z = (x - (m if center else 0)) / sd
    z[(n < MIN_PAST) | ~np.isfinite(z)] = np.nan
    return np.clip(z, -CLIP, CLIP)


def pricelike(s):
    return s.kind == "price" or (len(s.v) and s.v.min() > 0 and s.v.max() / s.v.min() > 6 and s.group != "volatility")


def stale_days(s):
    if len(s.t) < 3:
        return 60
    step = float(np.median(np.diff(s.t[-60:])))
    return int(max(21, 3.2 * step + 14))


def layout(ser, days):
    """-> (matrix rows=days, columns=[(series id, transform)])."""
    cols, names = [], []
    for sid in sorted(ser):
        s = ser[sid]
        st = stale_days(s)
        f = (lambda d, s=s, st=st: np.log(np.maximum(s.at(d, st), 1e-12))) if pricelike(s) else (lambda d, s=s, st=st: s.at(d, st))
        now = f(days)
        if not pricelike(s):
            cols.append(scaled(now[:, None])[:, 0])
            names.append((sid, "level"))
        for k in LOOK:
            cols.append(scaled((now - f(days - k))[:, None], center=False)[:, 0])
            names.append((sid, "chg%d" % k))
    X = np.column_stack(cols).astype(np.float32)
    keep = [i for i in range(X.shape[1]) if np.isfinite(X[:, i]).sum() > 250 and np.nanstd(X[:, i]) > 1e-6 and np.isfinite(X[-1, i])]
    return X[:, keep], [names[i] for i in keep]


def fwd(px, days, h):
    """return from the first close known on each day to the close h days on (nan while it is still to come)."""
    s = Q.Series("p", "", "", "", px)
    a, b = s.at(days, 12), s.at(days + h, 12)
    r = b / a - 1
    r[days + h > s.t[-1]] = np.nan
    return r


def ahead(px, days, h):
    """(worst fall from the day's close, spread of daily moves a year) over the h days after each day."""
    t = np.array([Q.dn(d) for d, _ in px])
    v = np.array([p for _, p in px])
    lr = np.append(0, np.diff(np.log(v)))
    dd, rv = np.full(len(days), np.nan), np.full(len(days), np.nan)
    for i, d in enumerate(days):
        if d + h > t[-1] or d < t[0]:
            continue
        a, b = np.searchsorted(t, d, "right") - 1, np.searchsorted(t, d + h, "right")
        if b - a > 5:
            dd[i] = v[a + 1:b].min() / v[a] - 1
            rv[i] = np.sqrt(np.mean(lr[a + 1:b] ** 2) * 252)
    return dd, rv


def past_vol(px, days, n):
    t = np.array([Q.dn(d) for d, _ in px])
    lr = np.append(0, np.diff(np.log(np.array([p for _, p in px]))))
    c = np.append(0, np.cumsum(lr * lr))
    j = np.searchsorted(t, days, "right")
    ok = j > n
    return np.where(ok, np.sqrt(np.maximum(c[j] - c[np.maximum(j - n, 0)], 0) / n * 252), np.nan)

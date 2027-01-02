"""together - do the gauges call the S&P 500 better all together than the best of them alone? Asked with the record's own five questions.

Three ways, the ones professionals use: the plain average of all of them (the forecast combination of Rapach, Strauss and Zhou), the average
of those that were right more often than not on 1996-2010, and each weighted by its own record as it stood on every New Year's Day.
A combined reading goes on the chart only if it beats the best single gauges on the years since 2011. In December 2026 none did."""
from __future__ import annotations

import warnings

import numpy as np

import gauges as G
import record as R
import trial as T


def order(h, y, binary, a, b, days):
    k = np.isfinite(h) & np.isfinite(y) & (days >= a) & (days < b)
    return T.order(h[k], y[k], binary) if k.sum() > 1000 else np.nan


def mix(X, W, least):
    """the weighted average on each day, where at least `least` gauges speak."""
    ok = np.isfinite(X) & (W > 0)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        out = (np.where(ok, X, 0) * W).sum(0) / np.where(ok, W, 0).sum(0)
    out[ok.sum(0) < least] = np.nan
    return out


def together(hopes, px, days):
    X, a, b, out = np.array(hopes), G.dn(T.START), G.dn(T.SPLIT), {}
    for q, n in R.ASK.items():
        bi = q == "fall"
        y = T.outcome(px, {"what": "fall10" if bi else "up", "n": n})
        y = 1 - y if bi else y
        reach = n * 7 // 5 + 5                                           # an outcome is known only once its months have passed
        o = np.nan_to_num(np.array([order(x, y, bi, a, b - reach, days) for x in X]), nan=50.0)
        W = np.zeros(X.shape)
        for year in range(2003, int(G.ds(days[-1])[:4]) + 1):
            t = G.dn("%d-01-01" % year)
            w = np.nan_to_num(np.array([order(x, y, bi, a, t - reach, days) for x in X]), nan=50.0)
            W[:, (days >= t) & (days < G.dn("%d-01-01" % (year + 1)))] = np.maximum(w - 52, 0)[:, None]
        ways = {"all": mix(X, np.ones(X.shape), 10), "worked": mix(X, np.where(o >= 54, 1.0, 0)[:, None] * np.ones(X.shape), 3), "record": mix(X, W, 3)}
        out[q] = {}
        for k, h in ways.items():
            r = T.judge(100 - h if bi else h, px, days, {"what": "fall10" if bi else "up", "n": n, "dir": 1}, b, a)
            out[q][k] = [(r[s] or {}).get("order") for s in ("early", "late")] + [(r["late"] or {}).get("p")]
    return out

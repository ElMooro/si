"""shards - the weekly line of every live ticker, so that a click on any of them opens a chart that draws (his words, 2026-12-26: "when i
click on any tickers it should pop up in full chart"). The chart reads a ticker from its own sources first; these lines step in where the
chart has none, is too slow, or where the ticker is read from a match, a fund or a count of ours.

256 files, data/watch-barometers/s/<nn>.json: {ticker: {n: name, u: unit, k: kind, h: where it is read, d: [first day, then steps], v: values}}.
kind s: read from a match, or counted here; c: closes only; f: the chart has full bars of its own."""
from __future__ import annotations

import numpy as np

import grid as G

DIR = "data/watch-barometers/s/"
FULL = {"sharadar", "fmp", "yahoo", "polygon"}


def slot(s):
    """The file a ticker is in; jh-chart-own.js counts the same way."""
    h = 0
    for ch in s:
        h = (h * 31 + ord(ch)) & 0xFFFFFFFF
    return h % 256


def build(t, S, bank, facts):
    out = [{} for _ in range(256)]
    for s in t.names:
        f = facts.get(s) or {}
        h = S.get(s)
        if h is not None:
            d, v = G.changed(h[0], h[1], h[2])
        else:                                                       # a formula of his: worked out on the weekly grid
            v = t.X[t.ix[s]]
            k = np.isfinite(v)
            d, v = t.g.days[k], v[k]
        v = np.asarray(v, float)
        k = np.isfinite(v)
        d, v = np.asarray(d)[k], v[k]
        if len(d) < 8:
            continue
        step = np.diff(d)
        keep = np.concatenate([[True], step > 0])
        d, v = d[keep], v[keep]
        m = bank.m.get(s) or {}
        kind = "s" if f.get("how") else "f" if (m.get("p") or "") in FULL else "c"
        out[slot(s)][s] = {"n": f.get("name") or "", "u": m.get("unit") or "", "k": kind, "h": f.get("by") or "", "d": [int(d[0]), *(int(x) for x in np.diff(d))], "v": [float("%.6g" % x) for x in v]}
    return out

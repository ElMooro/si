"""record - how each gauge did on past S&P 500 moves, by the same test as every indicator on the chart (scripts/khalid_ind/trial.py).

Five questions, the same for all and fixed before looking: is the S&P 500 higher after 1, 3, 6 and 12 months the more hopeful the reading
is, and does it fall 10% or more within six months more often after the least hopeful ones. Asked on 1996-2010 and again on 2011 to today,
with readings only from the day they were out. A score is out of 100 pairs of days how many the gauge puts in the right order: 50 is a coin.
Luck is counted over every question asked of every gauge in the box, the ones that came to nothing too."""
from __future__ import annotations

import os
import sys

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.join(os.path.dirname(HERE), "khalid_ind")]
import gauges as G  # noqa: E402
import trial as T  # noqa: E402

ASK = {"1m": 21, "3m": 63, "6m": 126, "12m": 252, "fall": 126}
UPS = ("1m", "3m", "6m", "12m")


def hopeful(g, days):
    """a gauge on the market's own days: 0 to 100, 100 = as hopeful as it has ever been; nothing once its last reading is stale."""
    p = g.get("judge") or g["p"]
    q = G.place(p)
    out = np.full(len(days), np.nan)
    if not q:
        return out
    k, v = np.array([a for a, _ in q]), np.array([b for _, b in q])
    i = np.searchsorted(k, days, "right") - 1
    ok = (i >= 0) & (days - k[np.maximum(i, 0)] <= (200 if len(p) < 400 else 60))
    out[ok] = v[i[ok]]
    return out if g["up"] > 0 else 100 - out


def ask(h, px, days):
    """-> {question: [order to 2010, order since, luck to 2010, luck since, after its strongest fifth, usual, verdict-ready pair]}"""
    a, b, out = G.dn(T.SPLIT), G.dn(T.START), {}
    for q, n in ASK.items():
        r = T.judge(100 - h if q == "fall" else h, px, days, {"what": "fall10" if q == "fall" else "up", "n": n, "dir": 1}, a, b)
        out[q] = r
    return out


def judge(items, px, days, earlier=None):
    """items: {id: gauge}. earlier: {id: {question: result}} of gauges judged before. -> (scores, tried, best)"""
    R = dict(earlier or {})
    for i, g in items.items():
        R[i] = ask(hopeful(g, days), px, days)
    ps = [(r[q]["late"] or {}).get("p") for r in R.values() for q in ASK]
    cut, S = T.bar(ps), {}
    for i, r in R.items():
        q, v = {}, {}
        for k in ASK:
            e, l = r[k]["early"] or {}, r[k]["late"] or {}
            v[k] = T.verdict(r[k], cut)
            q[k] = [e.get("order"), l.get("order"), e.get("p"), l.get("p"), l.get("high"), l.get("usual"), l.get("times"), v[k]]
        good = lambda k: v[k] in ("edge", "held") or v[k] == "hint" and (q[k][2] is None or q[k][2] <= .30)      # noqa: E731
        ups = [k for k in UPS if v[k] == "hint" and q[k][2] is not None and q[k][2] <= .30]
        top = "edge" if "edge" in v.values() else "held" if "held" in v.values() else "leaned" if len(ups) >= 2 else ""
        S[i] = {"q": q, "v": top or ("hint" if any(good(k) for k in ASK) else "short" if all(x == "short" or x == "none" and q[k][0] is None for k, x in v.items()) else "none")}
    rank = {"edge": 0, "held": 1, "leaned": 2}
    mid = lambda i: -max(min(z[0] or 0, z[1] or 0) for z in S[i]["q"].values() if z[7] in ("edge", "held", "hint"))      # noqa: E731
    best = sorted((i for i in S if S[i]["v"] in rank), key=lambda i: (rank[S[i]["v"]], mid(i)))
    return S, len(ps), best

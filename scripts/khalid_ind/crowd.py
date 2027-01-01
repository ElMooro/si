#!/usr/bin/env python3
"""crowd - each evening, once the day's prices of all US stocks are in: which stocks show one of the lessons of Khalid's videos now
(lessons.py), and the three readings of the whole crowd that warned of falls (the last quarter's leaders breaking, breakouts that fail,
volume going to down days). It reads the last 440 day files of the private bank, about a cent of transfer, and only when a new day is there.
Writes data/khalid-indicators/lessons.json (names, days, changes since; no licensed price) and its own history in the private bucket."""
from __future__ import annotations

import multiprocessing as mp
import sys
import time

import numpy as np

import lessons as LS
import lessons_record as LR
import tape as TP

BACK, RECENT, MOST = 440, 10, 40
_G = {}


def one(items):
    nd, fl, M = _G["nd"], _G["fl"], _G["M"]
    hits, cr, strong = [], {k: np.zeros((2, nd)) for k in LS.CROWD}, 0
    for t in items:
        g, P = _G["T"][t]
        n = len(P["c"])
        if n < 300:
            continue
        B = TP.base(P)
        day = np.arange(g, g + n)
        ok = (np.arange(n) >= 260) & (B["adv"] >= fl[day]) & ~B["bad"] & (P["d"] > 0)
        for k, (a, b) in LS.crowd(B, ok).items():
            cr[k][0][day] += a
            cr[k][1][day] += b
        if day[-1] < nd - 1 or not ok[-1]:
            continue                                                     # not trading today, or too thin
        for s, v in LS.signs(B, LR.place(None, M, g, n)).items():
            v = v[(v >= n - RECENT) & ok[v]]
            if len(v):
                i = int(v[-1])
                hits.append((s, t, int(day[i]), round(float(B["c"][-1] / B["c"][i] - 1) * 100, 1), float(B["adv"][-1])))
    return hits, cr


def flags(px):
    """the S&P 500's state on each day as one figure: 1 above its 200-day average, 2 at a six-month high, 4 at a two-month low"""
    M = LS.market(px)
    return "".join(str(int(a) + 2 * int(b) + 4 * int(c)) for a, b, c in zip(M["up"], M["high"], M["low"]))


def series(hist, k):
    """one of the crowd's readings for the gauges: a five-day average of its share, from the first days with thirty names on"""
    a, b = np.array(hist[k][0], float), np.array(hist[k][1], float)
    v = np.where(b >= 30, a / np.maximum(b, 1) * 100, np.nan)
    m = TP.mean(np.where(np.isfinite(v), v, 0), 5)
    good = TP.low(np.isfinite(v).astype(float), 5) > 0
    return [(d, float(x)) for d, x, g in zip(hist["days"], m, good) if g]


def main():
    import load as L
    import series as Q
    import sources as Z
    dry, t0 = "dry" in sys.argv, time.time()
    hist, rec = L.private(L.PRIV + "crowd.json"), L.private(L.PRIV + "signs-record.json")
    if not hist or not rec:
        raise SystemExit("the long record has to be made first: lessons_record.py")
    newest = TP.day_keys("sep", time.gmtime().tm_year - 1)[-1][-18:-8]
    was = L.private(L.PRIV + "crowd-state.json")
    if was.get("as_of") == newest and was.get("v") == 2 and not dry and "force" not in sys.argv:
        print("nothing new since", newest)
        return
    days, T = TP.load(BACK)
    names = LR.who()
    T = {t: v for t, v in T.items() if names.get(t, (False,))[0]}
    px = LR.index(days)
    assert np.isfinite(px[-252:]).all(), "the S&P 500 has holes"
    _G.update(nd=len(days), fl=TP.floors(days), M=LS.market(px), T=T)
    ts = sorted(T)
    with mp.get_context("fork").Pool(4) as p:
        res = p.map(one, [ts[i::32] for i in range(32)], chunksize=1)
    at = {d: i for i, d in enumerate(days)}
    cr = {k: [sum(c[k][j] for _, c in res) for j in (0, 1)] for k in LS.CROWD}
    share = lambda h, k, i: h[k][0][i] / max(h[k][1][i], 1) * 100  # noqa: E731
    both = [i for i, d in enumerate(hist["days"]) if d in at][-15:]
    gap = {k: round(max([abs(share(hist, k, i) - share(cr, k, at[hist["days"][i]])) for i in both] or [0]), 2) for k in LS.CROWD}
    print("sessions", len(days), "stocks", len(T), "days held against the long record:", len(both), "largest gap in points", gap)
    assert both and max(gap.values()) < 3, "the readings no longer agree with the long record"
    for i, d in enumerate(days):
        if d > hist["days"][-1]:
            hist["days"].append(d)
            for k in LS.CROWD:
                for j in (0, 1):
                    hist[k][j].append(int(cr[k][j][i]))
    now = {s: [] for s in LS.SIGNS}
    for s, t, d, chg, adv in sorted((h for a, _ in res for h in a), key=lambda h: -h[4]):
        now[s].append([t, names[t][2][:40], names[t][1], Q.dn(days[d]), chg])
    bars = [(d, v) for d, v in Z.clean(Z.bank(*{a[0]: a for a in Z.ASSETS}["SPY"][3:5]))]
    bars = [(Q.dn(d) if isinstance(d, str) else int(d), v) for d, v in bars]
    d0 = [d for d, _ in bars]
    doc = {"version": 1, "as_of": days[-1], "from": rec["from"], "stocks": rec["stocks"], "tried": LS.TRIED, "signs": {s: dict(name=LS.SIGNS[s][0], side=LS.SIGNS[s][1], what=LS.SIGNS[s][2], span=LS.SIGNS[s][3], **rec["signs"][s]) for s in LS.SIGNS},
           "failed": [{"name": a, "of": b} for a, b in LS.FAILED], "count": {s: len(v) for s, v in now.items()}, "now": {s: v[:MOST] for s, v in now.items()},
           "names": " ".join(t for t in ts if T[t][0] + len(T[t][1]["c"]) == len(days)),
           "market": {"up": bool(_G["M"]["up"][-1]), "ten": [Q.dn(days[-RECENT]), round(float(px[-1] / px[-RECENT] - 1) * 100, 1)], "d0": d0[0], "gap": [0] + [int(x) for x in np.diff(d0)], "is": flags(np.array([v for _, v in bars]))}}
    print("showing now", doc["count"], "the S&P 500 above its average:", doc["market"]["up"], {k: round(series(hist, k)[-1][1], 1) for k in LS.CROWD}, "seconds", round(time.time() - t0))
    if not dry:
        L.put(L.PRIV + "crowd.json", hist, private=True)
        L.put(L.PUB[1] + "lessons.json", doc)
        L.put(L.PRIV + "crowd-state.json", {"as_of": days[-1], "v": 2}, private=True)


if __name__ == "__main__":
    main()

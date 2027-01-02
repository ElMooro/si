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

import groups as GR
import lessons as LS
import lessons_record as LR
import tape as TP

BACK, RECENT, MOST = 440, 10, 40
_G = {}


def one(items):
    nd, fl, M = _G["nd"], _G["fl"], _G["M"]
    hits, cr, six = [], {k: np.zeros((2, nd)) for k in LS.CROWD}, []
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
        six.append((t, float(B["c"][-1] / B["c"][-1 - GR.BACK] - 1), float(B["adv"][-1])))
        for s, v in LS.signs(B, LR.place(None, M, g, n)).items():
            v = v[(v >= n - RECENT) & ok[v]]
            if len(v):
                i = int(v[-1])
                hits.append((s, t, int(day[i]), round(float(B["c"][-1] / B["c"][i] - 1) * 100, 1), float(B["adv"][-1])))
    return hits, cr, six


def flags(px):
    """the S&P 500's state on each day as one figure: 1 above its 200-day average, 2 at a six-month high, 4 at a two-month low"""
    M = LS.market(px)
    return "".join(str(int(a) + 2 * int(b) + 4 * int(c)) for a, b, c in zip(M["up"], M["high"], M["low"]))


def series(hist, k):
    """one of the crowd's readings for the gauges: a five-day average of its share, from the first days with thirty names on"""
    if k == "split":                                                     # many stocks at a one-year high and many at a one-year low at once: the smaller of the two shares, ten days
        n = np.array(hist["hi"][1], float)
        m = np.minimum(*(TP.mean(np.array(hist[q][0], float) / np.maximum(n, 1) * 100, 10) for q in ("hi", "lo")))
        good = TP.low((n >= 300).astype(float), 10) > 0
        return [(d, float(x)) for d, x, g in zip(hist["days"], m, good) if g]
    a, b = np.array(hist[k][0], float), np.array(hist[k][1], float)
    v = np.where(b >= 30, a / np.maximum(b, 1) * 100, np.nan)
    m = TP.mean(np.where(np.isfinite(v), v, 0), 5)
    good = TP.low(np.isfinite(v).astype(float), 5) > 0
    return [(d, float(x)) for d, x, g in zip(hist["days"], m, good) if g]


def groups(held, six, names, days, px, rec, up):
    """today's groups on top of the weekly record (held, changed in place) -> the page's document, and one file of history per group"""
    from datetime import date
    kinds = held["groups"]
    at = {k: i for i, k in enumerate(kinds)}
    for t, _, _ in six:
        k = names[t][1]
        if k not in at and k not in GR.SKIP:
            at[k] = len(kinds)
            kinds.append(k)
    g = np.array([at.get(names[t][1], -1) for t, _, _ in six])
    r6, adv = np.array([h[1] for h in six]), np.array([h[2] for h in six])
    a, (gs, pl) = GR.grade(g, r6, len(kinds))
    week = lambda d: date.fromisoformat(d).isocalendar()[:2]  # noqa: E731
    if week(held["days"][-1]) == week(days[-1]):
        held["days"].pop(), held["rows"].pop()
    held["days"].append(days[-1])
    held["rows"].append(GR.row(a))
    past = lambda q, k: held["rows"][-1 - k][q][2] if len(held["rows"]) > k and q < len(held["rows"][-1 - k]) and held["rows"][-1 - k][q] else None  # noqa: E731
    who = lambda m, best: [[six[i][0], names[six[i][0]][2][:40], round(six[i][1] * 100, 1)] for i in sorted(np.flatnonzero(m), key=lambda i: -r6[i] if best else r6[i])[:6]]  # noqa: E731
    rows = []
    for q in np.flatnonzero(np.isfinite(a[2])):
        m = (g == q)
        rows.append({"id": int(q), "name": kinds[q], "n": int(a[0][q]), "s": GR.num(a[2][q], 0), "year": past(q, 52), "avg": GR.num(a[1][q] * 100, 1), "lead": who(m & (pl >= .7), True), "trail": who(m & (pl <= .3), False)})
    rows.sort(key=lambda z: -z["s"])
    for i, z in enumerate(rows):
        z["rank"] = i + 1
    rank = {z["id"]: z["rank"] for z in rows}
    kind = np.where(GR.leads(gs, pl), 1, np.where(GR.trails(gs, pl), -1, 0))
    doc = {"version": 1, "as_of": days[-1], "up": up, "spx": round(float(px[-1] / px[-1 - GR.BACK] - 1) * 100, 1), "groups": rows, "record": rec, "count": {"lead": int((kind == 1).sum()), "trail": int((kind == -1).sum())},
           "of": " ".join("%s:%d" % (six[i][0], g[i]) for i in range(len(six)) if g[i] in rank), "by": {six[i][0]: [rank[g[i]], int(round(pl[i] * 100)), int(kind[i])] for i in range(len(six)) if g[i] in rank}}
    per, start = {}, date(1970, 1, 1)
    dn = [(date.fromisoformat(d) - start).days for d in held["days"]]
    for z in rows:
        q = z["id"]
        v = [(d, w[q]) for d, w in zip(dn, held["rows"]) if q < len(w) and w[q]]
        per[q] = {"name": z["name"], "as_of": days[-1], "d": [v[0][0]] + [int(b[0] - a_[0]) for a_, b in zip(v, v[1:])], "s": [w[2] for _, w in v], "avg": [w[1] for _, w in v], "hi": [w[3] for _, w in v], "lo": [w[4] for _, w in v]}
    return doc, per


def main():
    import load as L
    import series as Q
    import sources as Z
    dry, t0 = "dry" in sys.argv, time.time()
    hist, rec = L.private(L.PRIV + "crowd.json"), L.private(L.PRIV + "signs-record.json")
    if not hist or not rec or "hi" not in hist:
        raise SystemExit("the long record has to be made first: lessons_record.py")
    newest = TP.day_keys("sep", time.gmtime().tm_year - 1)[-1][-18:-8]
    was = L.private(L.PRIV + "crowd-state.json")
    if was.get("as_of") == newest and was.get("v") == 3 and not dry and "force" not in sys.argv:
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
    cr = {k: [sum(c[k][j] for _, c, _ in res) for j in (0, 1)] for k in LS.CROWD}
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
    for s, t, d, chg, adv in sorted((h for a, _, _ in res for h in a), key=lambda h: -h[4]):
        now[s].append([t, names[t][2][:40], names[t][1], Q.dn(days[d]), chg])
    held = L.private(L.PRIV + "groups-history.json")
    grp, per = groups(held, [h for _, _, a in res for h in a], names, days, px, L.private(L.PRIV + "groups-record.json"), bool(_G["M"]["up"][-1]))
    for v in now.values():
        for h in v:
            h.append(grp["by"].get(h[0]))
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
        L.put(L.PRIV + "groups-history.json", held, private=True)
        L.put(L.PUB[1] + "groups.json", {k: v for k, v in grp.items() if k != "by"})
        for q, f in per.items():
            L.put("%sgroup-%d.json" % (L.PUB[1], q), f)
        L.put(L.PRIV + "crowd-state.json", {"as_of": days[-1], "v": 3}, private=True)


if __name__ == "__main__":
    main()

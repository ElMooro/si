#!/usr/bin/env python3
"""lessons_record - the long test behind lessons.py: every sign on every well traded US stock since 1998 (and on funds), against the stocks
of the same day with the same swings and 12-month rise; the same signs as money; and the crowd's readings day by day. Run by hand (args
"record" of the Khalid indicators workflow): it reads about 2 GB of the private bank. Writes signs-record.json (counts and averages only)
and the crowd's history into the private bucket."""
from __future__ import annotations

import json
import math
import multiprocessing as mp
import os
import sys
import time

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.join(os.path.dirname(HERE), "market_ai")]
import lessons as LS  # noqa: E402
import tape as TP  # noqa: E402
import groups as GR  # noqa: E402

SPANS, CUT, HOLD, COST = {"m1": 21, "m3": 63, "m6": 126}, "2011-01-01", 63, .0015
_G = {}


def who():
    """{ticker: (common share?, industry, name)}"""
    d = json.loads(TP.raw("sharadar-bank/tickers.json.gz"))
    C = {n: i for i, n in enumerate(d["columns"])}
    return {r[C["ticker"]]: ("Common Stock" in (r[C["category"]] or "") and "Warrant" not in (r[C["category"]] or ""), r[C["industry"]] or "", r[C["name"]] or "") for r in d["rows"] if r[C["table"]] == "SEP"}


def index(days):
    """the S&P 500 as the fund SPY with dividends, on the tape's days"""
    import sources as Z                                                  # scripts/market_ai, read only
    import series as Q
    row = {a[0]: a for a in Z.ASSETS}["SPY"]
    p = {Q.ds(d) if not isinstance(d, str) else d: v for d, v in Z.clean(Z.bank(*row[3:5]))}
    out, last = np.full(len(days), np.nan), np.nan
    for i, d in enumerate(days):
        last = p.get(d, last)
        out[i] = last
    return out


def place(x, M, g, n):
    return {k: v[g:g + n] for k, v in M.items()}


def prep(items):
    """for each stock: the days that count, its swings, its 12-month rise, what followed, its signs and its part in the crowd"""
    nd, fl, M = _G["nd"], _G["fl"], _G["M"]
    rows, crowd = [], {k: np.zeros((2, nd)) for k in LS.CROWD}
    money = {s: np.zeros((2, nd)) for s in list(LS.SIGNS) + ["all"]}
    for t in items:
        g, P = _G["T"][t]
        if len(P["c"]) < 300:
            continue
        B = TP.base(P)
        n = len(B["c"])
        day, c, o = np.arange(g, g + n), B["c"], B["o"]
        ok = (np.arange(n) >= 260) & (B["adv"] >= fl[day]) & ~B["bad"] & (P["d"] > 0)
        for k, (a, b) in LS.crowd(B, ok).items():
            crowd[k][0][day] += a
            crowd[k][1][day] += b
        S = LS.signs(B, place(None, M, g, n))
        mom = TP.lag(c, 21) / TP.lag(c, 252) - 1
        ix = np.nonzero(ok & np.isfinite(mom) & (B["vol"] > .003))[0]
        F = []
        for h in SPANS.values():
            y = np.full(n, np.nan)
            y[:n - 1] = c[np.minimum(np.arange(n - 1) + h, n - 1)] / o[1:] - 1      # a stock that stops trading ends at its last price
            y[day + h >= nd] = np.nan
            F.append(y[ix])
        rows.append((t, ix + g, B["vol"][ix].astype(np.float32), mom[ix].astype(np.float32), np.array(F, np.float32), {k: np.nonzero(np.isin(ix, v))[0] for k, v in S.items()},
                     (c / TP.lag(c, GR.BACK) - 1)[ix].astype(np.float32), np.where(day[ix] + 22 < nd, c[np.minimum(ix + 22, n - 1)] / c[np.minimum(ix + 1, n - 1)] - 1, np.nan).astype(np.float32)))
        r = np.zeros(n)
        r[1:] = np.clip(c[1:] / c[:-1] - 1, -.95, 1.5)
        was = np.append(False, ok[:-1])
        money["all"][0][day[was]] += r[was]
        money["all"][1][day[was]] += 1
        for s, v in S.items():
            hold, enter = np.zeros(n, bool), np.zeros(n, bool)
            for i in v[ok[v]]:
                if i + 1 < n:
                    enter[i + 1] |= not hold[i + 1]
                    hold[i + 1:i + 1 + HOLD] = True
            x = np.where(enter, c / o - 1 - COST, r) - np.where(hold & ~np.append(hold[1:], False), COST, 0)
            money[s][0][day[hold]] += x[hold]
            money[s][1][day[hold]] += 1
    return rows, crowd, money


def clustered(x, m, lags):
    """by month of the sign, a month with many counting at most as twenty: the average and how clear of chance it is (Newey-West)"""
    u, inv = np.unique(m, return_inverse=True)
    w = np.bincount(inv)
    y, wt = np.bincount(inv, x) / w, np.minimum(w, 20.0)
    mu = float((y * wt).sum() / wt.sum())
    e = np.zeros(u[-1] - u[0] + 1)
    e[u - u[0]] = (y - mu) * wt
    s2 = (e ** 2).sum() + 2 * sum((1 - k / (lags + 1)) * (e[k:] * e[:-k]).sum() for k in range(1, lags + 1) if k < len(e))
    return [round(mu * 100, 2), round(mu / (math.sqrt(max(s2, 1e-12)) / wt.sum()), 1), round(float((x > 0).mean()) * 100)]


def main():
    t0 = time.time()
    days, T = TP.load()
    names = who()
    T = {t: v for t, v in T.items() if names.get(t, (False,))[0]}
    px = index(days)
    _G.update(nd=len(days), fl=TP.floors(days), M=LS.market(px), T=T)
    print("sessions", len(days), days[0], days[-1], "stocks", len(T), "seconds", round(time.time() - t0), flush=True)
    ts = sorted(T)
    with mp.get_context("fork").Pool(4) as p:
        res = p.map(prep, [ts[i::64] for i in range(64)], chunksize=1)
    R = [r for a, _, _ in res for r in a]
    D, V, O = (np.concatenate([r[k] for r in R]) for k in (1, 2, 3))
    F = np.concatenate([r[4] for r in R], 1)
    at = np.concatenate([[0], np.cumsum([len(r[1]) for r in R])])

    def rank(x):
        o = np.lexsort((x, D))
        d = D[o]
        st, en = np.searchsorted(d, d, "left"), np.searchsorted(d, d, "right")
        z = np.empty(len(x), np.float32)
        z[o] = (np.arange(len(x)) - st) / (en - st)
        return z
    key = D.astype(np.int64) * 15 + np.minimum(rank(V) * 5, 4).astype(int) * 3 + np.minimum(rank(O) * 3, 2).astype(int)
    mon = np.array([int(d[:4]) * 12 + int(d[5:7]) for d in days])
    cut = next(i for i, d in enumerate(days) if d >= CUT)
    out, edge = {}, {}
    for q, (sp, h) in enumerate(SPANS.items()):
        y = np.clip(F[q], -1, 3)
        g = np.isfinite(y)
        avg = np.bincount(key[g], y[g], len(days) * 15) / np.maximum(np.bincount(key[g], minlength=len(days) * 15), 1)
        x = edge[sp] = y - avg[key]
        for s in LS.SIGNS:
            i = np.concatenate([at[k] + r[5][s] for k, r in enumerate(R)])
            i = i[np.isfinite(x[i])]
            for half, w in (("early", D[i] < cut), ("late", D[i] >= cut)):
                out.setdefault(s, {}).setdefault(half, {})[sp] = clustered(x[i][w], mon[D[i][w]], {21: 1, 63: 3, 126: 6}[h]) + [int(w.sum())]
    money = {s: [sum(m[s][k] for _, _, m in res) for k in (0, 1)] for s in list(LS.SIGNS) + ["all"]}
    ret = {s: np.where(b >= 5, a / np.maximum(b, 1), 0.0) for s, (a, b) in money.items()}
    spx = np.zeros(len(days))
    spx[1:] = np.nan_to_num(px[1:] / px[:-1] - 1)
    yr = np.array([int(d[:4]) for d in days])
    rate = lambda z, w: round(float((np.prod(1 + z[w]) ** (252 / w.sum()) - 1) * 100), 1)  # noqa: E731
    full = range(1999, yr[-1] + 1)
    for s in LS.SIGNS:
        z = ret[s]
        late = yr >= 2011
        eq = np.cumprod(1 + z[late])
        out[s]["money"] = {"early": rate(z, (yr >= 1999) & ~late), "late": rate(z, late), "spx_early": rate(spx, (yr >= 1999) & ~late), "spx_late": rate(spx, late), "all_early": rate(ret["all"], (yr >= 1999) & ~late), "all_late": rate(ret["all"], late),
                           "worst": round(float((eq / np.maximum.accumulate(eq) - 1).min()) * 100), "ahead": int(sum(np.prod(1 + z[yr == y]) > np.prod(1 + np.where(money[s][1][yr == y] >= 5, ret["all"][yr == y], 0)) for y in full)), "years": len(full), "held": round(float(money[s][1][late].mean()))}
        print("%-7s" % s, {h: {k: v[:2] for k, v in out[s][h].items()} for h in ("early", "late")}, out[s]["money"], flush=True)
    cr = {k: [sum(c[k][j] for _, c, _ in res) for j in (0, 1)] for k in LS.CROWD}
    hist = {"days": days, **{k: [[int(x) for x in a], [int(x) for x in b]] for k, (a, b) in cr.items()}}
    kinds = sorted({v[1] for v in names.values()} - GR.SKIP)
    gi = np.array([kinds.index(names[r[0]][1]) if names[r[0]][1] in kinds else -1 for r in R])
    N = np.repeat(np.arange(len(R)), np.diff(at))
    grp = GR.record({"D": D, "N": N, "r6": np.concatenate([r[6] for r in R]), "nxt": np.concatenate([r[7] for r in R]), "g": gi[N], "x": edge, "up": _G["M"]["up"], "days": days, "cut": cut, "mon": mon, "clustered": clustered, "groups": kinds, "spx": px})
    print("GROUPS", json.dumps(grp, separators=(",", ":")), flush=True)
    rec = {"as_of": days[-1], "from": days[0], "stocks": sum(len(r[1]) > 0 for r in R), "cut": CUT, "signs": out}
    if "dry" not in sys.argv:
        import load as L
        L.put(L.PRIV + "crowd.json", hist, private=True)
        L.put(L.PRIV + "signs-record.json", rec, private=True)
        L.put(L.PRIV + "groups-record.json", grp, private=True)
        L.put(L.PRIV + "groups-history.json", GR.history(D, np.concatenate([r[6] for r in R]), gi[N], kinds, days), private=True)
        L.put(L.PRIV + "crowd-state.json", {}, private=True)              # so that crowd.py writes the page's file again tonight
    print("RECORD", json.dumps(rec, separators=(",", ":")))
    print("crowd", {k: (sum(v[0]), sum(v[1])) for k, v in hist.items() if k != "days"}, "seconds", round(time.time() - t0))


if __name__ == "__main__":
    main()

"""groups - "the group first, then its strongest stock, never the laggard": what the videos in Khalid's brain say most often about WHICH stock to
buy (174 of their 2,218 rules), written so that it can be tested (daily pass of Jan 1 2027).

A group is an industry with six or more well traded stocks. Its strength is its stocks' average change over six months, placed among all
groups on a scale of 0 to 100. A stock leads when its own six months beat seven in ten of its group, it trails when seven in ten beat it.
LEADER: a leading stock of a group in the top fifth. LAGGARD: a trailing stock of a group in the bottom fifth. Both count only while the
S&P 500 is above its 200-day average: that is where they held, before 2011 and since.
78 other readings of the same rules were asked first (sister stocks confirming, a new high alone or with the group, a group that breaks): no edge."""
from __future__ import annotations

import numpy as np

BACK, LEAST, TRIED = 126, 6, 79
SKIP = {"", "Shell Companies", "N/A"}


def grade(g, r, groups):
    """g: each stock's group (-1 none), r: its six-month change -> per group (stocks, average, strength 0..100, the seven-in-ten line, the three-in-ten line), per stock (strength of its group, its place 0..1)"""
    ok = (g >= 0) & np.isfinite(r)
    n = np.bincount(g[ok], minlength=groups)
    avg = np.bincount(g[ok], np.clip(r[ok], -.9, 2), groups) / np.maximum(n, 1)
    big = n >= LEAST
    st, hi, lo = np.full(groups, np.nan), np.full(groups, np.nan), np.full(groups, np.nan)
    k = np.flatnonzero(big)
    if len(k) > 1:
        st[k[np.argsort(avg[k], kind="stable")]] = np.arange(len(k)) / (len(k) - 1) * 100
    place = np.full(len(g), np.nan)
    i = np.flatnonzero(ok)
    i = i[np.lexsort((r[i], g[i]))]
    b = np.flatnonzero(np.diff(np.r_[-1, g[i], -1]))
    for a, e in zip(b[:-1], b[1:]):
        m = e - a
        if m >= LEAST:
            place[i[a:e]] = np.arange(m) / (m - 1)
            v = r[i[a:e]]
            q = g[i[a]]
            hi[q], lo[q] = v[int(np.ceil(.7 * (m - 1)))], v[int(np.floor(.3 * (m - 1)))]
    gs = np.where(g >= 0, st[np.maximum(g, 0)], np.nan)
    return (n, np.where(big, avg, np.nan), st, hi, lo), (gs, place)


def leads(gs, place):
    return (gs >= 80) & (place >= .7)


def trails(gs, place):
    return (gs <= 20) & (place <= .3)


def num(x, k):
    return None if not np.isfinite(x) else round(float(x), k)


def row(a):
    """one day's groups as they are kept: [stocks, average, strength, seven-in-ten line, three-in-ten line] each, None where it has too few"""
    n, avg, st, hi, lo = a
    return [[int(n[q]), num(avg[q] * 100, 1), num(st[q], 0), num(hi[q] * 100, 1), num(lo[q] * 100, 1)] if np.isfinite(st[q]) else None for q in range(len(n))]


def history(D, r6, g, names, days):
    """every group on the last session of each week -> {"days": [...], "rows": [row, ...]}"""
    from datetime import date
    wk = np.array([date.fromisoformat(d).isocalendar()[:2] for d in days])
    last = np.flatnonzero(np.r_[(wk[1:] != wk[:-1]).any(1), True])
    o = np.argsort(D, kind="stable")
    st, en = np.searchsorted(D[o], last, "left"), np.searchsorted(D[o], last, "right")
    out = {"groups": names, "days": [], "rows": []}
    for d, a, e in zip(last, st, en):
        if e - a >= 300:
            w = o[a:e]
            out["days"].append(days[d])
            out["rows"].append(row(grade(g[w], r6[w], len(names))[0]))
    return out


def record(ctx):
    """the long test, on the rows lessons_record.py has gathered: every 21st session. -> what the page shows"""
    D, r6, nxt, g, x, up, days, cut, mon, clustered, names = (ctx[k] for k in ("D", "r6", "nxt", "g", "x", "up", "days", "cut", "mon", "clustered", "groups"))
    take = np.flatnonzero(D % 21 == 0)
    gs, pl = np.full(len(take), np.nan), np.full(len(take), np.nan)
    dt = D[take]
    o = np.argsort(dt, kind="stable")
    b = np.flatnonzero(np.diff(np.r_[-1, dt[o], -1]))
    for a, e in zip(b[:-1], b[1:]):
        w = o[a:e]
        gs[w], pl[w] = grade(g[take[w]], r6[take[w]], len(names))[1]
    U, out = up[dt], {}
    rest = np.zeros(len(D), bool)
    for nm, m in (("leader", leads(gs, pl) & U), ("laggard", trails(gs, pl) & U), ("leader_down", leads(gs, pl) & ~U), ("laggard_down", trails(gs, pl) & ~U), ("group", (gs >= 80) & U), ("weakgroup", (gs <= 20) & U)):
        q = take[m]
        for half, w in (("early", D[q] < cut), ("late", D[q] >= cut)):
            for sp, h in (("m1", 1), ("m3", 3), ("m6", 6)):
                z = x[sp][q][w]
                f = np.isfinite(z)
                out.setdefault(nm, {}).setdefault(half, {})[sp] = clustered(z[f], mon[D[q][w][f]], h) + [int(f.sum())]
    # as money: bought at the next close, looked at again every 21 sessions, 0.15 percent for each purchase and each sale
    u = np.unique(dt)
    full = {}
    y = nxt[take]
    who = ctx["N"][take]
    for nm, pick in (("leader", leads(gs, pl)), ("laggard", trails(gs, pl)), ("all", np.ones(len(take), bool))):
        for way in ("held", "gated"):
            ret, was = [], set()
            for d in u:
                m = (dt == d) & pick & np.isfinite(y)
                now = set(who[m].tolist()) if (way == "held" or up[d]) else set()
                turn = (len(now - was) / max(len(now), 1) + len(was - now) / max(len(was), 1)) if nm != "all" else 0
                ret.append((float(np.clip(y[m], -.95, 3).mean()) if now else 0.0) - .0015 * turn)
                was = now
            full[nm, way] = np.array(ret)
    spx = np.nan_to_num(ctx["spx"][np.minimum(u + 22, len(days) - 1)] / ctx["spx"][np.minimum(u + 1, len(days) - 1)] - 1)
    full["spx", "held"] = spx
    yr = np.array([int(days[d][:4]) for d in u])
    rate = lambda z, w: round(float((np.prod(1 + z[w]) ** (12 / w.sum()) - 1) * 100), 1)  # noqa: E731
    money = {}
    for (nm, way), z in full.items():
        e = np.cumprod(1 + z[yr >= 2011])
        money["%s_%s" % (nm, way)] = {"early": rate(z, (yr >= 1999) & (yr < 2011)), "late": rate(z, yr >= 2011), "worst": round(float((e / np.maximum.accumulate(e) - 1).min() * 100))}
    return {"tried": TRIED, "signs": out, "money": money, "years": [int(yr[0]), int(yr[-1])]}

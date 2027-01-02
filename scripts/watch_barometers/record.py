"""record - what each gauge came before, judged the hard way.

Two separate periods: the reading's one free choice (which of a row's changes to read) is made on the first, and the second is used
once. A list "came before" something only when both periods agree, when it still does after the subject's own recent path is taken
out (a falling market keeps falling for a while: that is no forecast), and when shuffling time does not do as well; the share of
false hits among all such calls is held to one in ten. Overlapping weeks are allowed for (Newey-West). A list of single stocks was
picked by someone who already knew which ones did well, so its past proves nothing: it is described, never counted as a forecast."""
from __future__ import annotations

import numpy as np

import grid as G
import model as M

SPLIT = "2011-01-01"
START = "1980-01-01"
FALL, FALL_W, REC_W = 0.10, 26, 52


def hac(x, y, L):
    """Correlation and its t, allowing for windows that overlap by L weeks."""
    if len(x) < 150:
        return np.nan, np.nan
    x, y = x - x.mean(), y - y.mean()
    sx, sy = x @ x, y @ y
    if sx <= 1e-12 or sy <= 1e-12:
        return np.nan, np.nan
    b = x @ y / sx
    u = x * (y - b * x)
    s = u @ u
    for k in range(1, L + 1):
        s += 2 * (1 - k / (L + 1)) * (u[k:] @ u[:-k])
    return float(x @ y / np.sqrt(sx * sy)), float(x @ y / np.sqrt(max(s, 1e-12)))


def resid(y, C):
    A = np.column_stack([np.ones(len(y))] + [c - c.mean() for c in C])
    return y - A @ np.linalg.lstsq(A, y, rcond=None)[0]


def shuffled(x, y, r):
    """Share of time shifts of the gauge (at least half a year) that do as well as the real one, in the same direction."""
    k = len(x)
    if k < 200 or x.std() < 1e-9 or y.std() < 1e-9:
        return 1.0
    x, y = (x - x.mean()) / x.std(), (y - y.mean()) / y.std()
    c = np.fft.irfft(np.fft.rfft(x) * np.conj(np.fft.rfft(y)), k) / k
    c = c[26:-26]
    return float(((np.sign(r) * c >= abs(r)).sum() + 1) / (len(c) + 1))


def outcomes(g, T, rec):
    """What can follow a reading: {code: (values, weeks ahead, subject)}. Unfinished windows are left out."""
    out = {}
    for s, (_, h, _) in M.SUBJECTS.items():
        out[s] = (G.shift(T[s], -h) - T[s], h, s)
    p = T["spx"]
    low = np.min(np.stack([G.shift(p, -k) for k in range(1, FALL_W + 1)]), 0)        # needs all 26 weeks
    out["fall"] = (np.where(np.isfinite(low), (low - p <= np.log(1 - FALL)).astype(float), np.nan), FALL_W, "spx")
    ahead = np.stack([G.shift(rec, -k) for k in range(1, REC_W + 1)])
    v = np.where(np.isfinite(ahead).all(0), np.nanmax(np.where(np.isfinite(ahead), ahead, 0), 0), np.nan)
    v[rec == 1] = np.nan                                                              # a recession that is already here is no forecast
    out["recession"] = (v, REC_W, "rec")
    return out


def own_path(T, s):
    y = T[s]
    base = y if s in M.POINTS else y - G.shift(y, 26)
    return [y - G.shift(y, 13), y - G.shift(y, 52), G.z(base[None].astype(np.float32))[0].astype(float)]


def two(g, c, y, h, own):
    """The two halves of a list's life with this outcome."""
    ok = np.isfinite(c) & np.isfinite(y) & (g.days >= G.dn(START)) & np.all([np.isfinite(o) for o in own], 0)
    i = np.flatnonzero(ok)
    if len(i) < 400:
        return None
    cut = G.dn(SPLIT)
    if (g.days[i] < cut).sum() < 200 or (g.days[i] >= cut).sum() < 200:
        cut = g.days[i[len(i) // 2]]
    a, b = i[g.days[i] < cut - 7 * h], i[g.days[i] >= cut]
    if len(a) < 150 or len(b) < 150:
        return None
    o = {"cut": int(cut), "from": int(g.days[a[0]]), "n": [len(a), len(b)]}
    for k, j in (("a", a), ("b", b)):
        r, t = hac(c[j], y[j], h)
        C = [x[j] for x in own]
        rp, tp = hac(resid(c[j], C), resid(y[j], C), h)
        o[k] = [r, t, rp, tp]
    o["_"] = (a, b)
    return o


def strength(o):
    """How well the first period alone supports the link: the weaker of the plain and the own-path t, if they agree."""
    if not o or not all(np.isfinite(x) for x in o["a"]) or o["a"][0] * o["a"][2] <= 0:
        return 0.0
    return min(abs(o["a"][1]), abs(o["a"][3]))


def moves_with(g, c, now, cut):
    """Same-time link with the subject's own 13-week move in both periods."""
    r = []
    for m in (g.days < cut, g.days >= cut):
        k = np.isfinite(c) & np.isfinite(now) & m & (g.days >= G.dn(START))
        x = c[k]
        r.append(hac(x, now[k], 13) if k.sum() >= 150 else (np.nan, np.nan))
    return r


def fdr(ps, q=0.10):
    """Benjamini-Hochberg: which calls survive when false hits may be at most one in ten."""
    o = np.argsort(ps)
    keep, m = np.zeros(len(ps), bool), len(ps)
    k = 0
    for i, j in enumerate(o, 1):
        if ps[j] <= q * i / m:
            k = i
    keep[o[:k]] = True
    return keep


def buckets(g, gauge, y, cut):
    """The outcome by fifth of the gauge, in both periods, with the usual outcome beside it."""
    out = []
    for m in (g.days < cut, g.days >= cut):
        k = np.isfinite(gauge) & np.isfinite(y) & m & (g.days >= G.dn(START))
        q = np.minimum(gauge[k] // 20, 4).astype(int)
        v = y[k]
        out.append({"all": [float(v.mean()) if len(v) else None, int(len(v))],
                    "q": [[float(v[q == i].mean()) if (q == i).sum() >= 13 else None, int((q == i).sum())] for i in range(5)]})
    return out


def alarms(g, gauge, y, side, quiet=26, line=80):
    """Each first crossing into the alarm fifth after half a year without one, and whether a 10% fall followed within 26 weeks."""
    a = gauge if side > 0 else 100 - gauge
    on, last, rows = False, -10 ** 6, []
    for i, v in enumerate(a):
        if not v == v or g.days[i] < G.dn(START):
            continue
        if v >= line and not on:
            on = True
            if i - last > quiet:
                rows.append([int(g.days[i]), None if not np.isfinite(y[i]) else int(y[i])])
            last = i
        elif v >= line:
            last = i
        elif v < line - 10:
            on = False
    done = [r for r in rows if r[1] is not None]
    k = np.isfinite(a) & np.isfinite(y) & (g.days >= G.dn(START))
    return {"rows": rows, "hit": sum(r[1] for r in done), "n": len(done), "usual": float(y[k].mean()) if k.any() else None}


def before(g, gauge, side, days, line=80):
    """Before each past top: the reading that week and the highest alarm in the half year up to it."""
    a = gauge if side > 0 else 100 - gauge
    out = []
    for d in days:
        i = g.at(d)
        w = a[max(0, i - 26):i + 1]
        if i >= g.n or not np.isfinite(w).any():
            out.append([d, None, None, None])
            continue
        first = np.flatnonzero(w >= line)
        out.append([d, None if a[i] != a[i] else round(float(a[i])), round(float(np.nanmax(w))), int(len(w) - 1 - first[0]) if len(first) else None])
    return out


def lead_lag(c, now, span=52, step=4):
    """Correlation of the reading with the subject's 13-week move that ends k weeks later (negative k: earlier)."""
    out = []
    for k in range(-span, span + 1, step):
        y = G.shift(now, -k)
        m = np.isfinite(c) & np.isfinite(y)
        out.append([k, round(float(np.corrcoef(c[m], y[m])[0, 1]), 3) if m.sum() >= 200 and c[m].std() > 1e-9 else None])
    return out


def _r(x, n=3):
    return None if x is None or x != x else round(float(x), n)


def build(g, t, T, rec, comps, cat, tops, plain=()):
    """comps: list id -> {variant: vote}. Returns the frozen record of every list: the change it reads, the verdict, the evidence."""
    Y, own = outcomes(g, T, rec), {s: own_path(T, s) for s in M.SUBJECTS}
    now = {s: T[s] - G.shift(T[s], 13) for s in M.SUBJECTS}
    R, pool = {}, []
    for lid, V in comps.items():
        c0, s = cat[lid], M.subject(cat[lid])
        outs = list(dict.fromkeys([s, "spx", "fall", "recession"]))
        got = {v: {o: two(g, x, Y[o][0], Y[o][1], own[Y[o][2]]) for o in outs} for v, x in V.items()}
        # the one free choice, made on the first period only: which change of the rows to read
        score = {v: max([strength(got[v][o]) for o in dict.fromkeys([s, "spx"])] or [0]) for v in V}
        seen = {v: int(np.isfinite(x).sum()) for v, x in V.items()}
        full = max(seen.values(), default=0)
        ok = [v for v in V if seen[v] >= .6 * full] or list(V)
        v = max(ok, key=lambda k: (round(score[k], 6), seen[k])) if ok else None
        if lid in plain and "y" in ok:                           # a list that asks "is it rising?" is read on a year, with no choice to make
            v = "y"
        elif v and score[v] < 2:                                   # nothing to go by: the plain 13-week change if it covers the list
            v = "q" if seen.get("q", 0) >= .8 * full else max(ok, key=lambda k: seen[k])
        R[lid] = r = {"v": v, "weeks": seen.get(v, 0), "s": s, "tests": {}, "hind": int(c0["k"] == "p" or c0["g"] == "ST")}
        if not v:
            continue
        x = V[v]
        r["from"] = int(g.days[np.argmax(np.isfinite(x))]) if seen[v] else None
        for o in outs:
            e = got[v][o]
            if not e:
                continue
            a, b = e.pop("_")
            y = Y[o][0]
            q = r["tests"][o] = {"cut": e["cut"], "from": e["from"], "n": e["n"], "a": [_r(z) for z in e["a"]], "b": [_r(z) for z in e["b"]], "h": Y[o][1]}
            if o == "recession":
                q["few"] = [int((np.diff(np.nan_to_num(rec[i[0]:i[-1] + 1])) > 0).sum()) for i in (a, b)]
            if strength({"a": e["a"]}) >= 2 and not r["hind"]:
                same = e["a"][0] * e["b"][0] > 0 and e["a"][0] * e["b"][2] > 0
                q["p"] = _r(shuffled(x[b], y[b], np.sign(e["a"][0]) * abs(e["b"][0])) if same else 1.0, 4)
                pool.append((lid, o))
        cut = r["tests"].get(s, {}).get("cut", G.dn(SPLIT))
        r["with"] = [[_r(z, 2) for z in k] for k in moves_with(g, x, now[s], cut)]
    keep = fdr([R[l]["tests"][o]["p"] for l, o in pool])
    for (lid, o), k in zip(pool, keep):
        q = R[lid]["tests"][o]
        b = q["b"]
        q["pass"] = bool(k and q["p"] <= .05 and abs(b[1] or 0) >= 2 and abs(b[3] or 0) >= 2 and q["a"][0] * b[0] > 0 and q["a"][0] * b[2] > 0
                         and (o != "recession" or min(q["few"]) >= 2))
    for lid, r in R.items():
        ps = [o for o, q in r["tests"].items() if q.get("pass")]
        w = [k for k in r.get("with", []) if k[0] is not None]
        if ps:
            r["verdict"], r["on"] = "before", sorted(ps, key=lambda o: r["tests"][o]["p"])
        elif not r["tests"]:
            r["verdict"] = "short"
        elif len(w) == 2 and w[0][0] * w[1][0] > 0 and min(abs(k[0]) for k in w) >= .3 and min(abs(k[1] or 0) for k in w) >= 2:
            r["verdict"] = "with"
        else:
            r["verdict"] = "none"
    n = {"lists": len(R), "tried": len(pool), "calls": sum(len(r["tests"]) for r in R.values())}
    return R, n


def evidence(g, T, rec, r, c, gauge, x, tops):
    """What the list's page shows of its record: outcomes by fifth of the gauge, past tops, alarms, lead or lag."""
    Y = outcomes(g, T, rec) if not hasattr(evidence, "_y") or evidence._y[0] is not T else evidence._y[1]
    evidence._y = (T, Y)
    s = M.subject(c)
    turn = M.turn(c)
    cut = r["tests"].get(s, {}).get("cut", G.dn(SPLIT))
    e = {"cut": int(cut), "fifths": {o: buckets(g, gauge, Y[o][0], r["tests"].get(o, {}).get("cut", cut)) for o in dict.fromkeys([s, "spx", "fall"])}}
    # which end of the gauge is the warning for stocks: the end the first period pointed to, or the end the list is meant to warn with
    f = r["tests"].get("fall", {}).get("a")
    if f and f[1] is not None and abs(f[1]) >= 2:
        side = (1 if f[0] > 0 else -1) * turn
        why = "past"
    else:
        side, why = (1 if c["f"] == "a" else -1), "meant"
    e["side"], e["side_why"] = side, why
    e["alarms"] = alarms(g, gauge, Y["fall"][0], side)
    e["tops"] = before(g, gauge, side, tops)
    e["lead"] = lead_lag(x * turn, T[s] - G.shift(T[s], 13))
    return e

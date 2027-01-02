"""Pure building blocks of the US recession odds monitor: the chance of a US recession 12 months ahead from the yield curve (the New York
Fed's published model on the 10-year less 3-month Treasury spread), the Sahm rule on unemployment, and JustHodl's own model on both,
re-fitted each month on what was known then, every month since 1960, scored against the recessions that followed. No network."""
from __future__ import annotations

import math
import statistics

AHEAD = 12
NYFED = (-0.5333, -0.6330)        # the New York Fed's probit: P = N(a + b * spread), spread in points, monthly average
FIT_FROM = "1960-01"
SCORE_FROM = "1975-01"            # own model is scored only once it has 15 years to learn from
SPLIT = "2000-01"
WARN = 30.0                       # odds counted as a warning, %: the level that came before past recessions on the yield curve


def madd(m, n):
    y, mo = int(m[:4]), int(m[5:7]) + n
    while mo > 12:
        y, mo = y + 1, mo - 12
    while mo < 1:
        y, mo = y - 1, mo + 12
    return "%04d-%02d" % (y, mo)


def phi(x):
    return 0.5 * (1 + math.erf(x / math.sqrt(2)))


def sahm(unrate):
    """Sahm gap: 3-month average jobless rate less the lowest 3-month average of the previous 12 months, points"""
    ms = sorted(unrate)
    avg = {}
    for i in range(2, len(ms)):
        if ms[i] == madd(ms[i - 2], 2):
            avg[ms[i]] = (unrate[ms[i]] + unrate[ms[i - 1]] + unrate[ms[i - 2]]) / 3
    out = {}
    for m, v in avg.items():
        prior = [avg.get(madd(m, -k)) for k in range(1, 13)]
        prior = [x for x in prior if x is not None]
        if len(prior) >= 10:
            out[m] = v - min(prior)
    return out


def ahead_label(rec, m):
    """1 if a recession month falls within the next 12 months (months m+1..m+12), None if not known yet"""
    fut = [rec.get(madd(m, k)) for k in range(1, AHEAD + 1)]
    if any(x is None for x in fut):
        return None
    return 1 if any(x == 1 for x in fut) else 0


def probit_fit(X, y, iters=40):
    """maximum likelihood probit by Newton steps; X rows include the constant"""
    k = len(X[0])
    b = [0.0] * k
    for _ in range(iters):
        g = [0.0] * k
        H = [[0.0] * k for _ in range(k)]
        for xi, yi in zip(X, y):
            z = sum(bj * xj for bj, xj in zip(b, xi))
            p = min(1 - 1e-9, max(1e-9, phi(z)))
            d = math.exp(-z * z / 2) / math.sqrt(2 * math.pi)
            lam = d * (yi - p) / (p * (1 - p))
            w = d * d / (p * (1 - p))
            for i in range(k):
                g[i] += lam * xi[i]
                for j in range(k):
                    H[i][j] += w * xi[i] * xi[j]
        step = solve(H, g)
        if step is None:
            break
        b = [bi + si for bi, si in zip(b, step)]
        if max(abs(s) for s in step) < 1e-7:
            break
    return b


def solve(A, v):
    n = len(v)
    M = [row[:] + [v[i]] for i, row in enumerate(A)]
    for c in range(n):
        p = max(range(c, n), key=lambda r: abs(M[r][c]))
        if abs(M[p][c]) < 1e-12:
            return None
        M[c], M[p] = M[p], M[c]
        for r in range(n):
            if r != c:
                f = M[r][c] / M[c][c]
                M[r] = [a - f * b for a, b in zip(M[r], M[c])]
    return [M[i][n] / M[i][i] for i in range(n)]


def series(spread, unrate, rec):
    """month by month: [month, spread, sahm gap, NY Fed odds %, own odds % (fitted on data known by then), recession now 0/1]"""
    sg = sahm(unrate)
    months = sorted(m for m in spread if m >= FIT_FROM and m in sg)
    out, coef_by_year = [], {}
    for m in months:
        yr = m[:4]
        if yr not in coef_by_year and m >= SCORE_FROM:
            # refit once a year on months whose 12-month outcome was known by then
            X, y = [], []
            for mm in months:
                if madd(mm, AHEAD) >= m:
                    break
                lab = ahead_label(rec, mm)
                if lab is not None:
                    X.append([1.0, spread[mm], sg[mm]])
                    y.append(lab)
            coef_by_year[yr] = probit_fit(X, y) if sum(y) >= 5 else None
        ny = phi(NYFED[0] + NYFED[1] * spread[m])
        b = coef_by_year.get(yr)
        own = phi(b[0] + b[1] * spread[m] + b[2] * sg[m]) if b else None
        out.append([m, round(spread[m], 2), round(sg[m], 2), round(100 * ny, 1), round(100 * own, 1) if own is not None else None, rec.get(m)])
    return out, coef_by_year


def score(rows, rec, col):
    """Brier score and hits for odds column col against a recession within 12 months, early (1975-1999) and late (2000 on), against
    always saying the average rate"""
    i = {"nyfed": 3, "own": 4, "sahm": 2}[col]
    res = {}
    for key, lo, hi in (("early", SCORE_FROM, SPLIT), ("late", SPLIT, "9999")):
        pts = []
        for r in rows:
            if not (lo <= r[0] < hi) or r[i] is None:
                continue
            lab = ahead_label(rec, r[0])
            if lab is None:
                continue
            p = (1.0 if r[2] >= 0.5 else 0.0) if col == "sahm" else min(1.0, max(0.0, r[i] / 100))
            pts.append((p, lab))
        if not pts:
            continue
        base = statistics.fmean(l for _, l in pts)
        brier = statistics.fmean((p - l) ** 2 for p, l in pts)
        brier0 = statistics.fmean((base - l) ** 2 for _, l in pts)
        thr = 0.5 if col == "sahm" else WARN / 100
        warned = sum(1 for p, l in pts if p >= thr and l == 1)
        false = sum(1 for p, l in pts if p >= thr and l == 0)
        res[key] = {"months": len(pts), "share_ahead": round(100 * base), "brier": round(brier, 3), "brier_base": round(brier0, 3),
                    "skill": round(100 * (1 - brier / brier0)) if brier0 else None, "warned": warned, "false": false}
    return res


def episodes(rec):
    """recessions as [start, end] months"""
    out, cur = [], None
    for m in sorted(rec):
        if rec[m] == 1 and cur is None:
            cur = m
        elif rec[m] != 1 and cur is not None:
            out.append([cur, madd(m, -1)])
            cur = None
    if cur:
        out.append([cur, max(rec)])
    return out


def lead_table(rows, rec):
    """for each recession since 1960: how many months before its start each model first said 30% or more (Sahm: a gap of 0.5), looking
    from 24 months before to 6 months after"""
    by = {r[0]: r for r in rows}
    out = []
    for s, e in episodes(rec):
        if s < "1962-01":
            continue
        line = {"start": s, "end": e}
        for col, i, thr in (("nyfed", 3, WARN), ("own", 4, WARN), ("sahm", 2, 0.5)):
            first = None
            for k in range(24, -7, -1):
                r = by.get(madd(s, -k))
                if r and r[i] is not None and r[i] >= thr:
                    first = k          # months before the start (negative = after it began)
                    break
            line[col] = first
        out.append(line)
    return out


def read_line(rows):
    last = rows[-1]
    s = "The yield curve (10-year less 3-month %.2f points) gives a %.0f%% chance of a US recession within 12 months on the New York Fed's model; " % (last[1], last[3])
    s += "the jobless rate's Sahm gap is %.2f points (0.50 signals a recession under way)" % last[2]
    if last[4] is not None:
        s += "; JustHodl's model on both says %.0f%%." % last[4]
    else:
        s += "."
    return s


def build(spread, unrate, rec, today):
    rows, coefs = series(spread, unrate, rec)
    last_coef = next((c for y, c in sorted(coefs.items(), reverse=True) if c), None)
    return {"generated_at": today, "cols": ["month", "spread", "sahm", "nyfed", "own", "recession"], "rows": rows,
            "now": dict(zip(["month", "spread", "sahm", "nyfed", "own", "recession"], rows[-1])) if rows else None,
            "recessions": episodes(rec), "leads": lead_table(rows, rec),
            "score": {c: score(rows, rec, c) for c in ("nyfed", "own", "sahm")},
            "own_model": {"terms": ["constant", "10-year less 3-month spread", "Sahm gap"], "coef": [round(x, 3) for x in last_coef] if last_coef else None},
            "read": read_line(rows) if rows else ""}

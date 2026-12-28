"""trial - the test every indicator goes through, the same for a hand-made one and one the AI wrote.

What it claims is fixed first (for example: after high readings the S&P 500 falls 10% within six months more often). It is
looked at on 1996-2010, the half ideas are chosen on, and judged on 2011 to today, which no idea was chosen on. The score is how
often it puts two days in the right order (50 of 100 is a coin). Luck: the same gauge slid along the calendar by every offset of
two weeks or more than a year, which keeps its long swings and breaks only its link with what came next. The number of ideas
tried is counted and the bar rises with it."""
from __future__ import annotations

import math

import numpy as np

SPLIT, START = "2011-01-01", "1996-01-01"
HIGH = 80                                        # "high" = above 80 of 100 of its own past, for every indicator, never tuned
WHAT = {"fall10": "falls 10% or more within %s", "up": "return over the next %s", "yield": "change over the next %s"}


def outcome(px, claim):
    """px: daily closes on the calendar -> for each day what came next (nan where the future isn't complete)."""
    n, T = claim["n"], len(px)
    y = np.full(T, np.nan)
    if claim["what"].startswith("fall"):
        cut = float(claim["what"][4:]) / 100
        for i in range(T - 1):
            w = px[i + 1:i + 1 + n]
            if not np.isfinite(px[i]):
                continue
            low = np.nanmin(w) if np.isfinite(w).any() else np.nan
            if len(w) == n or low <= px[i] * (1 - cut):          # a fall that already came counts; "no fall" needs the whole window
                y[i] = float(low <= px[i] * (1 - cut))
        # days whose window isn't over are left out altogether, or only the falls among them would be counted
        y[T - n:] = np.nan
    elif claim["what"] == "yield":
        y[:T - n] = px[n:] - px[:T - n]
    else:
        y[:T - n] = (px[n:] / px[:T - n] - 1) * 100
    return y


def rankdata(a):
    o = np.argsort(a, kind="mergesort")
    r = np.empty(len(a))
    s = a[o]
    i = np.append(0, np.flatnonzero(s[1:] != s[:-1]) + 1)
    c = np.append(i[1:], len(a))
    r[o] = np.repeat((i + c - 1) / 2.0 + 1, c - i)
    return r


def order(g, y, binary):
    """of 100 pairs of days, how many the gauge puts in the right order (exact for yes/no outcomes, from the rank link otherwise)."""
    if binary:
        k = y > .5
        a, b = int(k.sum()), int((~k).sum())
        if not a or not b:
            return np.nan
        return ((rankdata(g)[k].sum() - a * (a + 1) / 2) / (a * b)) * 100
    c = np.corrcoef(rankdata(g), rankdata(y))[0, 1]
    return 50 + 100 * np.arcsin(max(-1, min(1, c))) / np.pi


def luck(g, y, binary, real, step=4):
    """how often luck does at least as well: the share of slid copies, or the chance read from how far those copies scatter,
    whichever is larger. Neighbouring slides are nearly the same copy, so the share alone looks surer than it is: on made-up gauges
    it called 1 in 100 what happened 2 to 5 times in 100."""
    n = len(g)
    lo = 252
    if n < 4 * lo:
        return None, 0
    ks = range(lo, n - lo, step)
    if binary:
        r, k = rankdata(g), y > .5
        a, b = k.sum(), (~k).sum()
        base = a * (a + 1) / 2
        v = np.array([((np.roll(r, s)[k].sum() - base) / (a * b)) * 100 for s in ks])
    else:
        r, q = rankdata(g), rankdata(y)
        r, q = (r - r.mean()) / r.std(), (q - q.mean()) / q.std()
        f = np.array([np.dot(np.roll(r, s), q) / n for s in ks])
        v = 50 + 100 * np.arcsin(np.clip(f, -1, 1)) / np.pi
    z = (real - v.mean()) / max(v.std(), 1e-9)
    return max(float((1 + (v >= real - 1e-9).sum()) / (1 + len(v))), .5 * math.erfc(z / 2 ** .5)), len(v)


def spells(on, days, gap=63):
    """separate times it went high: a new one only after 3 quiet months. -> [first index]"""
    out, last = [], -10 ** 9
    for i in np.flatnonzero(on):
        if i - last > gap:
            out.append(int(i))
        last = i
    return out


def part(g, y, days, a, b, sign, binary):
    k = np.isfinite(g) & np.isfinite(y) & (days >= a) & (days < b)
    if k.sum() < 252 * 4:
        return None
    G, Y, D = g[k] * sign, y[k], days[k]
    if binary and (Y.sum() < 20 or (1 - Y).sum() < 20):
        return None
    o = order(G, Y, binary)
    p, tries = luck(G, Y, binary, o)
    hi = g[k] >= HIGH
    sp = spells(hi, D)
    f = (lambda v: round(float(np.mean(v) * 100), 1)) if binary else (lambda v: round(float(np.mean(v)), 2))
    return {"order": round(float(o), 1), "p": None if p is None else round(p, 4), "days": int(k.sum()), "from": int(D[0]), "to": int(D[-1]),
            "usual": f(Y), "high": f(Y[hi]) if hi.sum() >= 20 else None, "highdays": int(hi.sum()), "times": len(sp),
            "hit": None if not sp else round(float(np.mean([(Y[i] > .5) if binary else (Y[i] * (1 if sign > 0 else -1) > 0) for i in sp]) * 100))}


def judge(g, px, days, claim, split, start):
    """-> {early, late} for one gauge and one claim. claim: {of, what, n, dir}: dir +1 = high readings mean more of it."""
    y, binary = outcome(px, claim), claim["what"].startswith("fall")
    e = part(g, y, days, start, split - claim["n"] * 7 // 5, claim["dir"], binary)      # the last early days may not peek over the line
    l = part(g, y, days, split, 10 ** 9, claim["dir"], binary)
    return {"early": e, "late": l}


def bar(ps, rate=.10):
    """how small a p must be when this many ideas were tried (Benjamini and Hochberg). ps: every p of the family, None = 1."""
    v = sorted(1.0 if p is None else p for p in ps)
    ok = [p for i, p in enumerate(v) if p <= rate * (i + 1) / len(v)]
    return ok[-1] if ok else 0.0


def sided(z, d):
    """what followed its high readings must lie on the side it speaks for; the order alone can come from the middle of the scale."""
    return z.get("high") is None or z.get("usual") is None or (z["high"] - z["usual"]) * d > 0


def verdict(r, cut, d=1):
    """edge: right in both periods, and the unseen one beats luck even after counting every question asked.
    held: beats luck in both periods on its own, but with this many tries one like it can still turn up by chance.
    hint: right in both, and the unseen one is probably not luck. none: the rest. short: too little history to judge."""
    e, l = r["early"], r["late"]
    if not l or l["p"] is None:
        return "short"
    if not sided(l, d) or e and not sided(e, d):
        return "none"
    if not e:
        return "hint" if l["order"] >= 55 and l["p"] <= .05 else "short" if l["order"] > 50 else "none"
    if e["order"] <= 51 or l["order"] <= 51:
        return "none"
    if e["p"] <= .15 and l["p"] <= cut and l["p"] <= .05:
        return "edge"
    if e["p"] <= .05 and l["p"] <= .05:
        return "held"
    return "hint" if l["p"] <= .10 else "none"

"""tune - a little tweak to an indicator, only where it makes it better (Khalid, 2026-12-28 20:40 UTC: "Also if the indicators from my notes
new a little bit of tweaking to make them.better do so").

The danger is fitting it to the past, so the rules were fixed before anything was looked at:
  - at most seven changes per indicator, one at a time, each with its reason; the names, the parts and the question stay
  - a change is picked on the years up to 2010 only: it must put the days in a better order by a point or more there, help in both halves of
    those years, and not hurt the indicator's other question
  - the one picked is then judged once on 2011 to today, on the very same days as the first version. It replaces the first version only
    when it is better there too by a point or more, luck would seldom give as big a gain (1 in 10 or less) and its verdict is no worse; on
    made-up markets one indicator in six "improved" by the first of these alone. The first version stays one press away
  - each indicator is decided once and never again, and every change that was tried counts as a try in the luck test."""
from __future__ import annotations

import math

import numpy as np

import atoms as A
import trial as T

STEPS = sorted(A.SPAN)
GAIN, LUCK = 1.0, .10
WAYS = {     # id: (what it does, why)
    "s10": ("averaged over two weeks", "One wild day no longer moves it."),
    "s21": ("averaged over a month", "Short scares wash out and the slower build-up stays."),
    "k21": ("a high reading holds for a month", "What your notes watch for takes weeks to arrive, so it stays lit that long."),
    "k63": ("a high reading holds for three months", "What your notes watch for can take a season to arrive, so it stays lit that long."),
    "fast": ("looks back over shorter spans", "It turns sooner."),
    "slow": ("looks back over longer spans", "Short swings no longer set it off."),
    "all": ("counts only when all of its parts come together", "One loud part alone no longer lifts it."),
    "avg": ("counts how many of its parts are there", "One quiet part alone no longer holds it back.")}


def step(p, d):
    """the part looked at over the next shorter or longer span"""
    if "n" not in p:
        return dict(p)
    i = STEPS.index(p["n"]) + d
    q = dict(p, n=STEPS[i]) if 0 <= i < len(STEPS) else dict(p)
    return q if A.good({k: q[k] for k in ("x", "op", "want", "n") if k in q}) else dict(p)


def parts_for(way, parts):
    return [step(p, {"fast": -1, "slow": 1}[way]) for p in parts] if way in ("fast", "slow") else [dict(p) for p in parts]


def ways(g):
    """the changes that make sense for this one. g: {how, parts, of} ("of" = a whole-brain gauge, whose parts are his to weigh, not ours)"""
    out = ["s10", "s21", "k21", "k63"]
    if g.get("of"):
        return out
    key = lambda ps: [A.key(p) for p in ps]  # noqa: E731
    out += [w for w in ("fast", "slow") if key(parts_for(w, g["parts"])) != key(g["parts"])]
    return out + (["avg" if g["how"] == "all" else "all"] if len(g["parts"]) > 1 else [])


def make(desk, g, v0, way):
    """the changed gauge, 0 to 100 every day, from what was known on that day"""
    if way in ("fast", "slow", "all", "avg"):
        return A.blend(desk, {"parts": parts_for(way, g["parts"]), "how": way if way in ("all", "avg") else g["how"]})[0]
    n, how = int(way[1:]), "mean" if way[0] == "s" else "max"
    return A.place(A.rolling(np.asarray(v0, float), n, how))


def _order(g, y, claim):
    binary = claim["what"].startswith("fall")
    if len(g) < 252 or binary and (y.sum() < 10 or (1 - y).sum() < 10):
        return np.nan
    return float(T.order(g * claim["dir"], y, binary))


def _window(a, b, y, days, lo, hi):
    k = np.isfinite(a) & np.isfinite(b) & np.isfinite(y) & (days >= lo) & (days < hi)
    return a[k], b[k], y[k]


def pick(v0, made, px_of, days, claims, start, split):
    """on the early years alone. made: {way: gauge}; claims: its questions, the one it is known for first. -> (way or None, gain)"""
    best = (None, 0.0)
    for w, v in made.items():
        gain, ok = None, True
        for q, c in enumerate(claims):
            a, b, z = _window(v0, v, T.outcome(px_of(c["of"]), c), days, start, split - c["n"] * 7 // 5)
            g = _order(b, z, c) - _order(a, z, c)
            if q:
                ok &= not g < 0
                continue
            h = len(a) // 2
            gs = [_order(b[s], z[s], c) - _order(a[s], z[s], c) for s in (slice(0, h), slice(h, None))]
            gain, ok = g, bool(g >= GAIN and len(a) >= 1008 and all(x > 0 for x in gs))
            if not ok:
                break
        if ok and gain > best[1]:
            best = (w, gain)
    return best


def judge(v0, v, px, days, claim, split, step_=8):
    """once, on the unseen years, both versions on the same days -> {before, after, gain, p}. p: how often the same two gauges slid along the
    calendar together differ by as much"""
    binary = claim["what"].startswith("fall")
    a, b, y = _window(v0, v, T.outcome(px, claim), days, split, 10 ** 9)
    if len(a) < 1008:
        return None
    o, n = _order(a, y, claim), _order(b, y, claim)
    if not np.isfinite(o + n):
        return None
    d = []
    if binary:
        k = y > .5
        base = k.sum() * (~k).sum()
        z = T.rankdata(b * claim["dir"]) - T.rankdata(a * claim["dir"])
        d = [np.roll(z, s)[k].sum() / base * 100 for s in range(252, len(a) - 252, step_)]
    else:
        q = T.rankdata(y)
        q = (q - q.mean()) / q.std()
        ra, rb = [(r - r.mean()) / r.std() for r in (T.rankdata(a * claim["dir"]), T.rankdata(b * claim["dir"]))]
        f = lambda r, s: 50 + 100 * math.asin(max(-1, min(1, float(np.dot(np.roll(r, s), q)) / len(q)))) / math.pi  # noqa: E731
        d = [f(rb, s) - f(ra, s) for s in range(252, len(a) - 252, step_)]
    d = np.array(d)
    p = max(float((1 + (d >= n - o - 1e-9).sum()) / (1 + len(d))), .5 * math.erfc((n - o - d.mean()) / max(d.std(), 1e-9) / 2 ** .5))
    return {"before": round(o, 1), "after": round(n, 1), "gain": round(n - o, 1), "p": round(p, 4)}


def decide(desk, g, v0, claims, start, split):
    """-> what is written down for good: {way, tried, early, late, on}. The verdict's own condition is the caller's."""
    made = {w: make(desk, g, v0, w) for w in ways(g)}
    w, gain = pick(v0, made, desk.raw, desk.days, claims, start, split)
    out = {"tried": len(made), "way": w, "early": round(gain, 1) if w else None, "late": None}
    if w:
        out["late"] = judge(v0, made[w], desk.raw(claims[0]["of"]), desk.days, claims[0], split)
        out["better"] = bool(out["late"] and out["late"]["gain"] >= GAIN and out["late"]["p"] <= LUCK)
    return out

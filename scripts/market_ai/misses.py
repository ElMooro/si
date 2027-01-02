"""misses - every wrong prediction taken apart: what it expected, what happened, which readings pushed it the wrong way, what else moved,
whether it was wrong or only unlucky, and one change to test.

(Khalid, 2026-12-27 17:47 UTC: "learn when it gets the predictions wrong what went wrong and why".)

A miss is a lean the wrong way: the odds it gave stood on the other side of the usual odds than what happened. Nothing here is a
story: each line is a number that was measured, and "moved at the same time" is said where a cause can't be shown."""
from __future__ import annotations

from math import comb
import re

import numpy as np

import features as F
import focus as FO
import learn as L
import models as M
import quick as K
import series as Q

LEAN = .02                                   # closer to the usual odds than this is no lean at all
SHOCK = 2.5                                  # times the usual size
UNLUCKY, WRONG, GUESS, RARE = "unlucky", "wrong", "guess", "rare"
WATCH = ["px:SPY", "px:TLT", "px:GOLD", "px:OIL", "px:DXY", "px:BTC", "px:HYG", "px:EEM", "px:XLF", "px:SMH", "fred:VIXCLS", "fred:DGS10", "fred:DGS2", "ice:BAMLH0A0HYM2", "fred:T10YIE", "gap:cp_bill", "repo:gap"]
LAG = dict(K.LAG, **{"fred:DGS2": 1, "fred:T10YIE": 1})


def grade(t, i, c):
    """one prediction checked. t: its target, i: the row of its day, c: the call. -> the row that is kept for good, or None while it is open."""
    y = t["y"][i]
    if not np.isfinite(y):
        return None
    x, sd = float(t["x"][i]), float(t["sd"][i])
    return {"id": c["id"], "p": c["odds"], "base": c["base"], "first": c.get("first"), "y": int(y), "x": round(x, 5), "z": round(x / sd, 2) if np.isfinite(sd) and sd > 0 else None, "st": c["standing"], "to": c["until"]}


def lean(r):
    """+1 it leaned to yes, -1 to no, 0 it didn't lean."""
    d = r["p"] - r["base"]
    return 0 if abs(d) < LEAN else 1 if d > 0 else -1


def right(r):
    """True / False, or None when it didn't lean."""
    k = lean(r)
    return None if not k else (k > 0) == bool(r["y"])


def past(p, base, y, days, d, lo=L.UNSEEN):
    """how leans of this size and side did in years its method had not seen -> {n, right, usual}."""
    with np.errstate(all="ignore"):
        g = p - base
        m = np.isfinite(p) & np.isfinite(base) & np.isfinite(y) & (L.years(days) >= lo) & (np.sign(g) == np.sign(d)) & (np.abs(g) >= max(LEAN, abs(d) * .5)) & (np.abs(g) <= max(abs(d) * 1.8, LEAN * 1.5))
    if m.sum() < 60:
        return None
    hit = y[m] if d > 0 else 1 - y[m]
    use = base[m] if d > 0 else 1 - base[m]
    return {"n": int(m.sum()), "right": round(float(hit.mean()), 3), "usual": round(float(use.mean()), 3)}


def tail(n, k, p):
    """chance of k or fewer right in n when each is right with chance p."""
    return float(sum(comb(n, j) * p ** j * (1 - p) ** (n - j) for j in range(k + 1)))


def moved(P, a, b, h):
    """what else moved far for its own habit between the call and its check, largest first. Moved with it, not shown to have caused it."""
    days = K.rows(P)
    out = []
    i = int(np.searchsorted(days, a))
    if i >= len(days) or days[i] != a:
        return out
    for sid in WATCH:
        s = P["ser"].get(sid)
        if s is None:
            continue
        o = K._seen(s, LAG[sid]) if sid in LAG else s
        to = K._to(days, h)
        to[i] = b
        if b > o.t[-1]:
            continue
        now, nxt = o.at(days, F.stale_days(s)), o.at(to, F.stale_days(s))
        c = np.log(nxt / now) if sid.startswith("px:") else nxt - now
        sd = K._past_sd(c, K.WINDOW[h])[i]
        if np.isfinite(c[i]) and np.isfinite(sd) and sd > 0 and abs(c[i] / sd) >= 1.5:
            out.append({"what": s.name, "z": round(float(c[i] / sd), 1), "by": round(float(np.expm1(c[i]) * 100 if sid.startswith("px:") else c[i]), 2), "unit": "%" if sid.startswith("px:") else ""})
    return sorted(out, key=lambda r: -abs(r["z"]))[:4]


def misled(c, r):
    """the readings that pushed it the wrong way, and the ones that pushed the right way."""
    k = lean(r)
    say = lambda want: [n for n, d in c.get("why", {}).get("readings", []) if d == want][:3]  # noqa: E731
    return say(k), say(-k)


def verdict(r, was, live):
    """was: past() of leans like it; live: (graded leans of this prediction so far, how many were right)."""
    n, k = live
    z = abs(r["z"]) if r["z"] is not None else 0
    if was and n >= 20 and tail(n, k, was["right"]) < .05:
        return WRONG, "only %d of its last %d leans here came right, fewer than chance explains" % (k, n)
    if z >= SHOCK:
        return RARE, "the move was %.1f times the usual size, and it leaned against it" % z
    if was and was["right"] > was["usual"] + .02 and r["st"] in ("firm", "weak"):
        return UNLUCKY, "leans like this came right %d times in 100 since 2011, against %d for the usual odds, so some must miss" % (round(100 * was["right"]), round(100 * was["usual"]))
    if was:
        return GUESS, "leans like this came right %d times in 100 since 2011, and the usual odds alone give %d: it knew nothing extra here" % (round(100 * was["right"]), round(100 * was["usual"]))
    return GUESS, "too few leans like this in the past to say it knew anything"


def change(v, c, r):
    """one thing to test because of this miss -> the name of a change (changes.py runs it)."""
    g = [(n, s) for n, s, d in c.get("why", {}).get("groups", []) if d == lean(r)]
    if v == WRONG:
        return "learn from the last 8 years only"
    if v == RARE:
        return "say the usual odds in storms"
    if g and g[0][1] >= .3:
        return "without " + g[0][0]
    return "half as sure" if v == GUESS else "small trees" if c.get("recipe") != "small trees" else "both together"


# ---------------------------------------------------------------- the changes themselves, each tested on history
def menu(names, ser, links=None):
    """every change that can be tried on a prediction."""
    g = sorted({M.GROUPS.get(ser[n.rsplit("|", 1)[0]].group, "Other") for n in names if n.rsplit("|", 1)[0] in ser and n.rsplit("|", 1)[0] not in K._EXTRA})
    yrs = ["learn from the last %d years only" % n for n in (8, 5, 12, 18)]
    return ([FO.MORE, FO.ONLY] if links else []) + (["half as sure", "say the usual odds in storms", yrs[0]] + list(K.RECIPES) + ["without " + x for x in g] + yrs[1:] + ["small trees, last %d years" % n for n in (8, 14)] + ["all core readings, last %d years" % n for n in (8, 14)]
            + ["only " + x for x in g] + ["without %s or %s" % (a, b) for i, a in enumerate(g) for b in g[i + 1:]])


def storms(P, days):
    """days when the VIX stood in the top fifth of its own last year."""
    s = P["ser"].get("fred:VIXCLS")
    if s is None:
        return np.zeros(len(days), bool)
    v = s.at(days, 12)
    out = np.zeros(len(days), bool)
    for i in range(250, len(days)):
        w = v[i - 250:i]
        if np.isfinite(w).sum() > 200 and np.isfinite(v[i]):
            out[i] = v[i] >= np.nanpercentile(w, 80)
    return out


def odds_with(what, cur, X, names, ser, t, days, recipe, storm, links=None):
    """the whole past predicted again with one thing changed. cur: {"p", "base"} as it is now."""
    if what == "half as sure":
        return cur["base"] + .5 * (cur["p"] - cur["base"])
    if what in (FO.MORE, FO.ONLY):                                     # what his notes link to it
        if not links or len(FO.linked(links, t["id"])) < 2:
            return None
        if what == FO.ONLY:
            return K.study(X, names, t, days, "all core readings" if recipe == "its own past" else recipe, without=FO.outside(links, t), more=lambda sid: sid in FO.linked(links, t["id"]))["p"]
        return K.study(FO.scale(X, names, FO.weights(links, t)), names, t, days, "all core readings", more=lambda sid: sid in FO.linked(links, t["id"]))["p"]
    if what == "say the usual odds in storms":
        return np.where(storm, cur["base"], cur["p"])
    m = re.fullmatch(r"(?:learn from the|(small trees|all core readings),) last (\d+) years(?: only)?", what)
    if m:
        return K.study(X, names, t, days, m.group(1) or recipe, look=int(m.group(2)))["p"]
    if what in K.RECIPES:
        return None if what == recipe else K.study(X, names, t, days, what)["p"]
    of = lambda sid: M.GROUPS.get(ser[sid].group, "Other") if sid in ser else "The calendar"  # noqa: E731
    rc = "all core readings" if recipe == "its own past" else recipe                   # its own past has only a reading or two; leaving some out needs the others in
    if what.startswith("only "):
        return K.study(X, names, t, days, rc, without=lambda sid: of(sid) != what[5:])["p"]
    g = what[8:].split(" or ")
    return K.study(X, names, t, days, rc, without=lambda sid: of(sid) in g)["p"]


def test(p, cur, t, days):
    """did the change bring the odds nearer the truth, on the years a method may be chosen on and on the ones after?"""
    b = 2 * max(5, K.WINDOW[t["h"]])
    a, z = L.better(p, cur["p"], t["y"], days, 2003, L.UNSEEN - 1, b), L.better(p, cur["p"], t["y"], days, L.UNSEEN, 2100, b)
    if not z or z["luck"] is None:
        return None
    if z["luck"] < .003:                                               # a small chance is measured with more draws, so that many tries can still be counted
        m = np.isfinite(p) & np.isfinite(cur["p"]) & np.isfinite(t["y"]) & (L.years(days) >= L.UNSEEN)
        z["luck"] = L.boot((cur["p"][m] - t["y"][m]) ** 2 - (p[m] - t["y"][m]) ** 2, b, 60000)
    var = float(np.nanmean(t["y"]) * (1 - np.nanmean(t["y"])))
    return {"early": None if not a else round(a["gain"] / var, 4), "late": round(z["gain"] / var, 4), "luck": round(z["luck"], 4)}


def decide(r, tries):
    """trial: it helped in both parts and too clearly for luck, counting everything tried so far. out: it didn't."""
    if r and r["early"] is not None and r["early"] > 0 and r["late"] > 0 and r["luck"] < .05 / max(tries, 1):
        return "trial"
    return "hint" if r and (r["early"] or 0) > 0 and r["late"] > 0 and r["luck"] < .05 else "out"

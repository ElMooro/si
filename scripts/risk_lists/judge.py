"""judge - one row of his lists through the three crises: its daily vote, and what that vote is worth. Arithmetic only.

The vote and the tests are the risk switch's own (aws/lambdas/justhodl-risk-on-off/source), so a row of a list and a metric of the page are
measured with the same ruler."""
import math
import sys
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parents[2]
for _p in ("scripts/watch_barometers", "scripts/risk_lists", "aws/lambdas/justhodl-risk-on-off/source"):
    sys.path.insert(0, str(ROOT / _p))
import grid as G  # noqa: E402
import ro_core as C  # noqa: E402
import ro_crisis as K  # noqa: E402
import rules  # noqa: E402

GOOD = 10                                                          # at most this many of 100 lucky copies, for a crisis record and for 1996-2010


class Table:
    """the US sessions and the S&P 500 on them, and everything that is asked of them more than once"""

    def __init__(t, days, spx):
        t.days, t.spx, t.n = days, spx, len(days)
        t.num = np.array([G.dn(d) for d in days])
        t.frames = K.frames(days, spx)
        t.ret, t.low = C.ahead(spx)
        wk = [i for i in C.weeks(days) if days[i] >= "1996-01-01"]
        t.early, t.late = C.inside(wk, days, C.EARLY), C.inside(wk, days, C.LATE)

    def on(t, rows, late=0):
        """a history on the sessions: counted from the day it was out, and for no longer than its own rhythm allows. late: sessions it comes out after its date"""
        x = np.array([(a, b) for a, b in rows if b is not None and math.isfinite(b)], float)
        if len(x) < 30:
            return None
        d, v = x[:, 0], x[:, 1]
        sp = G.spacing(d)
        lag, keep = G.lag_of(sp)
        if sp <= 8:
            keep = min(keep, max(14, 2.5 * sp))
        i = np.searchsorted(d + lag, t.num, side="right") - 1
        age = np.where(i >= 0, t.num - (d + lag)[np.maximum(i, 0)], 1e9)
        out = np.where(age <= keep, v[np.maximum(i, 0)], np.nan)
        return ago(out, late) if late and sp <= 4 else out


def ago(x, n):
    return np.concatenate([np.full(n, np.nan), x[:-n]])


def mean(x, n, need):
    ok = np.isfinite(x)
    s, k = np.cumsum(np.where(ok, x, 0)), np.cumsum(ok)
    s2, k2 = s.copy(), k.copy()
    s2[n:] -= s[:-n]
    k2[n:] -= k[:-n]
    with np.errstate(all="ignore"):
        return np.where(k2 >= need, s2 / k2, np.nan)


def vote(x, way):
    """+1 risk on, -1 risk off, 0 on its line, None: no vote that day"""
    what, side = way
    if what in ("px", "ratio"):
        base = mean(x, 200, 180)
    elif what in ("spread", "growth"):
        base = mean(x, 252, 226)
    elif what == "rate":
        base = ago(x, 63)
    elif what == "money":
        with np.errstate(all="ignore"):
            x = 100 * (x / ago(x, 63) - 1)
        base = mean(x, 756, 600)
    else:
        base = np.full(len(x), {"zero": 0.0, "zero1": 1.0, "fifty": 50.0}[what])
    d = (x - base) * (1 if side == "above" else -1)
    d = np.where(np.abs(d) <= 1e-9 * (1 + np.abs(base)), 0, d)
    return [None if v != v else int(np.sign(v)) for v in d]


def read(s, t, atom):
    """the row's own numbers on the sessions: a history, or a sum of histories (TVC:US10Y-TVC:US02Y)"""
    if not G.is_expr(s):
        return atom(s)
    def leg(k):
        x = atom(k)
        if x is None:
            raise KeyError(k)
        return x
    try:
        return G.ev(G.parse(s), leg)
    except KeyError:
        return atom(s)


CODE = {"held": "y", "failed": "n", "late": "l"}


def result(v, t):
    """what the page shows of a row"""
    live = [i for i, x in enumerate(v) if x is not None]
    if len(live) < 250:
        return None
    j = K.judge(v, t.days, t.frames)
    a = K.alarms(v, t.days, t.spx, t.frames)
    onoff = [None if x is None else x > 0 for x in v]
    o = [C.odds(onoff, ix, t.ret, t.low) for ix in (t.early, t.late)]
    i = live[-1]
    fresh = t.n - 1 - i <= 12
    k = i
    while fresh and k > 0 and v[k - 1] == v[i]:
        k -= 1
    lucky = j["luck"] is None or j["luck"] > GOOD
    return {"c": "".join(CODE[j[f["id"]]["s"]] for f in t.frames), "repo": j["repo"]["s"], "stay": [j[f["id"]].get("stay") for f in t.frames], "luck": j["luck"], "false": a["a_year"],
            "early": [o[0][k2] for k2 in ("fall_on", "fall_off", "luck")] if o[0] else None, "late": [o[1][k2] for k2 in ("fall_on", "fall_off", "luck")] if o[1] else None,
            "from": t.days[live[0]], "now": v[i] if fresh else None, "since": t.days[k] if fresh else None,
            "top": bool(j["all3"] and not lucky and o[0] and o[0]["luck"] is not None and o[0]["luck"] <= GOOD)}

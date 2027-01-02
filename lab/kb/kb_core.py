"""The rules of Khalid's best setup, on monthly bars (pure: no input, no output; nothing later than the month it is for).

His words, Jan 2 2027: "how the stock was in accumulation with very tight bollinger band ... between n 2013 and 2021 then it brokenout of the
range with force and heavy volume. Came back to test the upper band of that channel and held then just took off."

base       the longest of 120 ... 36 months in which the closes went nowhere: top over bottom no wider than the name's own monthly swings would
           have carried a walk at random (q), never over 3 to 1, and no data fault inside
tight      the width of the monthly Bollinger bands (20, 2) among the narrowest quarter of its own last ten years
breakout   a month that moved two of the base's own monthly swings or more, on twice the usual volume or more; dated by the first close over the
           base's top, that month or one of the next two
retest     a month whose low came back to within 10% of the old top; it held when a month closed over the top and above the month before
failed     a month closed under the middle of the old range
The figures were fixed on general grounds before the long test ran, not fitted to ESOA; record.py shows what moving each of them does."""
import numpy as np
from numpy.lib.stride_tricks import sliding_window_view as W

np.seterr(all="ignore")
LENGTHS = (120, 108, 96, 84, 72, 60, 48, 36)
RULES = {"q": 1.0, "ratio": 3.0, "tight": .25, "force": 2.0, "vol": 2.0, "touch": 1.10, "wait": 36}
COLS = "o h l c a ao v d n z b x w g dw dm".split()
PIN_RANGE, PIN_JUMP = .03, 1.10
SETTLED = "held testing breakout off failed base".split()


def dense(z, keys=COLS):
    """a packed bank (names, i0, cnt, months and one value a name and month) -> {column: names x months}"""
    cnt, n, t = z["cnt"], len(z["cnt"]), len(z["months"])
    row, col = np.repeat(np.arange(n), cnt), z["m"].astype(int)
    out = {"names": np.array([str(x) for x in z["names"]]), "months": [str(m) for m in z["months"]], "i0": np.asarray(z["i0"]), "cnt": np.asarray(cnt)}
    for k in keys:
        if k in z:
            a = np.full((n, t), np.nan, np.float32)
            a[row, col] = z[k]
            out[k] = a
    return out


def roll(f, x, n):
    """f over the n months that end with each month"""
    o = np.full(x.shape, np.nan, np.float32)
    if x.shape[1] >= n:
        o[:, n - 1:] = f(W(x, n, axis=1), axis=-1)
    return o


def lag(x, k):
    o = np.full(x.shape, np.nan, np.float32)
    if k > 0:
        o[:, k:] = x[:, :-k]
    elif k < 0:
        o[:, :k] = x[:, -k:]
    else:
        o[:] = x
    return o


def copp(c):
    """the chart's Copp button on month ends: 10-month weighted average (the newest counts most) of the 14-month plus the 11-month change"""
    s = 100 * (c / lag(c, 14) - 1) + 100 * (c / lag(c, 11) - 1)
    o = np.zeros(c.shape)
    for k in range(10):
        o = o + (10 - k) * lag(s, k)
    return o / 55


def prep(D):
    c = D["c"]
    lc = np.log(c)
    D["r"] = lc - lag(lc, 1)
    D["bbw"] = 4 * roll(np.std, c, 20) / roll(np.mean, c, 20)
    b, t = D["bbw"], c.shape[1]
    p = np.full(c.shape, np.nan, np.float32)
    for k in range(39, t):
        w = b[:, max(0, k - 119):k + 1]
        n = np.isfinite(w).sum(1)
        p[:, k] = np.where(n >= 20, (w <= b[:, k:k + 1]).sum(1) / n, np.nan)
    D["bbp"] = p
    D["bbp12"] = np.stack([np.nanmin(p[:, max(0, k - 11):k + 1], axis=1) for k in range(t)], 1)
    D["has_v"] = np.nansum(D["v"], 1) > 0 if "v" in D else np.zeros(len(c), bool)
    if "d" in D:
        D["adv"] = roll(np.mean, D["d"] / D["n"], 3)
        D["trd"] = roll(np.mean, D["z"] / D["n"], 3)
        days = lag(roll(np.nanmean, D["n"], 12), 1)
        pace = np.where(D["n"] >= 3, D["v"] / D["n"] * np.where(D["n"] < .7 * days, days, D["n"]), np.nan)     # a month still running: its pace
        D["vx"] = pace / lag(roll(np.nanmean, D["v"], 12), 1)
    else:
        D["vx"] = np.full(c.shape, np.nan, np.float32)
    D["sig36"] = roll(np.std, D["r"], 36)
    return D


def bases(D, R=RULES):
    """for every name and month: length of the base that ends with it (0 = none), its top, bottom, q and monthly swing"""
    c, r = D["c"], D["r"]
    L = np.zeros(c.shape, np.int16)
    top, bot, q, s = (np.full(c.shape, np.nan, np.float32) for _ in range(4))
    bad = np.nan_to_num(D["b"]) if "b" in D else np.zeros(c.shape, np.float32)
    for n in LENGTHS:
        hi, lo, sd = roll(np.max, c, n), roll(np.min, c, n), roll(np.std, r, n - 1)
        x = np.log(hi / lo) / (sd * np.sqrt(n))
        ok = (x <= R["q"]) & (hi / lo <= R["ratio"]) & (roll(np.nanmax, bad, n) < 1) & (L == 0)
        L[ok], top[ok], bot[ok], q[ok], s[ok] = n, hi[ok], lo[ok], x[ok], sd[ok]
    return L, top, bot, q, s


def pinned(D):
    """takeover bids: a jump within the last year, and now a price that hardly moves (five sessions within 3%)"""
    t = D["c"].shape[1]
    if "x" not in D:
        return np.zeros(D["c"].shape, bool)
    far = np.stack([np.nanmax(D["x"][:, max(0, k - 11):k + 1], axis=1) for k in range(t)], 1)
    return (D["w"] < PIN_RANGE) & (far >= PIN_JUMP)


def breakouts(D, B, R=RULES, ok=None):
    """every breakout, at least a year apart in a name; a market without volume is judged on its move alone and says so"""
    L, top, bot, q, s = B
    c, P, t = D["c"], lag(top, 1), D["c"].shape[1]
    Ls = np.zeros_like(L)
    Ls[:, 1:] = L[:, :-1]
    force, vol = D["r"] / lag(s, 1), D["vx"]
    th = (Ls > 0) & (force >= R["force"]) & ((vol >= R["vol"]) | ~D["has_v"][:, None]) & (lag(D["bbp12"], 1) <= R["tight"])
    if "b" in D:
        th &= ~(D["b"] >= 1)
    if ok is not None:
        th &= ok[:, None]
    out, last = [], {}
    for a, k in zip(*np.nonzero(th)):
        for b in range(k, min(k + 3, t)):
            if c[a, b] > P[a, k]:
                if not (a in last and b - last[a] < 12):
                    last[a] = b
                    out.append({"a": int(a), "b": int(b), "k": int(k), "L": int(Ls[a, k]), "P": float(P[a, k]), "B": float(bot[a, k - 1]), "force": float(force[a, k]),
                                "vol": float(vol[a, k]), "q": float(q[a, k - 1]), "tight": float(D["bbp12"][a, k - 1]), "width": float(np.nanmin(D["bbw"][a, max(0, k - 12):k]))})
                break
    return out


def after(D, e, R=RULES):
    """(first month back at the top, the months a retest held, the month it failed)"""
    a, b, P = e["a"], e["b"], e["P"]
    mid, c, l, t = (P * e["B"]) ** .5, D["c"][e["a"]], D["l"][a], D["c"].shape[1]
    touch = first = fail = None
    held = []
    for s in range(b + 1, min(b + 1 + R["wait"], t)):
        if not np.isfinite(c[s]):
            break
        if c[s] < mid:
            fail = s
            break
        if l[s] <= P * R["touch"]:
            touch = s
            first = first or s
        if touch is not None and c[s] > P and c[s] > c[s - 1] and not (held and s - held[-1] < 6):
            held.append(s)
            touch = None
    return first, held, fail


def stage(D, B, e, a):
    """where a name stands in its newest month: (stage, word) or None.  e = its latest breakout with first, held and fail filled in"""
    t = D["c"].shape[1] - 1
    c, l = D["c"][a], D["l"][a]
    if e is not None and t - e["b"] <= RULES["wait"] and not (e["fail"] is not None and e["fail"] < t - 11):
        far = c[t] / e["P"] - 1
        if e["fail"] is not None:
            return "failed", "closed under the middle of the old range"
        if c[t] < e["P"]:
            return "testing", "slipped back under the top, not failed"
        if e["held"] and e["held"][-1] >= t - 2 and far <= .35:
            return "held", "retest held"
        if t > e["b"] and l[t] <= e["P"] * RULES["touch"]:
            return "testing", "testing the top now"
        if e["b"] >= t - 2 and far <= .6:
            return "breakout", "just broke out"
        return "off", "already taken off" if far > .35 else "above the top, no fresh retest"
    if B[0][a, t] > 0 and D["bbp"][a, t] <= RULES["tight"]:
        return "base", "still in the base, bands tight"
    return None

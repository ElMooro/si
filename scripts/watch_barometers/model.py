"""model - from banked histories to one gauge per list. Nothing is fitted by hand: a list's rows vote, each with the sign its own
past gave it (learned each January from the years before, never from the year it is used in), and the vote is ranked against the
list's own past up to that week."""
from __future__ import annotations

import bisect

import numpy as np

import grid as G

# what each subject is, how far ahead a call about it is judged (weeks), and whether a rise is good news (1), bad news (-1) or neither (0)
SUBJECTS = {
    "spx": ("S&P 500", 13, 1), "world": ("world stocks outside the US", 13, 1), "em": ("emerging-market stocks", 13, 1),
    "china": ("Shanghai stocks", 13, 1), "hsi": ("Hong Kong stocks", 13, 1), "nikkei": ("Japan's Nikkei", 13, 1),
    "btc": ("bitcoin", 13, 1), "gold": ("gold", 13, 0), "oil": ("oil", 13, 0), "copper": ("copper", 13, 1),
    "dxy": ("the dollar", 13, 0), "eur": ("the euro", 13, 0), "jpy": ("the dollar against the yen", 13, 0),
    "us2y": ("the US 2-year yield", 13, 0), "us10y": ("the US 10-year yield", 13, 0), "credit": ("company credit spreads", 13, -1),
    "cpi": ("US inflation", 26, -1), "housing": ("US home building", 26, 1), "rec": ("US business activity", 26, 1)}
POINTS = ("us2y", "us10y", "credit", "cpi")            # these move in points, the rest in per cent
CORE = ("SPCFD:SPX", "XETR:DAX", "TVC:NI225", "TVC:HSI", "AMEX:EEM", "SSE:000001", "COINBASE:BTCUSD", "TVC:GOLD", "FRED:DCOILWTICO",
        "TVC:USOIL", "COMEX:HG1!", "FRED:PCOPPUSDM", "TVC:DXY", "FX:EURUSD", "FX:USDJPY", "FRED:DGS2", "FRED:DGS10", "FRED:BAA10Y",
        "FRED:CPIAUCSL", "FRED:HOUST", "FRED:USPHCI", "FRED:USREC")
VARIANTS = ("q", "y", "l")                             # each row's 13-week change, 52-week change, level (rates only)


def enough(x):
    """A year and a month of weeks; or four weeks and still trading: a share or fund that has just been listed has its price and its chart on
    the page, and no say in the gauge until it has two years of its own (z needs 104 weeks)."""
    k = np.isfinite(x)
    return k.sum() >= 60 or (k.sum() >= 4 and k[-9:].any() and np.flatnonzero(k)[0] > len(x) - 70)


class Table:
    """Every usable row on the weekly grid: X values, rt moves in points, sp spacing in days."""

    def __init__(t, g, series, ids, key=None, pace=None):
        """series: id -> (days, values, mode, name, unit); ids: every row of every list, spreads included; key: row -> what it is read
        from, so that ten codes for one thing are ten rows on the page and one vote in the gauge; pace: row -> days between the readings of
        what it is read from (a yearly figure carried week by week is still a yearly figure)."""
        t.key = key or {}
        t.g, V, t.sp, t.rt = g, {}, {}, {}
        for s, (d, v, mode, name, unit) in series.items():
            d, v = G.changed(d, v, mode)
            x, sp = G.onto(g, d, v)
            if enough(x):
                V[s], t.sp[s] = x, max(sp, (pace or {}).get(s, 0))
                t.rt[s] = mode in ("yoy", "mom", "chg") or G.is_rate(s, name, unit, x)
        t.missing_leg = 0
        for s in ids:
            if s in V or not G.is_expr(s):
                continue
            e = G.parse(s)
            try:
                x = G.ev(e, lambda k: V[k])
            except KeyError:
                t.missing_leg += 1
                continue
            if np.isfinite(x).sum() >= 60:
                V[s], t.sp[s] = x.astype(np.float32), max(t.sp[k] for k in G.legs(e))
                t.rt[s] = bool(np.nanmin(x) <= 0 or ("-" in s and not s.startswith("1/") and np.nanmin(x) < .2 * np.nanmedian(x))
                               or ("-" in s and "/" not in s and all(t.rt[k] for k in G.legs(e))))          # one yield less another is in points, also where it never came near zero
        t.names = sorted(V)
        t.ix = {s: i for i, s in enumerate(t.names)}
        t.X = np.stack([V[s] for s in t.names])
        rt = np.array([t.rt[s] for s in t.names])
        slow = np.array([t.sp[s] for s in t.names]) > 45
        with np.errstate(all="ignore"):
            L = np.where(rt[:, None], t.X, np.log(np.where(t.X > 0, t.X, np.nan)))
        c13 = L - G.shift(L, 13)
        c13[slow] = np.nan
        least = np.where(rt, 0, 5e-4)[:, None]            # a pegged currency's last decimals are not news
        t.F = {"q": G.z(c13, least=least), "y": G.z(L - G.shift(L, 52), least=least)}
        t.F["q"][slow] = t.F["y"][slow]                   # a quarterly or yearly figure has no 13-week change: it votes with its change on a year, not with silence
        lv = G.z(L)
        lv[~rt] = t.F["y"][~rt]                           # and a price has no usual level
        t.F["l"] = lv

    def get(t, s):
        return t.X[t.ix[s]].astype(float) if s in t.ix else np.full(t.g.n, np.nan)


def targets(t, series):
    """Each subject week by week, as known that week; `rec_true` marks the recession weeks at their true time."""
    g, T = t.g, {}

    def lg(s):
        with np.errstate(all="ignore"):
            return np.log(t.get(s))
    for k, s in dict(spx="SPCFD:SPX", dxy="TVC:DXY", gold="TVC:GOLD", em="AMEX:EEM", jpy="FX:USDJPY", eur="FX:EURUSD", btc="COINBASE:BTCUSD",
                     china="SSE:000001", hsi="TVC:HSI", nikkei="TVC:NI225", housing="FRED:HOUST", rec="FRED:USPHCI").items():
        T[k] = lg(s)
    T["us10y"], T["us2y"], T["credit"] = t.get("FRED:DGS10"), t.get("FRED:DGS2"), t.get("FRED:BAA10Y")
    old, new = lg("FRED:DCOILWTICO"), lg("TVC:USOIL")
    T["oil"] = np.where(np.isfinite(old), old, new)
    # copper: the monthly world price, at the middle of its month, until the daily future begins
    T["copper"] = lg("COMEX:HG1!")
    if "FRED:PCOPPUSDM" in series:
        d, v = series["FRED:PCOPPUSDM"][:2]
        m = np.log(G.onto(g, d, v, early=37)[0].astype(float))
        both = np.flatnonzero(np.isfinite(T["copper"]) & np.isfinite(m))
        if len(both):
            T["copper"] = np.where(np.isfinite(T["copper"]), T["copper"], m + T["copper"][both[0]] - m[both[0]])
    w = [lg(s) for s in ("XETR:DAX", "TVC:NI225", "TVC:HSI")]
    d = np.stack([x - G.shift(x, 1) for x in w])
    n = np.isfinite(d).sum(0)
    W = np.cumsum(np.where(n > 0, np.nansum(d, 0) / np.maximum(n, 1), 0))
    W[(n < 1) | (g.days < G.dn("1988-06-01"))] = np.nan
    T["world"] = W
    c = lg("FRED:CPIAUCSL")
    T["cpi"] = (c - G.shift(c, 52)) * 100
    rec = np.zeros(g.n) * np.nan
    if "FRED:USREC" in series:
        rec = G.onto(g, *series["FRED:USREC"][:2], early=52)[0].astype(float)
    return T, rec


def yearly(g):
    y = np.arange(g.year[0], g.year[-1] + 1)
    e = np.searchsorted(g.year, y, side="right")
    return y, lambda M: np.concatenate([np.zeros((M.shape[0], 1)), np.cumsum(M, 1, dtype=np.float64)], 1)[:, e]


def signs(g, Z, now):
    """For each row and week: the link between the row and what the subject was doing at the same time, over all years before this one."""
    yrs, B = yearly(g)
    ok = np.isfinite(Z) & np.isfinite(now)[None]
    A, Y = np.where(ok, Z, 0).astype(np.float64), np.where(ok, now[None], 0.0)
    n, a, b, ab, a2, b2 = B(ok), B(A), B(Y), B(A * Y), B(A * A), B(Y * Y)
    with np.errstate(all="ignore"):
        r = (ab / n - a / n * b / n) / np.sqrt((a2 / n - (a / n) ** 2) * (b2 / n - (b / n) ** 2))
    r[(n < 104) | ~np.isfinite(r)] = 0
    S = np.zeros(Z.shape, np.float32)
    for j, y0 in enumerate(yrs):
        if j:
            S[:, g.year == y0] = r[:, j - 1][:, None]
    return S


def composite(Z, S=None):
    """The rows' vote. S None: every row counts as it stands (country tables, shelves). Returns the mean and each row's weight."""
    f = np.isfinite(Z)
    w = f.astype(np.float32) if S is None else np.where(np.abs(S) > .05, np.sign(S), 0) * f
    k = np.abs(w).sum(0)
    need = max(1, min(3, .25 * len(Z)))
    with np.errstate(all="ignore"):
        c = (np.where(f, Z, 0) * w).sum(0) / k
    c[(f.sum(0) < need) | (k < 1)] = np.nan
    return c, w


def rank(c, mn=104):
    """0-100: where this week stands among all weeks up to it."""
    out, seen = np.full(len(c), np.nan, np.float32), []
    for i, v in enumerate(c):
        if v == v:
            bisect.insort(seen, v)
            if len(seen) >= mn:
                lo, hi = bisect.bisect_left(seen, v), bisect.bisect_right(seen, v)
                out[i] = 100 * (lo + hi) / 2 / len(seen)
    return out


def variants(kind):
    return VARIANTS if kind in ("b", "w") else ("q", "y")


def turn(c):
    """1: a high vote reads high on the gauge; -1: the gauge is turned, so that high means alarm (or strength) as the list is meant."""
    if c["k"] != "b":
        return 1
    good = SUBJECTS.get(subject(c))[2]
    return (-1 if good == 1 else 1) if c["f"] == "a" else (-1 if good == -1 else 1)


def subject(c):
    return c["s"] if c["s"] in SUBJECTS else "spx"


def votes(t, T, lists, cat, only=None, side=None, group=None, fell=None):
    """The vote of every list in each way of reading its rows: {list: {variant: weekly vote}}; `only` keeps the one frozen variant.
    group: row -> family; a frozen variant then also returns each family's part of the vote, week by week.
    side(list, row): what the row itself says about the subject (1 for it, -1 against it, 0 nothing: then its own past decides).
    fell: what each row did in 2008 and in the Covid crash (crashes.py). Where neither the row nor its past has a word to say, the way it went
    in those crashes is its vote, from the day after them on, so that no past test ever knew it early."""
    out, memo, rows = {}, {}, {}
    for lid, ids in lists.items():
        if cat[lid]["k"] == "b":
            rows.setdefault(subject(cat[lid]), set()).update(t.ix[x] for x in ids if x in t.ix)
    for lid, ids in lists.items():
        c, s = cat[lid], subject(cat[lid])
        full = [x for x in ids if x in t.ix]
        first = {}
        for i, x_ in enumerate(full):
            first.setdefault(t.key.get(x_, x_), i)
        once = sorted(first.values())
        m = [t.ix[full[i]] for i in once]
        out[lid] = {}
        for v in (variants(c["k"]) if only is None or only.get(lid) is None else [only[lid]]) if m else ():
            if c["k"] == "b":
                if (s, v) not in memo:
                    r = sorted(rows[s])
                    memo[s, v] = {k: i for i, k in enumerate(r)}, signs(t.g, t.F[v][r], T[s] - G.shift(T[s], 13))
                at, S = memo[s, v]
                S = S[[at[k] for k in m]]
                if side is not None:
                    for i, k in enumerate(m):
                        said = side(lid, t.names[k])
                        if said:
                            S[i] = said
                        elif fell is not None and SUBJECTS[s][2]:
                            S[i] = fell.vote(k, S[i], SUBJECTS[s][2])
                x, w = composite(t.F[v][m], S)
            else:
                x, w = composite(t.F[v][m])
            if np.isfinite(x).sum() >= 60:
                if only is None:
                    out[lid][v] = x
                    continue
                every = np.zeros(len(full), np.float32)
                every[once] = w[:, -1]
                out[lid][v] = (x, every, [t.ix[k] for k in full])
                if group:
                    out[lid]["parts"] = parts(t.F[v][m], w, [group(t.names[k]) for k in m], turn(c))
    return out


def parts(Z, w, fam, k):
    """How the vote splits by family: {family: (rows, share of them pointing to the high answer each week, 50 when split evenly)}."""
    out = {}
    for f in dict.fromkeys(fam):
        i = [j for j, x in enumerate(fam) if x == f]
        a = Z[i] * w[i] * k
        n = (np.isfinite(a) & (w[i] != 0)).sum(0)
        with np.errstate(all="ignore"):
            s = 50 + 50 * ((a > .25).sum(0) - (a < -.25).sum(0)) / n
        out[f] = (len(i), np.where(n >= max(1, .25 * len(i)), s, np.nan))
    return out


STOCK = ("NASDAQ:", "NYSE:", "AMEX:", "TSX:", "XETR:", "LSE:", "TSE:", "HKEX:", "KRX:", "OTC:")


def guess(lid, name, ids, tags):
    """A place for a list the catalog has not met (a fresh capture can bring one): read as a barometer of the S&P 500 until it is sorted."""
    eco = [x.split(":")[1][2:] for x in ids if x.startswith("ECONOMICS:")]
    st = sum(x.startswith(STOCK) for x in ids)
    k = "w" if len(eco) >= .7 * len(ids) and len(set(eco)) <= 2 else "s" if st >= .7 * len(ids) else "b"
    w = "".join(ch for ch in (name or "").upper() if ch.isalnum() or ch == " ").split()
    base = ("".join(x[0] for x in w[:4]) if len(w) > 1 else (w[0][:4] if w else "NEW")) or "NEW"
    tag, n = base, 1
    while tag in tags:
        n += 1
        tag = base[:3] + str(n)
    return {"g": "MX", "s": "spx", "f": "s", "k": k, "t": tag, "l": name or "New list", "new": 1}

"""assets - how the asset classes should behave: every market's odds of beating cash, and their order against each other."""
from __future__ import annotations

import numpy as np

import features as F
import learn as L
import series as Q
import sources

CLASSES = ["stocks", "sectors", "bonds", "commodities", "currencies", "crypto"]
OWN = ("4-week return", "3-month return", "6-month return", "12-month momentum (last month left out)", "return over 5 years", "swings", "distance from its 40-week average", "fall from its 12-month high",
       "link to the S&P 500")
# the handful of readings most desks would put beside any market; the wide method reads everything instead
CORE = ["px:SPY", "fred:VIXCLS", "gap:vix_term", "ice:BAMLH0A0HYM2", "ice:BAMLC0A0CM", "fred:BAA10Y", "fred:DGS10", "fred:DGS2", "gap:10y3m", "gap:10y2y", "fred:T10YIE", "fred:DFII10", "px:DXY", "px:OIL",
        "px:GOLD", "px:COPPER", "gap:cp_bill", "repo:gap", "eng:liquidity-history:weekly/net", "fred:WRESBAL", "fred:CPIAUCSL:12m", "fred:PAYEMS:3m", "fred:INDPRO:3m", "fred:UNRATE:12m", "fred:ICSA",
        "fred:M2SL:12m", "eng:earnings-growth/history:fields/net", "eng:smart-money-reads/history:cols/crowd", "eng:smart-money-reads/history:cols/fear", "web:sf_news", "web:epu", "web:gpr:gprd"]


def own(P):
    """[assets x weeks x own readings], volatility a year, forward returns by horizon."""
    days, ids = P["days"], [a[0] for a in sources.ASSETS if a[0] in P["px"]]
    n = len(days)
    X, vol, fwd = np.full((len(ids), n, len(OWN)), np.nan), np.full((len(ids), n), np.nan), {28: [], 91: []}
    spy = Q.Series("s", "", "", "", P["px"]["SPY"])
    wk = np.log(spy.at(days, 12) / spy.at(days - 7, 12))
    for i, a in enumerate(ids):
        px = P["px"][a]
        s = Q.Series(a, "", "", "", px)
        lg = lambda d, st=12, s=s: np.log(s.at(d, st))  # noqa: E731
        v = F.past_vol(px, days, 63)
        v = np.where(v < 0.02, np.nan, v)
        vol[i] = v
        now = lg(days)
        back = np.stack([lg(days - 7 * k) for k in range(53)])
        with np.errstate(all="ignore"):
            X[i, :, 0] = (now - back[4]) / (v * np.sqrt(4 / 52))
            X[i, :, 1] = (now - back[13]) / (v * np.sqrt(13 / 52))
            X[i, :, 2] = (now - back[26]) / (v * np.sqrt(.5))
            X[i, :, 3] = (back[4] - back[52]) / (v * np.sqrt(48 / 52))
            X[i, :, 4] = (back[52] - lg(days - 1826)) / (v * 2)
            X[i, :, 5] = np.log(v / F.past_vol(px, days, 756))
            X[i, :, 6] = (now - np.nanmean(back[:41], 0)) / (v * np.sqrt(20 / 52))
            X[i, :, 7] = (now - np.nanmax(back, 0)) / v
            r = np.stack([lg(days - 7 * k) - lg(days - 7 * k - 7) for k in range(52)])
            m = np.stack([np.interp(days - 7 * k, days, wk, left=np.nan) for k in range(52)])
            c = np.nanmean((r - np.nanmean(r, 0)) * (m - np.nanmean(m, 0)), 0) / (np.nanstd(r, 0) * np.nanstd(m, 0))
            X[i, :, 8] = c
        for h in fwd:
            fwd[h].append(F.fwd(px, days, h))
        # history needed before a market takes part: one year of its own prices
        X[i, ~np.isfinite(back[52])] = np.nan
    return ids, np.clip(X, -5, 5), vol, {h: np.array(v) for h, v in fwd.items()}


def pooled(P, ids, X, vol, fwd, h, fit, core, first=L.FIRST_RAW, seed=0, only_last=False):
    """one set of lessons across every market: its own readings, its class and the core readings of the day."""
    n, days, yr = len(P["days"]), P["days"], L.years(P["days"])
    cls = {a[0]: CLASSES.index(a[2]) for a in sources.ASSETS}
    M = P["X"][:, core]
    y = np.clip(fwd / (vol * np.sqrt(h / 365)), -3, 3)
    rows = np.isfinite(X[:, :, 3]) & np.isfinite(vol)
    A, T = np.nonzero(rows)
    C = np.array([cls[ids[a]] for a in A])
    Z = np.column_stack([X[A, T], *(C == k for k in range(len(CLASSES))), M[T]]).astype(np.float32)
    yy = y[A, T]
    out = np.full(rows.shape, np.nan)
    for Y in ([yr.max() + 1] if only_last else range(first, yr.max() + 1)):
        cut = days[-1] + 1 if only_last else Q.dn("%d-01-01" % Y)
        tr = np.isfinite(yy) & (days[T] + h < cut)
        te = (T == n - 1) if only_last else (yr[T] == Y)
        if tr.sum() < 1500 or not te.any():
            continue
        f = fit(Z[tr], yy[tr], Y + seed)
        out[A[te], T[te]] = f(Z[te])
    return out


def cores(P):
    want = {}
    for i, (s, k) in enumerate(P["names"]):
        if s in CORE and k in ("level", "chg91", "chg28"):
            want[s, k] = i
    return sorted(want.values())


def judge_order(ids, score, fwd, days, h, lo, hi, vol=None):
    """every h days: rank the markets, compare the top third with holding them all, and count how well order matched."""
    yr = L.years(days)
    step = h // 7
    recs = []
    for off in range(step):
        idx = [t for t in range(off, len(days), step) if lo <= yr[t] <= hi]
        for t in idx:
            a = np.flatnonzero(np.isfinite(score[:, t]) & np.isfinite(fwd[:, t]))
            if len(a) < 12:
                continue
            o = a[np.argsort(-score[a, t], kind="mergesort")]
            k = len(a) // 3
            rk = lambda z: np.argsort(np.argsort(z))  # noqa: E731
            recs.append((t, np.corrcoef(rk(score[a, t]), rk(fwd[a, t]))[0, 1], fwd[o[:k], t].mean(), fwd[o[-k:], t].mean(), fwd[a, t].mean()))
    if len(recs) < 60:
        return None
    r = np.array(sorted(recs))
    n = 365.0 / h
    b = 2 * step
    return {"n": len(r), "ic": float(r[:, 1].mean()), "ic_luck": L.boot(r[:, 1], b), "top_y": float(r[:, 2].mean() * n), "all_y": float(r[:, 4].mean() * n), "low_y": float(r[:, 3].mean() * n),
            "gain_luck": L.boot(r[:, 2] - r[:, 4], b), "spread_luck": L.boot(r[:, 2] - r[:, 3], b)}


def line(x):
    return "none" if not x else "n%4d ic %+.3f (luck %.3f) | a year: top third %+.1f%% all %+.1f%% bottom %+.1f%% | luck top>all %.3f top>bottom %.3f" % (
        x["n"], x["ic"], x["ic_luck"] or 1, 100 * x["top_y"], 100 * x["all_y"], 100 * x["low_y"], x["gain_luck"] or 1, x["spread_luck"] or 1)


def each(P, ids, vol, fwd, h, fit, cols=None, first=L.FIRST_RAW, seed=0):
    """a separate teacher for every market, reading everything the system holds."""
    X = P["X"] if cols is None else P["X"][:, cols]
    out = np.full(fwd.shape, np.nan)
    for i in range(len(ids)):
        y = np.clip(fwd[i] / (vol[i] * np.sqrt(h / 365)), -3, 3)
        s = L.walk(X, y, P["days"], h, fit, first=first, min_rows=300)
        out[i] = s
    return out


def spread(x):
    """each week's scores put on one scale across the markets."""
    with np.errstate(all="ignore"):
        return (x - np.nanmean(x, 0)) / (np.nanstd(x, 0) + 1e-9)


# ---------------------------------------------------------------- how far each market may move: the part that can be told ahead
FADE, PULL = (0.90, 0.94, 0.97), (0.0, 0.3, 0.6)


def swings(px, days, fade, pull):
    """today's pace of swings a year: recent daily moves, newest counting most, drawn part of the way to the three-year pace."""
    t = np.array([Q.dn(d) for d, _ in px])
    lr = np.append(0, np.diff(np.log(np.array([p for _, p in px]))))
    v, a = np.empty(len(lr)), float(np.mean(lr[1:64] ** 2))
    for i, x in enumerate(lr):
        a = fade * a + (1 - fade) * x * x
        v[i] = a
    n = np.searchsorted(t, days, "right") - 1
    per = 365.25 * (len(t) - 1) / max(t[-1] - t[0], 1)
    lo = F.past_vol(px, days, 756) ** 2 / 252 * per
    s = np.where(n >= 64, v[np.maximum(n, 0)] * per, np.nan)
    return np.sqrt(np.where(np.isfinite(lo), (1 - pull) * s + pull * lo, s))


def pinball(y, q, a):
    return np.maximum(a * (y - q), (a - 1) * (y - q))


def ranges(px, days, fwd, h, first=L.FIRST_ODDS):
    """the band that should hold 8 of 10 outcomes, learned from earlier years only, beside the band of someone who only knows
    the market's long record. The fading speed is chosen on the years before 2011."""
    y, yr, rt = np.log1p(fwd), L.years(days), np.sqrt(h / 365)
    best = None

    def bands(z):
        lo, hi = np.full(len(days), np.nan), np.full(len(days), np.nan)
        for Y in range(first, int(yr.max()) + 1):
            tr = np.isfinite(z) & (days + h < Q.dn("%d-01-01" % Y))
            if tr.sum() >= 150:
                lo[yr == Y], hi[yr == Y] = np.quantile(z[tr], [0.1, 0.9])
        return lo, hi
    pl, ph = bands(y)
    plain = pinball(y, pl, .1) + pinball(y, ph, .9)
    for fade in FADE:
        for pull in PULL:
            s = swings(px, days, fade, pull) * rt
            lo, hi = bands(y / s)
            loss = pinball(y, lo * s, .1) + pinball(y, hi * s, .9)
            m = np.isfinite(loss) & np.isfinite(plain) & (yr < L.UNSEEN)
            sc = float(np.mean(loss[m])) if m.sum() > 60 else (0 if (fade, pull) == (0.94, 0.3) else 1)
            if best is None or sc < best[0]:
                best = (sc, fade, pull, lo * s, hi * s, loss)
    _, fade, pull, lo, hi, loss = best
    m = np.isfinite(loss) & np.isfinite(plain) & (yr >= L.UNSEEN)
    out = {"lo": float(np.expm1(lo[-1])), "hi": float(np.expm1(hi[-1])), "fade": fade, "pull": pull}
    if m.sum() > 60:
        out.update(n=int(m.sum()), held=float(np.mean((y[m] >= lo[m]) & (y[m] <= hi[m]))), plain_held=float(np.mean((y[m] >= pl[m]) & (y[m] <= ph[m]))),
                   gain=float(1 - loss[m].mean() / plain[m].mean()), luck=L.boot(plain[m] - loss[m], h // 7 * 2))
    return out

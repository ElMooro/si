"""Pure building blocks of returns-based style analysis (William Sharpe, 1992), the way institutional fund analysts check what a fund or
a stock really behaves like whatever its name says: its monthly returns over three years are explained by a mix of 13 plain index funds
(US large value and growth, US small value and growth, developed and emerging markets abroad, short and long Treasuries, company bonds,
high yield, gold, property and commodities), weights at least zero and adding to 100%. Also how well that mix, fitted on three years,
explained the next year (out of sample), and how the mix drifted. No network here."""
from __future__ import annotations

import math
import statistics

FACTORS = [("IVE", "US large value"), ("IVW", "US large growth"), ("IJS", "US small value"), ("IJT", "US small growth"),
           ("EFA", "Developed markets abroad"), ("EEM", "Emerging markets"), ("SHY", "Short Treasuries (cash-like)"),
           ("TLT", "Long Treasuries"), ("LQD", "Company bonds"), ("HYG", "High yield bonds"), ("GLD", "Gold"),
           ("VNQ", "US property (REITs)"), ("DBC", "Commodities")]
WIN = 36
ITERS = 400


def madd(m, n):
    y, mo = int(m[:4]), int(m[5:7]) + n
    while mo > 12:
        y, mo = y + 1, mo - 12
    while mo < 1:
        y, mo = y - 1, mo + 12
    return "%04d-%02d" % (y, mo)


def monthly_returns(closes):
    """{YYYY-MM: adjusted close} -> {YYYY-MM: % return over the month} where both months exist"""
    out = {}
    for m in sorted(closes):
        p = closes.get(madd(m, -1))
        c = closes[m]
        if p and c and p > 0 and c > 0:
            r = c / p - 1
            if abs(r) < 3:
                out[m] = r
    return out


def project_simplex(v):
    """Euclidean projection onto {w >= 0, sum w = 1}"""
    u = sorted(v, reverse=True)
    css, rho, theta = 0.0, -1, 0.0
    for i, x in enumerate(u):
        css += x
        t = (css - 1) / (i + 1)
        if x - t > 0:
            rho, theta = i, t
    return [max(0.0, x - theta) for x in v]


def fit(y, X):
    """min ||y - X w||^2 with w >= 0 and sum(w) = 1, by accelerated projected gradient; X is a list of rows (months) of k factor returns"""
    k = len(X[0])
    n = len(y)
    G = [[sum(X[t][i] * X[t][j] for t in range(n)) for j in range(k)] for i in range(k)]
    b = [sum(X[t][i] * y[t] for t in range(n)) for i in range(k)]
    L = max(1e-12, max(sum(abs(G[i][j]) for j in range(k)) for i in range(k)))
    w = [1.0 / k] * k
    z, tk = w[:], 1.0
    for _ in range(ITERS):
        g = [sum(G[i][j] * z[j] for j in range(k)) - b[i] for i in range(k)]
        wn = project_simplex([z[i] - g[i] / L for i in range(k)])
        tn = (1 + math.sqrt(1 + 4 * tk * tk)) / 2
        z = [wn[i] + (tk - 1) / tn * (wn[i] - w[i]) for i in range(k)]
        w, tk = wn, tn
    return w


def stats(y, X, w):
    fitted = [sum(w[i] * row[i] for i in range(len(w))) for row in X]
    res = [a - b for a, b in zip(y, fitted)]
    vy = statistics.pvariance(y) if len(y) > 1 else 0
    vr = statistics.pvariance(res) if len(res) > 1 else 0
    r2 = 1 - vr / vy if vy > 0 else None
    te = math.sqrt(vr) * math.sqrt(12) * 100 if len(res) > 1 else None
    return (round(max(-1.0, r2), 3) if r2 is not None else None), (round(te, 2) if te is not None else None)


def window(ret, fret, end, n=WIN):
    ms = [madd(end, -k) for k in range(n - 1, -1, -1)]
    if not all(m in ret for m in ms) or not all(all(m in f for m in ms) for f in fret):
        return None, None
    return [ret[m] for m in ms], [[f[m] for f in fret] for m in ms]


def analyse(ret, fret, end):
    y, X = window(ret, fret, end)
    if y is None:
        return None
    w = fit(y, X)
    r2, te = stats(y, X, w)
    return {"w": [round(x, 3) for x in w], "r2": r2, "te": te, "end": end}


def out_of_sample(ret, fret, end):
    """fit on the 36 months to `end`, then how much of the next 12 months' variance that fixed mix explains (None if the year is missing)"""
    a = analyse(ret, fret, end)
    if not a:
        return None
    y, X = window(ret, fret, madd(end, 12), 12)
    if y is None:
        return None
    r2, te = stats(y, X, a["w"])
    return r2, a["r2"]


def drift(ret, fret, last, years=10):
    out = []
    for k in range(years, -1, -1):
        a = analyse(ret, fret, madd(last, -12 * k))
        if a:
            out.append([a["end"]] + a["w"] + [a["r2"]])
    return out


def mix_label(w):
    pairs = sorted(zip(w, [n for _, n in FACTORS]), reverse=True)
    top = [(x, n) for x, n in pairs if x >= 0.1][:3]
    return ", ".join("%s %d%%" % (n, round(100 * x)) for x, n in top)


def build(sfp, sep, members, as_of, top_funds=150, max_funds=2600, min_dv=2e6):
    """sfp, sep: {ticker: {YYYY-MM: [last day, adjusted close, dollar volume]}} (Sharadar month ends); members: today's S&P 500 tickers.
    -> the document: every liquid fund's and every S&P 500 stock's current style mix, the drift of the most traded funds, and how well a
    three-year mix explained the next year."""
    fret = []
    for t, _ in FACTORS:
        f = sfp.get(t) or {}
        fret.append(monthly_returns({m: v[1] for m, v in f.items() if v and v[1]}))
    last = min(max(f) for f in fret if f)
    funds = []
    for t, s in sfp.items():
        v = s.get(last)
        if not v or not v[2] or v[2] < min_dv:
            continue
        funds.append((v[2], t))
    funds.sort(reverse=True)
    funds = funds[:max_funds]
    rank = {t: i for i, (_, t) in enumerate(funds)}
    out, hist, oos = {}, {}, []
    for _, t in funds:
        ret = monthly_returns({m: v[1] for m, v in sfp[t].items() if v and v[1]})
        a = analyse(ret, fret, last)
        if not a:
            continue
        out[t] = a["w"] + [a["r2"], a["te"], "f"]
        if rank[t] < top_funds:
            d = drift(ret, fret, last)
            if len(d) >= 2:
                hist[t] = d
            o = out_of_sample(ret, fret, madd(last, -12))
            if o and o[0] is not None and o[1] is not None:
                oos.append((t, o[0], o[1]))
    for t in members:
        s = sep.get(t)
        if not s:
            continue
        ret = monthly_returns({m: v[1] for m, v in s.items() if v and v[1]})
        a = analyse(ret, fret, last)
        if a:
            out[t] = a["w"] + [a["r2"], a["te"], "s"]
    active = [t for _, t in funds if t in out][:60]
    test = None
    if oos:
        test = {"funds": len(oos), "fit_in": round(statistics.median(x[2] for x in oos), 3), "next_year": round(statistics.median(x[1] for x in oos), 3),
                "held_80": round(100 * sum(1 for x in oos if x[1] >= 0.8) / len(oos)), "fitted_to": madd(last, -12), "checked_to": last}
    return {"generated_at": as_of, "month": last, "window": WIN, "factors": [{"t": t, "n": n} for t, n in FACTORS], "cols": [t for t, _ in FACTORS] + ["r2", "te", "kind"],
            "rows": out, "active": active, "drift": hist, "test": test,
            "counts": {"funds": sum(1 for v in out.values() if v[-1] == "f"), "stocks": sum(1 for v in out.values() if v[-1] == "s")}}


def read_line(doc):
    spy = (doc.get("rows") or {}).get("SPY")
    t = doc.get("test") or {}
    s = ""
    if spy:
        s = "Over the three years to %s the S&P 500 fund behaved like %s (fit %d%%). " % (doc["month"], mix_label(spy[:len(FACTORS)]), round(100 * (spy[len(FACTORS)] or 0)))
    if t:
        s += "Across the %d most traded funds, a mix fitted on three years explained a median %d%% of the next year's monthly moves (%d%% within the fitted years)." % (t["funds"], round(100 * t["next_year"]), round(100 * t["fit_in"]))
    return s

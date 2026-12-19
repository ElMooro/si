"""justhodl-quant-tools pure math: 12-1 momentum, EWMA and GARCH(1,1) volatility, Gaussian hidden Markov model regimes,
variance-scaling Hurst exponent, local linear trend Kalman filter, historical and filtered-historical VaR / CVaR, performance.
No input or output, only the standard library (plain Lambda Python). jh-chart-quant.js carries a JavaScript copy of the per-symbol parts;
tests/chart-quant.test.js checks both give the same numbers on one fixture.

Series are plain lists; None marks a missing value. Daily log returns r[t] = ln(P[t]/P[t-1]).
"""
from __future__ import annotations

import math

LOG2PI = math.log(2 * math.pi)


def finite(x):
    return isinstance(x, (int, float)) and math.isfinite(x)


def log_returns(px):
    out = [None] * len(px)
    for i in range(1, len(px)):
        a, b = px[i - 1], px[i]
        if finite(a) and finite(b) and a > 0 and b > 0:
            out[i] = math.log(b / a)
    return out


def mean(xs):
    xs = [x for x in xs if finite(x)]
    return sum(xs) / len(xs) if xs else None


def stdev(xs):
    xs = [x for x in xs if finite(x)]
    if len(xs) < 2:
        return None
    m = sum(xs) / len(xs)
    return math.sqrt(sum((x - m) ** 2 for x in xs) / (len(xs) - 1))


def quantile(xs, q):
    xs = sorted(x for x in xs if finite(x))
    if not xs:
        return None
    k = (len(xs) - 1) * q
    f = int(math.floor(k))
    c = min(f + 1, len(xs) - 1)
    return xs[f] + (xs[c] - xs[f]) * (k - f)


# ------------------------------------------------------------------ 1. time-series momentum

def month_ends(days):
    """Indexes of the last observation of each calendar month. days = ISO dates 'YYYY-MM-DD'."""
    out = []
    for i, d in enumerate(days):
        if i + 1 == len(days) or days[i + 1][:7] != d[:7]:
            out.append(i)
    return out


def tsmom_signal(px, ends, j, look=12, skip=1):
    """12-1 momentum at month end j (index into ends): price change from `look` month ends ago to `skip` ago."""
    if j - look < 0 or j - skip < 0:
        return None
    a, b = px[ends[j - look]], px[ends[j - skip]]
    if not (finite(a) and finite(b) and a > 0):
        return None
    return b / a - 1.0


# ------------------------------------------------------------------ 2/3. volatility: EWMA and GARCH(1,1)

def ewma_var(r, lam=0.94, init=None):
    """Variance forecast for day t made with returns up to t-1 (no look-ahead)."""
    out = [None] * len(r)
    v = init
    for t in range(len(r)):
        out[t] = v
        x = r[t]
        if finite(x):
            v = x * x if v is None else lam * v + (1 - lam) * x * x
    return out


def garch_filter(r, omega, alpha, beta, v0=None):
    """Conditional variance h[t] for day t from data up to t-1; returns (h, loglik on finite days)."""
    n = len(r)
    h = [None] * n
    xs = [x for x in r if finite(x)]
    if not xs:
        return h, float("-inf")
    v = v0 if v0 is not None else sum(x * x for x in xs[:250]) / max(1, min(250, len(xs)))
    ll = 0.0
    for t in range(n):
        h[t] = v
        x = r[t]
        if finite(x):
            ll -= 0.5 * (LOG2PI + math.log(v) + x * x / v)
            v = omega + alpha * x * x + beta * v
        if v <= 1e-12:
            v = 1e-12
    return h, ll


def _nelder_mead(f, x0, step, iters=400, tol=1e-9):
    n = len(x0)
    pts = [list(x0)]
    for i in range(n):
        p = list(x0)
        p[i] += step[i]
        pts.append(p)
    vals = [f(p) for p in pts]
    for _ in range(iters):
        order = sorted(range(n + 1), key=lambda k: vals[k])
        pts = [pts[k] for k in order]
        vals = [vals[k] for k in order]
        if abs(vals[-1] - vals[0]) < tol * (1 + abs(vals[0])):
            break
        cen = [sum(p[i] for p in pts[:-1]) / n for i in range(n)]
        xr = [cen[i] + (cen[i] - pts[-1][i]) for i in range(n)]
        fr = f(xr)
        if fr < vals[0]:
            xe = [cen[i] + 2 * (cen[i] - pts[-1][i]) for i in range(n)]
            fe = f(xe)
            pts[-1], vals[-1] = (xe, fe) if fe < fr else (xr, fr)
        elif fr < vals[-2]:
            pts[-1], vals[-1] = xr, fr
        else:
            xc = [cen[i] + 0.5 * (pts[-1][i] - cen[i]) for i in range(n)]
            fc = f(xc)
            if fc < vals[-1]:
                pts[-1], vals[-1] = xc, fc
            else:
                for k in range(1, n + 1):
                    pts[k] = [pts[0][i] + 0.5 * (pts[k][i] - pts[0][i]) for i in range(n)]
                    vals[k] = f(pts[k])
    k = min(range(n + 1), key=lambda k: vals[k])
    return pts[k], vals[k]


def garch_fit(r):
    """GARCH(1,1) by maximum likelihood with variance targeting (omega = var * (1 - a - b)).
    Parameters searched on a transformed scale so a, b > 0 and a + b < 1. Returns dict or None."""
    xs = [x for x in r if finite(x)]
    if len(xs) < 500:
        return None
    var = sum(x * x for x in xs) / len(xs)

    def unpack(p):
        persist = 1 / (1 + math.exp(-p[0]))          # a + b in (0, 1)
        share = 1 / (1 + math.exp(-p[1]))            # a / (a + b)
        persist = min(persist, 0.9995)
        a = persist * share
        b = persist - a
        return var * (1 - persist), a, b

    def nll(p):
        om, a, b = unpack(p)
        _, ll = garch_filter(xs, om, a, b, var)
        return -ll

    p, f = _nelder_mead(nll, [math.log(0.98 / 0.02), math.log(0.08 / 0.92)], [0.8, 0.8], iters=300)
    om, a, b = unpack(p)
    return {"omega": om, "alpha": a, "beta": b, "var": var, "persist": a + b, "loglik": -f, "n": len(xs),
            "half_life": (math.log(0.5) / math.log(a + b)) if 0 < a + b < 1 else None}


def garch_horizon_var(h_next, omega, alpha, beta, k):
    """Sum of expected daily variances over the next k days, given tomorrow's variance h_next."""
    p = alpha + beta
    lr = omega / (1 - p) if p < 1 else h_next
    tot = 0.0
    hh = h_next
    for _ in range(k):
        tot += hh
        hh = lr + p * (hh - lr)
    return tot


# ------------------------------------------------------------------ 4. hidden Markov model regimes (Gaussian)

def _npdf(x, m, v):
    return math.exp(-0.5 * (x - m) ** 2 / v) / math.sqrt(2 * math.pi * v)


def hmm_fit(xs, k=3, iters=60):
    """Baum-Welch for a k-state Gaussian HMM on a list of observations (one feature). States sorted by variance:
    0 calm (lowest), k-1 crisis (highest). Returns dict(mu, var, A, pi, loglik)."""
    n = len(xs)
    # initialise by absolute size of the move
    ab = sorted(abs(x) for x in xs)
    cut = [ab[int(len(ab) * (i + 1) / k) - 1] for i in range(k)]
    var = [max(1e-10, (cut[i] / 1.5) ** 2) for i in range(k)]
    m0 = sum(xs) / n
    mu = [m0] * k
    A = [[0.98 if i == j else 0.02 / (k - 1) for j in range(k)] for i in range(k)]
    pi = [1.0 / k] * k
    ll_old = None
    for _ in range(iters):
        # forward (scaled)
        alpha = [[0.0] * k for _ in range(n)]
        c = [0.0] * n
        B = [[max(1e-300, _npdf(xs[t], mu[j], var[j])) for j in range(k)] for t in range(n)]
        for j in range(k):
            alpha[0][j] = pi[j] * B[0][j]
        c[0] = sum(alpha[0]) or 1e-300
        alpha[0] = [a / c[0] for a in alpha[0]]
        for t in range(1, n):
            prev = alpha[t - 1]
            row = [sum(prev[i] * A[i][j] for i in range(k)) * B[t][j] for j in range(k)]
            s = sum(row) or 1e-300
            c[t] = s
            alpha[t] = [a / s for a in row]
        ll = sum(math.log(x) for x in c)
        # backward
        beta = [[1.0] * k for _ in range(n)]
        for t in range(n - 2, -1, -1):
            nb = beta[t + 1]
            bt = B[t + 1]
            beta[t] = [sum(A[i][j] * bt[j] * nb[j] for j in range(k)) / c[t + 1] for i in range(k)]
        gamma = [[alpha[t][j] * beta[t][j] for j in range(k)] for t in range(n)]
        for t in range(n):
            s = sum(gamma[t]) or 1e-300
            gamma[t] = [g / s for g in gamma[t]]
        xi = [[0.0] * k for _ in range(k)]
        for t in range(n - 1):
            bt = B[t + 1]
            nb = beta[t + 1]
            den = 0.0
            tmp = [[0.0] * k for _ in range(k)]
            for i in range(k):
                ai = alpha[t][i]
                for j in range(k):
                    v = ai * A[i][j] * bt[j] * nb[j]
                    tmp[i][j] = v
                    den += v
            den = den or 1e-300
            for i in range(k):
                for j in range(k):
                    xi[i][j] += tmp[i][j] / den
        pi = gamma[0][:]
        for i in range(k):
            row = sum(xi[i]) or 1e-300
            A[i] = [max(1e-6, xi[i][j] / row) for j in range(k)]
            s = sum(A[i])
            A[i] = [a / s for a in A[i]]
        for j in range(k):
            w = sum(gamma[t][j] for t in range(n)) or 1e-300
            mu[j] = sum(gamma[t][j] * xs[t] for t in range(n)) / w
            var[j] = max(1e-10, sum(gamma[t][j] * (xs[t] - mu[j]) ** 2 for t in range(n)) / w)
        if ll_old is not None and abs(ll - ll_old) < 1e-6 * abs(ll):
            break
        ll_old = ll
    order = sorted(range(k), key=lambda j: var[j])
    mu = [mu[j] for j in order]
    var = [var[j] for j in order]
    A = [[A[i][j] for j in order] for i in order]
    pi = [pi[j] for j in order]
    return {"mu": mu, "var": var, "A": A, "pi": pi, "loglik": ll, "n": n}


def hmm_filter(xs, model):
    """Filtered state probabilities P(state at t | data up to t). xs may hold None (probabilities carried forward)."""
    k = len(model["mu"])
    A, mu, var = model["A"], model["mu"], model["var"]
    p = model["pi"][:]
    out = []
    for x in xs:
        pred = [sum(p[i] * A[i][j] for i in range(k)) for j in range(k)]
        if finite(x):
            row = [pred[j] * max(1e-300, _npdf(x, mu[j], var[j])) for j in range(k)]
            s = sum(row) or 1e-300
            p = [v / s for v in row]
        else:
            p = pred
        out.append(p[:])
    return out


# ------------------------------------------------------------------ 5. Hurst exponent

def hurst_vr(r, lags=(1, 2, 4, 8, 16, 32)):
    """Variance-scaling Hurst: Var(sum of q returns) grows like q^(2H). Robust and fast."""
    xs = [x for x in r if finite(x)]
    n = len(xs)
    if n < 4 * lags[-1]:
        return None
    m = sum(xs) / n
    xs = [x - m for x in xs]
    pre = [0.0]
    for x in xs:
        pre.append(pre[-1] + x)
    lx, ly = [], []
    for q in lags:
        sums = [pre[i + q] - pre[i] for i in range(0, n - q + 1)]
        v = sum(s * s for s in sums) / len(sums)
        if v > 0:
            lx.append(math.log(q))
            ly.append(math.log(v))
    if len(lx) < 3:
        return None
    return _slope(lx, ly) / 2.0


def _slope(x, y):
    n = len(x)
    mx, my = sum(x) / n, sum(y) / n
    sxx = sum((a - mx) ** 2 for a in x)
    return sum((a - mx) * (b - my) for a, b in zip(x, y)) / sxx if sxx else None


# ------------------------------------------------------------------ 7. Kalman filter trend (local linear trend)

def kalman_trend(y, q_level, q_slope, r_obs):
    """Local linear trend on log prices: level_t = level + slope + w1, slope_t = slope + w2, y = level + v.
    Returns (level, slope) filtered with data up to t."""
    n = len(y)
    lev, slo = [None] * n, [None] * n
    x0 = x1 = None
    P = None
    for t in range(n):
        v = y[t]
        if x0 is None:
            if finite(v):
                x0, x1 = v, 0.0
                P = [[r_obs, 0.0], [0.0, q_slope * 100]]
                lev[t], slo[t] = x0, x1
            continue
        # predict
        p0 = x0 + x1
        p1 = x1
        P00 = P[0][0] + 2 * P[0][1] + P[1][1] + q_level
        P01 = P[0][1] + P[1][1]
        P11 = P[1][1] + q_slope
        if finite(v):
            S = P00 + r_obs
            k0, k1 = P00 / S, P01 / S
            e = v - p0
            x0, x1 = p0 + k0 * e, p1 + k1 * e
            P = [[(1 - k0) * P00, (1 - k0) * P01], [P01 - k1 * P00, P11 - k1 * P01]]
        else:
            x0, x1 = p0, p1
            P = [[P00, P01], [P01, P11]]
        lev[t], slo[t] = x0, x1
    return lev, slo


# ------------------------------------------------------------------ 8. value at risk and conditional value at risk

def var_cvar(xs, q=0.05):
    """Historical VaR and CVaR (expected shortfall) as positive loss numbers from a sample of returns."""
    xs = sorted(x for x in xs if finite(x))
    if len(xs) < 20:
        return None, None
    k = max(1, int(math.floor(len(xs) * q)))
    tail = xs[:k]
    return -xs[k - 1] if k <= len(xs) else None, -sum(tail) / len(tail)


# ------------------------------------------------------------------ performance

def perf(rets, per_year=252):
    """Simple-return series -> CAGR, vol, Sharpe (no risk-free), max drawdown, CVaR 5%."""
    xs = [x for x in rets if finite(x)]
    if len(xs) < 20:
        return None
    eq, peak, mdd = 1.0, 1.0, 0.0
    for x in xs:
        eq *= 1 + x
        peak = max(peak, eq)
        mdd = min(mdd, eq / peak - 1)
    yrs = len(xs) / per_year
    cagr = eq ** (1 / yrs) - 1 if eq > 0 else -1.0
    sd = stdev(xs) * math.sqrt(per_year)
    m = mean(xs) * per_year
    _, cv = var_cvar(xs, 0.05)
    return {"cagr": cagr, "vol": sd, "sharpe": m / sd if sd else None, "mdd": mdd, "cvar5": cv, "n": len(xs)}

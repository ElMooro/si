"""Pure portfolio math for the portfolio builder: covariance with shrinkage, Black-Litterman, a small quadratic
program solver, hierarchical risk parity and risk contributions. No input or output, no network, no numpy.

The page (jh-portfolio-builder.js) carries a JavaScript copy of the same algorithms; tests/portfolio-builder.test.js
checks both give the same answer on one fixture made by this module."""
from __future__ import annotations

import math

# ---------------------------------------------------------------- small linear algebra on lists


def zeros(n, m=None):
    return [0.0] * n if m is None else [[0.0] * m for _ in range(n)]


def eye(n):
    a = zeros(n, n)
    for i in range(n):
        a[i][i] = 1.0
    return a


def matvec(a, x):
    return [sum(r[j] * x[j] for j in range(len(x))) for r in a]


def tmatvec(a, y):
    """a' y"""
    n = len(a[0]) if a else 0
    out = [0.0] * n
    for i, r in enumerate(a):
        yi = y[i]
        if yi:
            for j in range(n):
                out[j] += r[j] * yi
    return out


def matmul(a, b):
    m = len(b[0])
    bt = [[b[k][j] for k in range(len(b))] for j in range(m)]
    return [[sum(x * y for x, y in zip(r, c)) for c in bt] for r in a]


def transpose(a):
    return [list(c) for c in zip(*a)]


def dot(x, y):
    return sum(a * b for a, b in zip(x, y))


def inv(a):
    """inverse by Gauss-Jordan with partial pivoting; None when singular."""
    n = len(a)
    x = [list(r) + [1.0 if i == j else 0.0 for j in range(n)] for i, r in enumerate(a)]
    for c in range(n):
        p = max(range(c, n), key=lambda r: abs(x[r][c]))
        if abs(x[p][c]) < 1e-14:
            return None
        x[c], x[p] = x[p], x[c]
        piv = x[c][c]
        rc = [v / piv for v in x[c]]
        x[c] = rc
        for r in range(n):
            if r != c:
                f = x[r][c]
                if f:
                    xr = x[r]
                    for k in range(c, 2 * n):
                        xr[k] -= f * rc[k]
    return [r[n:] for r in x]


def quad(w, s):
    return dot(w, matvec(s, w))


# ---------------------------------------------------------------- statistics


def mean(xs):
    return sum(xs) / len(xs) if xs else 0.0


def cov_sample(rows):
    """sample covariance of a T x n table (no missing values)."""
    t = len(rows)
    n = len(rows[0])
    mu = [sum(r[j] for r in rows) / t for j in range(n)]
    c = zeros(n, n)
    for r in rows:
        d = [r[j] - mu[j] for j in range(n)]
        for i in range(n):
            di = d[i]
            ci = c[i]
            for j in range(i, n):
                ci[j] += di * d[j]
    for i in range(n):
        for j in range(i, n):
            c[i][j] /= (t - 1)
            c[j][i] = c[i][j]
    return c, mu


def cov_shrunk(rows):
    """Ledoit-Wolf (2004) shrinkage of the sample covariance towards a constant-correlation target.
    Returns (covariance, shrinkage intensity in [0, 1])."""
    t = len(rows)
    n = len(rows[0])
    s, mu = cov_sample(rows)
    if n == 1 or t < 3:
        return s, 0.0
    sd = [math.sqrt(max(s[i][i], 1e-18)) for i in range(n)]
    rbar = 0.0
    for i in range(n):
        for j in range(i + 1, n):
            rbar += s[i][j] / (sd[i] * sd[j])
    rbar = 2 * rbar / (n * (n - 1))
    f = [[(s[i][i] if i == j else rbar * sd[i] * sd[j]) for j in range(n)] for i in range(n)]
    x = [[r[j] - mu[j] for j in range(n)] for r in rows]
    # pi-hat, rho-hat and gamma-hat as in Ledoit and Wolf, "Honey, I shrunk the sample covariance matrix"
    pi_m = zeros(n, n)
    th_ii = zeros(n, n)  # theta_ii,ij
    th_jj = zeros(n, n)  # theta_jj,ij
    for r in x:
        sq = [v * v for v in r]
        for i in range(n):
            ri = r[i]
            for j in range(n):
                p = ri * r[j]
                pi_m[i][j] += (p - s[i][j]) ** 2
                th_ii[i][j] += (sq[i] - s[i][i]) * (p - s[i][j])
                th_jj[i][j] += (sq[j] - s[j][j]) * (p - s[i][j])
    pi_hat = sum(sum(r) for r in pi_m) / t
    rho = sum(pi_m[i][i] for i in range(n)) / t
    for i in range(n):
        for j in range(n):
            if i != j:
                rho += rbar / 2 * (sd[j] / sd[i] * th_ii[i][j] / t + sd[i] / sd[j] * th_jj[i][j] / t)
    gamma = sum((f[i][j] - s[i][j]) ** 2 for i in range(n) for j in range(n))
    if gamma <= 0:
        return s, 0.0
    kappa = (pi_hat - rho) / gamma
    delta = max(0.0, min(1.0, kappa / t))
    out = [[delta * f[i][j] + (1 - delta) * s[i][j] for j in range(n)] for i in range(n)]
    return out, delta


def corr(s):
    n = len(s)
    sd = [math.sqrt(max(s[i][i], 1e-18)) for i in range(n)]
    return [[s[i][j] / (sd[i] * sd[j]) for j in range(n)] for i in range(n)]


# ---------------------------------------------------------------- Black-Litterman


def implied_returns(s, w_eq, delta):
    """equilibrium excess returns: delta x Sigma x market weights."""
    return [delta * v for v in matvec(s, w_eq)]


def bl_posterior(s, pi, views, tau):
    """Black-Litterman posterior with absolute views on single assets.

    views: list of (asset index, expected excess return q, view variance omega). Returns (mu, sigma_post).
    mu = pi + tau S P' (P tau S P' + Omega)^-1 (Q - P pi);  sigma_post = S + tau S - tau S P' (...)^-1 P tau S."""
    n = len(pi)
    ts = [[tau * v for v in r] for r in s]
    if not views:
        return list(pi), [[s[i][j] + ts[i][j] for j in range(n)] for i in range(n)]
    k = len(views)
    idx = [v[0] for v in views]
    # P tau S P' + Omega  (k x k)
    m = [[ts[idx[a]][idx[b]] + (views[a][2] if a == b else 0.0) for b in range(k)] for a in range(k)]
    mi = inv(m)
    if mi is None:
        return list(pi), [[s[i][j] + ts[i][j] for j in range(n)] for i in range(n)]
    gap = [views[a][1] - pi[idx[a]] for a in range(k)]
    g = matvec(mi, gap)
    mu = [pi[i] + sum(ts[i][idx[a]] * g[a] for a in range(k)) for i in range(n)]
    # tau S P' (k columns)
    tsp = [[ts[i][idx[a]] for a in range(k)] for i in range(n)]
    tmp = matmul(tsp, mi)  # n x k
    post = [[s[i][j] + ts[i][j] - sum(tmp[i][a] * tsp[j][a] for a in range(k)) for j in range(n)] for i in range(n)]
    return mu, post


# ---------------------------------------------------------------- quadratic programs


def qp(p, q, a, lo, hi, x0=None, rho=0.1, sigma=1e-6, alpha=1.6, iters=3000, eps_abs=1e-6, eps_rel=1e-5):
    """minimise 1/2 x'Px + q'x  subject to  lo <= A x <= hi  (an equality row has lo == hi).

    The OSQP splitting (Stellato et al. 2020) with OSQP's step size updates and relative stopping rule, small enough
    for problems of a few dozen assets. Returns (x, info); info["ok"] is False when it did not converge."""
    n = len(q)
    m = len(a)
    at = transpose(a)
    eq = [lo[i] == hi[i] for i in range(m)]

    def factor(r):
        rv = [r * 1e3 if eq[i] else r for i in range(m)]
        k = [[p[i][j] + (sigma if i == j else 0.0) + sum(at[i][s] * rv[s] * at[j][s] for s in range(m))
              for j in range(n)] for i in range(n)]
        return rv, inv(k)
    rhos, kinv = factor(rho)
    if kinv is None:
        return None, {"ok": False, "why": "singular"}
    x = list(x0) if x0 else [1.0 / n] * n
    z = [min(hi[i], max(lo[i], v)) for i, v in enumerate(matvec(a, x))]
    y = [0.0] * m
    ok, k, rp, rd = False, 0, 1.0, 1.0
    for k in range(1, iters + 1):
        w = [rhos[i] * z[i] - y[i] for i in range(m)]
        aw = tmatvec(a, w)
        rhs = [sigma * x[j] - q[j] + aw[j] for j in range(n)]
        xt = matvec(kinv, rhs)
        zt = matvec(a, xt)
        x = [alpha * xt[j] + (1 - alpha) * x[j] for j in range(n)]
        zr = [alpha * zt[i] + (1 - alpha) * z[i] for i in range(m)]
        zn = [min(hi[i], max(lo[i], zr[i] + y[i] / rhos[i])) for i in range(m)]
        y = [y[i] + rhos[i] * (zr[i] - zn[i]) for i in range(m)]
        z = zn
        if k % 10 == 0:
            ax = matvec(a, x)
            px = matvec(p, x)
            aty = tmatvec(a, y)
            rp = max(abs(ax[i] - z[i]) for i in range(m))
            rd = max(abs(px[j] + q[j] + aty[j]) for j in range(n))
            n_ax = max(max(abs(v) for v in ax), max(abs(v) for v in z))
            n_d = max(max(abs(v) for v in px), max(abs(v) for v in aty), max(abs(v) for v in q))
            if rp <= eps_abs + eps_rel * n_ax and rd <= eps_abs + eps_rel * n_d:
                ok = True
                break
            if k % 50 == 0:
                ratio = math.sqrt((rp / max(n_ax, 1e-12)) / max(rd / max(n_d, 1e-12), 1e-12))
                if ratio > 5 or ratio < 0.2:
                    rho = min(max(rho * ratio, 1e-6), 1e6)
                    rhos2, k2 = factor(rho)
                    if k2 is not None:
                        rhos, kinv = rhos2, k2
    return x, {"ok": ok, "iters": k, "primal": rp, "dual": rd, "rho": rho}


def constraints(n, caps, groups=(), linear=()):
    """rows for qp(): sum of weights = 1, 0 <= w_i <= cap_i, group totals and linear exposure limits.

    groups: (indexes, low, high); linear: (coefficients, low, high) e.g. portfolio beta <= 1."""
    a, lo, hi = [[1.0] * n], [1.0], [1.0]
    for i in range(n):
        r = [0.0] * n
        r[i] = 1.0
        a.append(r)
        lo.append(0.0)
        hi.append(caps[i])
    for ix, gl, gh in groups:
        r = [0.0] * n
        for i in ix:
            r[i] = 1.0
        a.append(r)
        lo.append(gl)
        hi.append(gh)
    for coef, gl, gh in linear:
        a.append(list(coef))
        lo.append(gl)
        hi.append(gh)
    return a, lo, hi


def clean_weights(x, caps, eps=1e-5):
    """clip solver noise and keep caps. The weights may add to less than one: the rest is cash."""
    w = [min(max(v, 0.0), c) for v, c in zip(x, caps)]
    w = [0.0 if v < eps else v for v in w]
    t = sum(w)
    return [v / t for v in w] if t > 1 else w


def mean_variance(mu, s, lam, cons, x0=None, prev=None, kappa=0.0):
    """maximise mu'w - lam/2 w'S w - kappa/2 |w - prev|^2 under the constraint rows.

    The last term keeps the new weights near the ones already held, so small changes in the inputs do not trade."""
    a, lo, hi = cons
    n = len(mu)
    p = [[lam * s[i][j] + (kappa if (prev is not None and i == j) else 0.0) for j in range(n)] for i in range(n)]
    q = [-mu[i] - (kappa * prev[i] if prev is not None else 0.0) for i in range(n)]
    x, info = qp(p, q, a, lo, hi, x0=x0)
    return x, info


def vol(w, s):
    return math.sqrt(max(quad(w, s), 0.0))


def target_vol(mu, s, cons, caps, target, lam_lo=0.25, lam_hi=200.0, steps=14, prev=None, kappa=0.0):
    """the mean-variance portfolio whose volatility is closest to `target` (bisection on risk aversion).

    When even the most return-seeking portfolio carries less risk than the target, that portfolio is returned."""
    best = None
    x0 = None
    lo, hi = math.log(lam_lo), math.log(lam_hi)
    x_lo, _ = mean_variance(mu, s, lam_lo, cons, prev=prev, kappa=kappa)
    if x_lo is None:
        return None, None
    w_lo = clean_weights(x_lo, caps)
    if vol(w_lo, s) <= target:
        return w_lo, lam_lo
    for _ in range(steps):
        mid = (lo + hi) / 2
        lam = math.exp(mid)
        x, info = mean_variance(mu, s, lam, cons, x0=x0, prev=prev, kappa=kappa)
        if x is None:
            break
        x0 = x
        w = clean_weights(x, caps)
        v = vol(w, s)
        if best is None or abs(v - target) < abs(best[2] - target):
            best = (w, lam, v)
        if v > target:
            lo = mid
        else:
            hi = mid
    return (best[0], best[1]) if best else (w_lo, lam_lo)


# ---------------------------------------------------------------- risk


def risk_contrib(w, s):
    """each holding's share of portfolio variance (sums to 1)."""
    sw = matvec(s, w)
    tot = dot(w, sw)
    if tot <= 0:
        return [0.0] * len(w)
    return [w[i] * sw[i] / tot for i in range(len(w))]


def inverse_vol(s, caps=None):
    w = [1.0 / math.sqrt(max(s[i][i], 1e-18)) for i in range(len(s))]
    t = sum(w)
    w = [v / t for v in w]
    return cap_and_spread(w, caps) if caps else w


def cap_and_spread(w, caps, rounds=50):
    """hold every weight under its cap, spreading the excess over the others in proportion (water filling)."""
    w = list(w)
    for _ in range(rounds):
        over = [i for i in range(len(w)) if w[i] > caps[i] + 1e-12]
        if not over:
            break
        extra = sum(w[i] - caps[i] for i in over)
        for i in over:
            w[i] = caps[i]
        free = [i for i in range(len(w)) if w[i] < caps[i] - 1e-12]
        base = sum(w[i] for i in free)
        if not free or base <= 0:
            break
        for i in free:
            w[i] += extra * w[i] / base
    return w


# ---------------------------------------------------------------- equal risk contribution (Maillard, Roncalli, Teiletche 2010)


def erc(s, caps=None, iters=500, tol=1e-10):
    """long-only weights where every holding adds the same share of portfolio risk (the classic risk parity portfolio).

    Cyclical coordinate descent on  1/2 w'Sw - (1/n) sum(log w)  (Griveau-Billion, Richard, Roncalli 2013), whose solution,
    rescaled to sum to one, has equal risk contributions. Caps are then applied by water filling."""
    n = len(s)
    if n == 1:
        return [1.0]
    b = 1.0 / n
    w = [1.0 / math.sqrt(max(s[i][i], 1e-18)) for i in range(n)]
    t = sum(w)
    w = [v / t for v in w]
    for _ in range(iters):
        delta = 0.0
        for i in range(n):
            sii = max(s[i][i], 1e-18)
            c = sum(s[i][j] * w[j] for j in range(n) if j != i)
            new = (-c + math.sqrt(c * c + 4 * sii * b)) / (2 * sii)
            delta = max(delta, abs(new - w[i]))
            w[i] = new
        if delta < tol:
            break
    t = sum(w)
    w = [v / t for v in w]
    return cap_and_spread(w, caps) if caps else w


# ---------------------------------------------------------------- hierarchical risk parity (Lopez de Prado 2016)


def _linkage_order(dist):
    """single-linkage agglomerative clustering; returns the leaf order of the dendrogram (quasi-diagonalisation)."""
    n = len(dist)
    clusters = {i: [i] for i in range(n)}
    d = {(i, j): dist[i][j] for i in range(n) for j in range(i + 1, n)}
    nxt = n
    while len(clusters) > 1:
        (a, b), _ = min(d.items(), key=lambda kv: (kv[1], kv[0]))
        merged = clusters[a] + clusters[b]
        del clusters[a], clusters[b]
        nd = {}
        for (i, j), v in d.items():
            if i in (a, b) or j in (a, b):
                continue
            nd[(i, j)] = v
        for c in clusters:
            v = min(d[(min(a, c), max(a, c))], d[(min(b, c), max(b, c))])
            nd[(c, nxt)] = v
        clusters[nxt] = merged
        d = nd
        nxt += 1
    return next(iter(clusters.values()))


def _cluster_var(s, ix):
    sub = [[s[i][j] for j in ix] for i in ix]
    iv = [1.0 / max(sub[k][k], 1e-18) for k in range(len(ix))]
    t = sum(iv)
    w = [v / t for v in iv]
    return quad(w, sub)


def hrp(s, caps=None):
    """hierarchical risk parity weights for covariance s."""
    n = len(s)
    if n == 1:
        return [1.0]
    c = corr(s)
    dist = [[math.sqrt(max(0.0, (1 - c[i][j]) / 2)) for j in range(n)] for i in range(n)]
    # distance between the columns of the distance matrix, as in the paper
    dd = [[math.sqrt(sum((dist[i][k] - dist[j][k]) ** 2 for k in range(n))) for j in range(n)] for i in range(n)]
    order = _linkage_order(dd)
    w = [1.0] * n
    stack = [order]
    while stack:
        items = stack.pop()
        if len(items) < 2:
            continue
        half = len(items) // 2
        left, right = items[:half], items[half:]
        vl, vr = _cluster_var(s, left), _cluster_var(s, right)
        alpha = 1 - vl / (vl + vr) if (vl + vr) > 0 else 0.5
        for i in left:
            w[i] *= alpha
        for i in right:
            w[i] *= 1 - alpha
        stack.append(left)
        stack.append(right)
    t = sum(w)
    w = [v / t for v in w]
    return cap_and_spread(w, caps) if caps else w


# ---------------------------------------------------------------- performance


def stats(rets, rf=None, per_year=12):
    """growth statistics of a period return series (decimals), with cash returns rf for Sharpe and Sortino."""
    if not rets:
        return None
    g, peak, mdd, under, longest = 1.0, 1.0, 0.0, 0, 0
    for r in rets:
        g *= 1 + r
        if g >= peak:
            peak = g
            under = 0
        else:
            under += 1
            longest = max(longest, under)
        mdd = min(mdd, g / peak - 1)
    yrs = len(rets) / per_year
    cagr = g ** (1 / yrs) - 1 if yrs > 0 and g > 0 else None
    m = mean(rets)
    sd = math.sqrt(sum((r - m) ** 2 for r in rets) / (len(rets) - 1)) if len(rets) > 1 else 0.0
    ex = [r - (rf[i] if rf else 0.0) for i, r in enumerate(rets)]
    me = mean(ex)
    sde = math.sqrt(sum((r - me) ** 2 for r in ex) / (len(ex) - 1)) if len(ex) > 1 else 0.0
    dn = math.sqrt(sum(min(r, 0.0) ** 2 for r in ex) / len(ex))
    out = {
        "cagr": cagr, "vol": sd * math.sqrt(per_year), "max_dd": mdd, "growth": g,
        "sharpe": (me / sde * math.sqrt(per_year)) if sde > 0 else None,
        "sortino": (me / dn * math.sqrt(per_year)) if dn > 0 else None,
        "worst": min(rets), "best": max(rets), "months_under": longest,
        "pct_up": sum(1 for r in rets if r > 0) / len(rets),
    }
    out["calmar"] = (cagr / -mdd) if (cagr is not None and mdd < 0) else None
    return out

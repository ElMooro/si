"""fm_math - the arithmetic of the factor risk model, pure Python (no numpy in the fleet's runtime).

Everything here is a function of its arguments: no S3, no clock, no network. The engine (lambda_function.py) feeds it
prices, fundamentals and the factor book; the tests feed it made-up numbers.

Conventions follow the published Barra USE4 practice:
  * a style exposure is a characteristic standardised across the estimation universe: cap-weighted mean 0, equal-
    weighted standard deviation 1, capped at +-3 (outliers pulled in, then standardised again)
  * every stock has exposure 1 to the market factor and 1 to its own sector; the sector returns are constrained to
    add to zero, cap-weighted, so the market factor is the cap-weighted market and sectors are measured against it
  * one cross-sectional regression a day, weighted by the square root of market value
  * factor covariance and specific variance are exponentially weighted (half-life in trading days)
"""
import math

SQRT252 = math.sqrt(252.0)


def mean(xs):
    xs = [x for x in xs if x is not None]
    return sum(xs) / len(xs) if xs else None


def wmean(xs, ws):
    num = den = 0.0
    for x, w in zip(xs, ws):
        if x is None or not w:
            continue
        num += x * w
        den += w
    return num / den if den else None


def stdev(xs):
    xs = [x for x in xs if x is not None]
    if len(xs) < 2:
        return None
    m = sum(xs) / len(xs)
    return math.sqrt(sum((x - m) ** 2 for x in xs) / (len(xs) - 1))


def percentile_rank(value, history, min_n=20):
    """Share of the history at or below value, 0..100; None when there is too little history."""
    hs = [h for h in history if h is not None]
    if value is None or len(hs) < min_n:
        return None
    return round(100.0 * sum(1 for h in hs if h <= value) / len(hs), 1)


def standardize(raw, caps, cap=3.0):
    """Raw characteristic -> exposure. raw/caps aligned lists; None stays None (filled later by the caller).
    Cap-weighted mean 0, equal-weighted sd 1, outliers capped at +-cap, done twice so the cap holds after re-scaling."""
    vals = list(raw)
    for _ in range(2):
        mu = wmean(vals, caps)
        sd = stdev(vals)
        if mu is None or not sd:
            return [None if v is None else 0.0 for v in vals]
        vals = [None if v is None else max(-cap, min(cap, (v - mu) / sd)) for v in vals]
    mu = wmean(vals, caps) or 0.0
    sd = stdev(vals) or 1.0
    return [None if v is None else (v - mu) / sd for v in vals]


def fill_missing(expo, groups):
    """A stock missing a characteristic takes its sector's median exposure (Barra fills from peers), else 0."""
    by = {}
    for e, g in zip(expo, groups):
        if e is not None:
            by.setdefault(g, []).append(e)
    med = {}
    for g, xs in by.items():
        xs = sorted(xs)
        med[g] = xs[len(xs) // 2]
    return [e if e is not None else med.get(g, 0.0) for e, g in zip(expo, groups)]


def combine(parts, weights):
    """Weighted blend of already-standardised descriptors (each a list), skipping a missing descriptor per stock."""
    n = len(parts[0])
    out = []
    for i in range(n):
        num = den = 0.0
        for p, w in zip(parts, weights):
            v = p[i]
            if v is None:
                continue
            num += v * w
            den += w
        out.append(num / den if den else None)
    return out


# ---------------------------------------------------------------------------------------------- linear algebra
def solve(a, b):
    """Solve a x = b for a small square a (Gaussian elimination with partial pivoting). Returns None if singular."""
    n = len(a)
    m = [list(map(float, row)) + [float(bb)] for row, bb in zip(a, b)]
    for c in range(n):
        p = max(range(c, n), key=lambda r: abs(m[r][c]))
        if abs(m[p][c]) < 1e-12:
            return None
        m[c], m[p] = m[p], m[c]
        piv = m[c][c]
        for k in range(c, n + 1):
            m[c][k] /= piv
        for r in range(n):
            if r != c and m[r][c]:
                f = m[r][c]
                row_r, row_c = m[r], m[c]
                for k in range(c, n + 1):
                    row_r[k] -= f * row_c[k]
    return [m[i][n] for i in range(n)]


def inverse(a):
    n = len(a)
    cols = []
    for j in range(n):
        e = [0.0] * n
        e[j] = 1.0
        x = solve(a, e)
        if x is None:
            return None
        cols.append(x)
    return [[cols[j][i] for j in range(n)] for i in range(n)]


class Design:
    """One month's regression design: rows of factor loadings after the sector constraint is substituted out.

    Columns: [market, sector_1..sector_{K-1} (constrained), style_1..style_S]. The last sector's return is
    -sum(w_k/w_K * f_k). `pinv` is (X'WX)^-1 X'W, so a day's factor returns are pinv . r (P x N times N)."""

    def __init__(self, sectors, sector_names, styles, weights):
        self.sector_names = list(sector_names)
        self.k = len(self.sector_names)
        self.s = len(styles)
        n = len(weights)
        caps = weights
        tot = sum(caps) or 1.0
        sw = {name: 0.0 for name in self.sector_names}
        for sec, c in zip(sectors, caps):
            if sec in sw:
                sw[sec] += c / tot
        self.sector_weight = [sw[name] for name in self.sector_names]
        last = self.sector_weight[-1] or 1e-9
        idx = {name: i for i, name in enumerate(self.sector_names)}
        rows = []
        for i in range(n):
            row = [1.0]
            si = idx.get(sectors[i])
            for k in range(self.k - 1):
                v = (1.0 if si == k else 0.0) - (self.sector_weight[k] / last if si == self.k - 1 else 0.0)
                row.append(v)
            for st in styles:
                row.append(st[i])
            rows.append(row)
        self.rows = rows
        self.p = len(rows[0]) if rows else 0
        w = [math.sqrt(max(c, 0.0)) for c in caps]
        self.w = w
        xtwx = [[0.0] * self.p for _ in range(self.p)]
        for row, wi in zip(rows, w):
            for a in range(self.p):
                ra = row[a] * wi
                if not ra:
                    continue
                xa = xtwx[a]
                for b in range(a, self.p):
                    xa[b] += ra * row[b]
        for a in range(self.p):
            for b in range(a):
                xtwx[a][b] = xtwx[b][a]
        # a whisker of ridge: a style with no spread that month (say, no filings yet) gets a zero return instead of
        # making the system singular; too small to move anything else
        ridge = 1e-7 * (sum(xtwx[a][a] for a in range(self.p)) / max(1, self.p))
        for a in range(self.p):
            xtwx[a][a] += ridge
        self.inv = inverse(xtwx)
        self.ok = self.inv is not None
        if self.ok:
            self.pinv = [[sum(self.inv[a][c] * rows[i][c] for c in range(self.p)) * w[i] for i in range(n)] for a in range(self.p)]

    def factor_returns(self, r):
        """r: list aligned with the design's stocks (None = no return that day, treated as 0 weight-free miss).
        Returns (market, sectors[K], styles[S]) in the original sector set, plus residuals."""
        if not self.ok:
            return None
        rr = [0.0 if x is None else x for x in r]
        f = [sum(pi * ri for pi, ri in zip(prow, rr)) for prow in self.pinv]
        mkt = f[0]
        sec = f[1:self.k]
        last = -sum(self.sector_weight[k] / (self.sector_weight[-1] or 1e-9) * sec[k] for k in range(self.k - 1))
        sec = sec + [last]
        sty = f[self.k:]
        resid = []
        for row, x, raw in zip(self.rows, rr, r):
            if raw is None:
                resid.append(None)
                continue
            fit = sum(a * b for a, b in zip(row, f))
            resid.append(x - fit)
        return {"market": mkt, "sectors": sec, "styles": sty, "resid": resid, "raw": f}


def robust_returns(r, cap=0.35):
    """A day's stock returns with prints beyond +-cap pulled to the cap (a regression should not chase one print)."""
    return [None if x is None else max(-cap, min(cap, x)) for x in r]


# ---------------------------------------------------------------------------------------------- risk
def ewma_cov(series, half_life=90, min_obs=60):
    """series: list of rows (one per day, oldest first), each a list of factor returns. Returns the daily covariance."""
    if len(series) < min_obs:
        return None
    lam = 0.5 ** (1.0 / half_life)
    p = len(series[0])
    ws = [lam ** (len(series) - 1 - t) for t in range(len(series))]
    tot = sum(ws)
    mu = [sum(w * row[j] for w, row in zip(ws, series)) / tot for j in range(p)]
    cov = [[0.0] * p for _ in range(p)]
    for w, row in zip(ws, series):
        d = [row[j] - mu[j] for j in range(p)]
        for a in range(p):
            da = d[a] * w
            ca = cov[a]
            for b in range(a, p):
                ca[b] += da * d[b]
    for a in range(p):
        for b in range(a, p):
            cov[a][b] /= tot
            cov[b][a] = cov[a][b]
    return cov


def ewma_var(xs, half_life=90):
    """Exponentially weighted mean of squares (mean taken as zero for daily residuals). None-safe."""
    lam = 0.5 ** (1.0 / half_life)
    num = den = 0.0
    w = 1.0
    for x in reversed(xs):
        if x is not None:
            num += w * x * x
            den += w
        w *= lam
    return num / den if den else None


def portfolio_risk(x, cov, spec_var=0.0):
    """x: exposures (list), cov: daily covariance. Returns (total_var, factor_var, contributions list)."""
    p = len(x)
    fx = [sum(cov[a][b] * x[b] for b in range(p)) for a in range(p)]
    fvar = sum(x[a] * fx[a] for a in range(p))
    contrib = [x[a] * fx[a] for a in range(p)]
    return fvar + spec_var, fvar, contrib


def corr_from_cov(cov):
    p = len(cov)
    sd = [math.sqrt(max(cov[i][i], 1e-18)) for i in range(p)]
    return [[cov[i][j] / (sd[i] * sd[j]) for j in range(p)] for i in range(p)]


def avg_pairwise_corr(rows):
    """Average pairwise correlation of a basket's daily returns from variance of the average vs average variance.
    rows: list of per-stock return lists (same length; None skipped per day). Cheap stand-in for every pair."""
    if len(rows) < 5:
        return None
    t = len(rows[0])
    avg = []
    for d in range(t):
        xs = [r[d] for r in rows if r[d] is not None]
        avg.append(sum(xs) / len(xs) if len(xs) >= 3 else None)
    var_avg = stdev(avg)
    sds = [stdev(r) for r in rows]
    sds = [s for s in sds if s]
    if not var_avg or not sds:
        return None
    n = len(sds)
    mv = sum(s * s for s in sds) / n
    rho = ((var_avg ** 2) * n / mv - 1.0) / (n - 1) if n > 1 else None
    return None if rho is None else max(-1.0, min(1.0, rho))


def cum(xs):
    """Compounded return of a list of simple returns."""
    g = 1.0
    for x in xs:
        if x is not None:
            g *= 1.0 + x
    return g - 1.0

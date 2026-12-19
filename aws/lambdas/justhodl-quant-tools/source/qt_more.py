"""The second batch of quant tools (Khalid, 2026-12-19: "I loveeeee these mathematical formulas keep adding whatever ones that
you think would improve my system"). Pure Python, no input or output, the same maths as jh-chart-quant.js 1.1.0.

  ulcer / pain_stats      drawdown from the high, Ulcer index (root mean square drawdown), Martin, Sortino and Calmar ratios
  corr_forecast           correlation with the S&P 500 for the next 3 months: exponential average (lambda 0.99) blended 80/20
                          with the 10-year correlation (a DCC-style forecast)
  crash_link              crash-day capture (move on the S&P 500's worst 5% of days over the S&P's), downside beta, tail link
  cusum_state             two-sided CUSUM on returns over their own GARCH volatility: flags a break in the trend
  turbulence              Kritzman-Li financial turbulence: how unusual today's moves across 13 markets are (Mahalanobis)
  absorption              Kritzman-Li-Page-Rigobon absorption ratio: share of the risk of 41 large US stocks carried by the top
                          fifth of its eigenvectors, and its standardized shift (15 days against the last year)
  expanding_pct           percentile of each value among all earlier values (no look-ahead)
Every setting was picked on 1996-2010 and checked on 2011-2026 (qt_records.RECORD_MORE)."""
from __future__ import annotations

import bisect
import math
from collections import deque


def finite(x):
    return isinstance(x, (int, float)) and math.isfinite(x)


# ------------------------------------------------------------------ drawdown and Ulcer

def drawdown(px):
    """Drawdown from the running high (0 at a new high, -0.25 = 25% below it)."""
    out, peak = [], None
    for v in px:
        if finite(v) and v > 0:
            peak = v if peak is None or v > peak else peak
            out.append(v / peak - 1)
        else:
            out.append(None)
    return out


def ulcer(px, w=252):
    """Ulcer index at each bar: root mean square of the drawdowns from the highest close of the last w bars, over those w bars
    (Peter Martin, 1987). Rolling max by a monotonic queue and rolling mean by running sums, so O(n)."""
    n = len(px)
    dd = [None] * n
    q = deque()
    for i in range(n):
        while q and q[0] <= i - w:
            q.popleft()
        while q and px[q[-1]] <= px[i]:
            q.pop()
        q.append(i)
        dd[i] = px[i] / px[q[0]] - 1
    out = [None] * n
    s = 0.0
    for i in range(n):
        s += dd[i] * dd[i]
        if i >= w:
            s -= dd[i - w] * dd[i - w]
        if i >= w - 1:
            out[i] = math.sqrt(max(0.0, s) / w)
    return out


def pain_stats(px, ppy=252, years=3):
    """Today's pain numbers for one market: drawdown from its high, worst drop, 1-year Ulcer, and over the last `years`:
    yearly return, Martin ratio (return / Ulcer), Sortino ratio (return / downside deviation), Calmar ratio (return / worst
    drop)."""
    n = len(px)
    if n < ppy + 2:
        return None
    dd = drawdown(px)
    hi = max(range(n), key=lambda i: px[i])
    u1 = ulcer(px, ppy)[-1]
    w = min(n - 1, years * ppy)
    seg = px[n - 1 - w:]
    yrs = w / ppy
    ret = (seg[-1] / seg[0]) ** (1 / yrs) - 1
    lr = [math.log(seg[i] / seg[i - 1]) for i in range(1, len(seg))]
    dsd = math.sqrt(sum(min(0.0, x) ** 2 for x in lr) / len(lr)) * math.sqrt(ppy)
    u3 = math.sqrt(sum(d * d for d in drawdown(seg)) / len(seg))
    mdd3 = min(drawdown(seg))
    return {"dd": dd[-1], "high_i": hi, "mdd": min(d for d in dd if d is not None), "ulcer": u1, "ret3": ret,
            "ulcer3": u3, "mdd3": mdd3, "martin": ret / u3 if u3 > 0 else None, "sortino": ret / dsd if dsd > 0 else None,
            "calmar": ret / -mdd3 if mdd3 < 0 else None}


# ------------------------------------------------------------------ correlation with the S&P 500 and the crash link

def ewma_corr(x, y, lam=0.99):
    """Exponentially weighted correlation (zero-mean, RiskMetrics style); x, y daily log returns, None for no data."""
    out = [None] * len(x)
    sxx = syy = sxy = None
    for i in range(len(x)):
        a, b = x[i], y[i]
        if finite(a) and finite(b):
            if sxx is None:
                sxx, syy, sxy = a * a + 1e-10, b * b + 1e-10, a * b
            else:
                sxx = lam * sxx + (1 - lam) * a * a
                syy = lam * syy + (1 - lam) * b * b
                sxy = lam * sxy + (1 - lam) * a * b
        if sxx is not None and sxx > 0 and syy > 0:
            out[i] = sxy / math.sqrt(sxx * syy)
    return out


def rolling_corr(x, y, w):
    """Plain correlation over the last w days where both have a return (running sums)."""
    out = [None] * len(x)
    buf = deque()
    s = [0.0] * 5
    for i in range(len(x)):
        a, b = x[i], y[i]
        if finite(a) and finite(b):
            buf.append((a, b))
            s[0] += a; s[1] += b; s[2] += a * a; s[3] += b * b; s[4] += a * b
            if len(buf) > w:
                a0, b0 = buf.popleft()
                s[0] -= a0; s[1] -= b0; s[2] -= a0 * a0; s[3] -= b0 * b0; s[4] -= a0 * b0
        m = len(buf)
        if m >= min(w, 500) * 0.7 and m > 60:
            va = s[2] - s[0] * s[0] / m
            vb = s[3] - s[1] * s[1] / m
            if va > 0 and vb > 0:
                out[i] = (s[4] - s[0] * s[1] / m) / math.sqrt(va * vb)
    return out


CORR_LAM = 0.99
CORR_LONG = 2520
CORR_BLEND = 0.2


def corr_forecast(x, y):
    """Next 3 months' correlation forecast: 80% exponential average (lambda 0.99), 20% the 10-year correlation."""
    e = ewma_corr(x, y, CORR_LAM)
    lt = rolling_corr(x, y, CORR_LONG)
    return [((1 - CORR_BLEND) * e[i] + CORR_BLEND * lt[i]) if (e[i] is not None and lt[i] is not None) else e[i]
            for i in range(len(x))]


def crash_link(x, y, w=756, q=0.05):
    """Over the last w days both traded: crash-day capture (average move on the S&P 500's worst q of days over the S&P's
    average move on those days), downside beta (beta on S&P down days), tail link (share of the S&P's worst days that were
    also among this market's own worst q), plain beta and correlation."""
    pairs = [(a, b) for a, b in zip(x, y) if finite(a) and finite(b)][-w:]
    if len(pairs) < w * 0.6:
        return None
    a = [p[0] for p in pairs]
    b = [p[1] for p in pairs]
    k = max(5, int(len(b) * q))
    qb = sorted(b)[k - 1]
    qa = sorted(a)[k - 1]
    worst = [i for i in range(len(b)) if b[i] <= qb]
    cap = (sum(a[i] for i in worst) / len(worst)) / (sum(b[i] for i in worst) / len(worst))
    tail = sum(1 for i in worst if a[i] <= qa) / len(worst)

    def beta(ix):
        xs = [a[i] for i in ix]
        ys = [b[i] for i in ix]
        mx, my = sum(xs) / len(xs), sum(ys) / len(ys)
        vy = sum((v - my) ** 2 for v in ys)
        return sum((xs[j] - mx) * (ys[j] - my) for j in range(len(xs))) / vy if vy > 0 else None
    allix = range(len(b))
    down = [i for i in allix if b[i] < 0]
    ma, mb = sum(a) / len(a), sum(b) / len(b)
    va, vb = sum((v - ma) ** 2 for v in a), sum((v - mb) ** 2 for v in b)
    cor = sum((a[i] - ma) * (b[i] - mb) for i in allix) / math.sqrt(va * vb) if va > 0 and vb > 0 else None
    return {"capture": cap, "tail": tail, "dbeta": beta(down), "beta": beta(list(allix)), "corr": cor, "days": len(b)}


# ------------------------------------------------------------------ CUSUM trend breaks

CUSUM_K = 0.0
CUSUM_H = 12.0


def cusum_state(z, k=CUSUM_K, h=CUSUM_H):
    """Two-sided CUSUM (Page, 1954) on standardized returns z (return / its GARCH volatility). The down sum adds every day's
    move (plus k) and stays at or below 0; past -h it flags a break down (state -1) and both sums restart; the up sum mirrors
    it (state +1). Returns (state, up sum, down sum) per bar; state starts at +1."""
    sp = sn = 0.0
    st = 1
    S, P, N = [], [], []
    for x in z:
        if finite(x):
            sp = max(0.0, sp + x - k)
            sn = min(0.0, sn + x + k)
            if sn < -h:
                st, sp, sn = -1, 0.0, 0.0
            elif sp > h:
                st, sp, sn = 1, 0.0, 0.0
        S.append(st)
        P.append(sp)
        N.append(sn)
    return S, P, N


# ------------------------------------------------------------------ small linear algebra

def _chol_solve(C, y):
    """Solve C x = y for a symmetric positive definite C (lists) by Cholesky; None if not positive definite."""
    k = len(C)
    L = [[0.0] * k for _ in range(k)]
    for i in range(k):
        for j in range(i + 1):
            s = C[i][j] - sum(L[i][t] * L[j][t] for t in range(j))
            if i == j:
                if s <= 1e-18:
                    return None
                L[i][i] = math.sqrt(s)
            else:
                L[i][j] = s / L[j][j]
    z = [0.0] * k
    for i in range(k):
        z[i] = (y[i] - sum(L[i][t] * z[t] for t in range(i))) / L[i][i]
    x = [0.0] * k
    for i in range(k - 1, -1, -1):
        x[i] = (z[i] - sum(L[t][i] * x[t] for t in range(i + 1, k))) / L[i][i]
    return x


def _orth(Z):
    """Modified Gram-Schmidt on the columns of Z (k x m, list of rows). Returns Q with orthonormal columns."""
    k, m = len(Z), len(Z[0])
    cols = [[Z[r][c] for r in range(k)] for c in range(m)]
    for c in range(m):
        v = cols[c]
        for p in range(c):
            u = cols[p]
            d = sum(v[r] * u[r] for r in range(k))
            for r in range(k):
                v[r] -= d * u[r]
        nv = math.sqrt(sum(t * t for t in v)) or 1.0
        cols[c] = [t / nv for t in v]
    return [[cols[c][r] for c in range(m)] for r in range(k)]


# ------------------------------------------------------------------ turbulence (13 markets)

TURB_W = 5          # 5-day sums of log returns (markets close at different hours)
TURB_LOOK = 1260    # 5 years of those for the mean and covariance (data before the day)
TURB_SMOOTH = 10


def turbulence(R):
    """R: list of rows (one per day) of daily log returns for k markets, None for no data. Returns the daily turbulence:
    d = (y - mu)' C^-1 (y - mu) / k, y = today's 5-day returns, mu and C from the previous 5 years of 5-day returns."""
    n = len(R)
    k = len(R[0]) if n else 0
    R5 = [None] * n
    for i in range(TURB_W - 1, n):
        rows = R[i - TURB_W + 1:i + 1]
        if all(all(finite(v) for v in r) for r in rows):
            R5[i] = [sum(r[j] for r in rows) for j in range(k)]
    out = [None] * n
    win = deque()
    S1 = [0.0] * k
    S2 = [[0.0] * k for _ in range(k)]
    for i in range(n):
        y = R5[i]
        m = len(win)
        if y is not None and m >= TURB_LOOK * 0.8:
            mu = [S1[j] / m for j in range(k)]
            C = [[(S2[a][b] - m * mu[a] * mu[b]) / (m - 1) for b in range(k)] for a in range(k)]
            dv = [y[j] - mu[j] for j in range(k)]
            sol = _chol_solve(C, dv)
            if sol is not None:
                out[i] = sum(dv[j] * sol[j] for j in range(k)) / k
        if y is not None:
            win.append(y)
            for a in range(k):
                S1[a] += y[a]
                ya = y[a]
                row = S2[a]
                for b in range(k):
                    row[b] += ya * y[b]
            if len(win) > TURB_LOOK:
                o = win.popleft()
                for a in range(k):
                    S1[a] -= o[a]
                    oa = o[a]
                    row = S2[a]
                    for b in range(k):
                        row[b] -= oa * o[b]
    return out


def smooth(x, w):
    out = [None] * len(x)
    for i in range(w - 1, len(x)):
        seg = x[i - w + 1:i + 1]
        if all(v is not None for v in seg):
            out[i] = sum(seg) / w
    return out


def expanding_pct(x, start=756):
    """Percentile (0-100) of each value among every earlier value (including itself), after `start` values."""
    out = [None] * len(x)
    hist = []
    for i, v in enumerate(x):
        if v is None or not finite(v):
            continue
        bisect.insort(hist, v)
        if len(hist) >= start:
            out[i] = 100.0 * bisect.bisect_right(hist, v) / len(hist)
    return out


# ------------------------------------------------------------------ absorption ratio (41 large US stocks)

AR_HL = 250
AR_FRAC = 5
AR_WARM = 250


def absorption(R, hl=AR_HL, frac=AR_FRAC, warm=AR_WARM):
    """R: rows of daily log returns for k stocks (None = no trade that day, counted as flat). Exponentially weighted
    covariance (half-life hl days); the absorption ratio is the share of its total variance in the top k/frac eigenvectors,
    tracked by one subspace iteration a day from yesterday's vectors (60 sweeps at the end of the warm-up), read as the trace of
    the covariance on those vectors."""
    n = len(R)
    k = len(R[0]) if n else 0
    m = max(1, k // frac)
    lam = 0.5 ** (1.0 / hl)
    mu = [0.0] * k
    C = [[(1e-4 if a == b else 0.0) for b in range(k)] for a in range(k)]
    Q = [[1.0 if r == c else 0.0 for c in range(m)] for r in range(k)]
    out = [None] * n
    for i in range(n):
        x = [v if finite(v) else 0.0 for v in R[i]]
        for a in range(k):
            mu[a] = lam * mu[a] + (1 - lam) * x[a]
        z = [x[a] - mu[a] for a in range(k)]
        w1 = 1 - lam
        for a in range(k):
            row = C[a]
            za = z[a] * w1
            for b in range(k):
                row[b] = lam * row[b] + za * z[b]
        if i < warm:
            continue
        for _ in range(60 if i == warm else 0):
            Q = _orth([[sum(C[r][t] * Q[t][c] for t in range(k)) for c in range(m)] for r in range(k)])
        Qt = [[Q[t][c] for t in range(k)] for c in range(m)]
        CQ = [[sum(map(lambda u, v: u * v, C[r], Qt[c])) for c in range(m)] for r in range(k)]
        top = sum(Q[r][c] * CQ[r][c] for r in range(k) for c in range(m))
        tr = sum(C[a][a] for a in range(k))
        Q = _orth(CQ)
        out[i] = top / tr if tr > 0 else None
    return out


def ar_shift(ar, s=15, l=252):
    """Standardized shift: (average of the last s days - average of the last l days) / standard deviation of the last l."""
    out = [None] * len(ar)
    for i in range(l - 1, len(ar)):
        seg = ar[i - l + 1:i + 1]
        if any(v is None for v in seg):
            continue
        mlong = sum(seg) / l
        sd = math.sqrt(sum((v - mlong) ** 2 for v in seg) / l)
        if sd > 0:
            out[i] = (sum(seg[-s:]) / s - mlong) / sd
    return out


# ------------------------------------------------------------------ credit spread trend

CREDIT_LOOK = 252


def credit_trend(spread):
    """Spread minus its own average over the last CREDIT_LOOK readings (above 0 = widening: credit is getting worse)."""
    out = [None] * len(spread)
    buf = deque()
    s = 0.0
    for i, v in enumerate(spread):
        if not finite(v):
            continue
        buf.append(v)
        s += v
        if len(buf) > CREDIT_LOOK:
            s -= buf.popleft()
        if len(buf) == CREDIT_LOOK:
            out[i] = v - s / CREDIT_LOOK
    return out

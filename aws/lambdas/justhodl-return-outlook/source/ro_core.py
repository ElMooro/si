"""Return outlook core: what the S&P 500 did next from conditions like today's, over 1 month, 6 months and 1 year.

Pure functions (no network). The engine hands in monthly series {YYYY-MM: value}.

The idea, in plain words
------------------------
Each month since the 1950s is described by ten readings anyone can check: the S&P 500's trend, its last year,
how far it sits under its high, how jumpy it has been, the extra yield on riskier company bonds and how fast that
is moving, the gap between long and short Treasury yields, what the Fed did to rates over the year, how expensive
stocks are against the size of the economy, and whether unemployment is turning up.

To read today, we find the past months that looked most like it (nearest neighbours on those readings, each reading
measured against its own history), keep them spread out so one episode doesn't count many times, and look at what
the S&P 500 did over the next 1, 6 and 12 months. The outlook is halfway between that and the usual result, because
history never repeats exactly. The spread of those months' outcomes gives a range and a chance of a gain.

Honesty: the same rule is run month by month from 1975, using only what was known at the time, and its calls are
scored against what came next, separately for 1975-1995, 1996-2009 and 2010 on (walk-forward test). Returns are
price changes (dividends not included).
"""
from __future__ import annotations

import math

HORIZONS = (("1m", 1), ("6m", 6), ("12m", 12))
LAMBDA = 0.25         # ridge shrink, as a share of the months fitted (fixed in advance, not tuned)
K = 30                # look-alike months kept
GAP = 3               # look-alikes at least this many months apart
TEST_FROM = "1975-01"
TRAIN_MIN = 120       # months of history needed before a call is made
ERAS = (("1975-01", "1995-12"), ("1996-01", "2009-12"), ("2010-01", "2099-12"))
VERDICT_BAND = {"1m": 0.5, "6m": 2.0, "12m": 3.0}   # percentage points from the usual result

FACTORS = [
    # key, label, plain meaning of a high reading
    ("trend", "Trend vs 10-month average", "S&P 500 well above its 10-month average"),
    ("mom12", "Last 12 months", "S&P 500 up a lot over the past year"),
    ("dd", "Below its 12-month high", "S&P 500 far under its high"),
    ("rvol", "How jumpy (12-month)", "big monthly swings"),
    ("credit", "Riskier bond spread", "riskier companies pay much more than Treasuries"),
    ("credit_chg", "Spread change, 6 months", "that spread widening fast"),
    ("curve", "10-year minus 3-month yield", "a steep yield curve"),
    ("fed12", "Fed funds change, 12 months", "the Fed raised rates a lot"),
    ("value", "Stocks vs economy, vs 20 years", "stocks expensive against the economy"),
    ("jobs", "Unemployment off its low", "unemployment rising off its low"),
]


def is_num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def add_months(m, k):
    y, mo = int(m[:4]), int(m[5:7]) - 1 + k
    y += mo // 12
    mo %= 12
    return "%04d-%02d" % (y, mo + 1)


def month_range(a, b):
    out, m = [], a
    while m <= b:
        out.append(m)
        m = add_months(m, 1)
    return out


def to_monthly(pairs, how="last"):
    acc = {}
    for p in pairs or []:
        if not p or len(p) < 2:
            continue
        m, v = str(p[0])[:7], p[1]
        if isinstance(v, str):
            try:
                v = float(v)
            except ValueError:
                continue
        if len(m) != 7 or m[4] != "-" or not is_num(v):
            continue
        acc.setdefault(m, []).append(v)
    f = {"avg": lambda xs: sum(xs) / len(xs), "last": lambda xs: xs[-1]}[how]
    return {m: f(xs) for m, xs in sorted(acc.items())}


def known(s, grid, lag=0, hold=6):
    """Value known at the end of each grid month: the newest observation dated at least `lag` months earlier,
    carried at most `hold` months."""
    ks = sorted(s)
    out, j, last = {}, 0, None
    for m in grid:
        cut = add_months(m, -lag)
        while j < len(ks) and ks[j] <= cut:
            last = ks[j]
            j += 1
        if last is not None and (len(grid) and _gap(last, cut) <= hold):
            out[m] = s[last]
    return out


def _gap(a, b):
    return (int(b[:4]) - int(a[:4])) * 12 + int(b[5:7]) - int(a[5:7])


def build_features(d, last_month):
    """d: spx (month-end close), baa10y, gs10, tb3, ff, unrate, equities, gdp -> {month: {factor: value}}"""
    spx = d["spx"]
    first = min(spx)
    grid = month_range(first, last_month)
    px = {m: spx[m] for m in grid if m in spx}
    baa = known(d.get("baa10y") or {}, grid, 0, 3)
    gs10 = known(d.get("gs10") or {}, grid, 0, 3)
    tb3 = known(d.get("tb3") or {}, grid, 0, 3)
    ff = known(d.get("ff") or {}, grid, 0, 3)
    un = known(d.get("unrate") or {}, grid, 1, 3)
    eq = d.get("equities") or {}
    gdp = d.get("gdp") or {}
    ratio = {m: math.log(eq[m] / gdp[m]) for m in eq if m in gdp and eq[m] > 0 and gdp[m] > 0}
    ratio_k = known(ratio, grid, 6, 4)
    feats = {}
    rets = {}
    for i, m in enumerate(grid):
        if m in px and add_months(m, -1) in px:
            rets[m] = math.log(px[m] / px[add_months(m, -1)])
    for m in grid:
        if m not in px:
            continue
        f = {}
        back = [px.get(add_months(m, -k)) for k in range(0, 10)]
        if all(is_num(x) for x in back):
            f["trend"] = (px[m] / (sum(back) / 10) - 1) * 100
        p12 = px.get(add_months(m, -12))
        if is_num(p12):
            f["mom12"] = (px[m] / p12 - 1) * 100
        hi = [px.get(add_months(m, -k)) for k in range(0, 13)]
        hi = [x for x in hi if is_num(x)]
        if len(hi) >= 12:
            f["dd"] = (1 - px[m] / max(hi)) * 100
        rr = [rets.get(add_months(m, -k)) for k in range(0, 12)]
        if all(is_num(x) for x in rr):
            mu = sum(rr) / 12
            f["rvol"] = math.sqrt(sum((x - mu) ** 2 for x in rr) / 11) * math.sqrt(12) * 100
        if m in baa:
            f["credit"] = baa[m]
            b6 = baa.get(add_months(m, -6))
            if is_num(b6):
                f["credit_chg"] = baa[m] - b6
        if m in gs10 and m in tb3:
            f["curve"] = gs10[m] - tb3[m]
        f12 = ff.get(add_months(m, -12))
        if m in ff and is_num(f12):
            f["fed12"] = ff[m] - f12
        if m in ratio_k:
            past = [ratio_k.get(add_months(m, -k)) for k in range(0, 240)]
            past = [x for x in past if is_num(x)]
            if len(past) >= 120:
                f["value"] = (ratio_k[m] - sum(past) / len(past)) * 100
        if m in un:
            low = [un.get(add_months(m, -k)) for k in range(0, 13)]
            low = [x for x in low if is_num(x)]
            if len(low) >= 12:
                f["jobs"] = un[m] - min(low)
        feats[m] = f
    return feats


def forward(spx, m, k):
    a, b = spx.get(m), spx.get(add_months(m, k))
    if is_num(a) and is_num(b) and a > 0:
        return (b / a - 1) * 100
    return None


def complete(feats):
    keys = [f[0] for f in FACTORS]
    return {m: f for m, f in feats.items() if all(k in f for k in keys)}


def _stats(rows, keys):
    out = {}
    for k in keys:
        xs = [r[k] for r in rows]
        mu = sum(xs) / len(xs)
        sd = math.sqrt(sum((x - mu) ** 2 for x in xs) / max(1, len(xs) - 1)) or 1.0
        out[k] = (mu, sd)
    return out


def quantile(xs, q):
    if not xs:
        return None
    s = sorted(xs)
    pos = (len(s) - 1) * q
    lo, hi = int(math.floor(pos)), int(math.ceil(pos))
    return s[lo] + (s[hi] - s[lo]) * (pos - lo)


def solve(a, b):
    """Solve a x = b (small dense system, Gaussian elimination with pivoting)."""
    n = len(b)
    m = [row[:] + [b[i]] for i, row in enumerate(a)]
    for c in range(n):
        p = max(range(c, n), key=lambda r: abs(m[r][c]))
        m[c], m[p] = m[p], m[c]
        if abs(m[c][c]) < 1e-12:
            return [0.0] * n
        for r in range(n):
            if r != c:
                f = m[r][c] / m[c][c]
                if f:
                    for j in range(c, n + 1):
                        m[r][j] -= f * m[c][j]
    return [m[i][n] / m[i][i] for i in range(n)]


def ridge(xs, ys, lam):
    """Ridge regression on already-scaled rows; the intercept is the mean of ys (not shrunk)."""
    k = len(xs[0])
    my = sum(ys) / len(ys)
    a = [[sum(x[i] * x[j] for x in xs) + (lam if i == j else 0.0) for j in range(k)] for i in range(k)]
    b = [sum(x[i] * (y - my) for x, y in zip(xs, ys)) for i in range(k)]
    return my, solve(a, b)


def call(feats_ok, spx, now, k_months):
    """The outlook made at month `now` for k_months ahead, using only months whose outcome was known by `now`.

    The number: a ridge regression of the next k months' S&P 500 change on the ten readings (each measured against
    its own history), fitted on every past month whose outcome was known, heavily shrunk (LAMBDA) so no reading can
    swing it much on its own. The range and the chance of a gain come from how far such fits missed in the past.
    The look-alike months are the 30 past months closest to today on the same readings (shown for context)."""
    keys = [f[0] for f in FACTORS]
    if now not in feats_ok:
        return None
    pool = [m for m in feats_ok if m <= add_months(now, -k_months) and forward(spx, m, k_months) is not None]
    if len(pool) < TRAIN_MIN:
        return None
    st = _stats([feats_ok[m] for m in pool], keys)
    z = lambda f: [(f[k] - st[k][0]) / st[k][1] for k in keys]  # noqa: E731
    xs = [z(feats_ok[m]) for m in pool]
    ys = [forward(spx, m, k_months) for m in pool]
    b0, beta = ridge(xs, ys, LAMBDA * len(pool))
    zc = z(feats_ok[now])
    pred = b0 + sum(bi * xi for bi, xi in zip(beta, zc))
    resid = [y - (b0 + sum(bi * xi for bi, xi in zip(beta, x))) for x, y in zip(xs, ys)]
    outs = [pred + e for e in resid]
    base_up = sum(1 for y in ys if y > 0) / len(ys) * 100
    dist = sorted((math.sqrt(sum((a - c) ** 2 for a, c in zip(x, zc))), m) for x, m in zip(xs, pool))
    picked = []
    for dd, m in dist:
        if all(abs(_gap(m, p)) >= GAP for _, p in picked):
            picked.append((dd, m))
        if len(picked) >= K:
            break
    near = [forward(spx, m, k_months) for _, m in picked]
    return {
        "expected": pred, "prob_up": sum(1 for x in outs if x > 0) / len(outs) * 100,
        "p10": quantile(outs, 0.1), "p50": quantile(outs, 0.5), "p90": quantile(outs, 0.9),
        "base_mean": b0, "base_up": base_up, "pool": len(pool),
        "look_alike_mean": sum(near) / len(near), "look_alike_up": sum(1 for x in near if x > 0) / len(near) * 100,
        "analogs": [m for _, m in picked], "z": dict(zip(keys, zc)),
        "weights": dict(zip(keys, beta)), "pushes": {k: bi * xi for k, bi, xi in zip(keys, beta, zc)},
    }


def spearman(xs, ys):
    n = len(xs)
    if n < 10:
        return None

    def ranks(v):
        order = sorted(range(n), key=lambda i: v[i])
        r = [0.0] * n
        i = 0
        while i < n:
            j = i
            while j + 1 < n and v[order[j + 1]] == v[order[i]]:
                j += 1
            for t in range(i, j + 1):
                r[order[t]] = (i + j) / 2.0
            i = j + 1
        return r
    rx, ry = ranks(xs), ranks(ys)
    mx, my = sum(rx) / n, sum(ry) / n
    sxy = sum((a - mx) * (b - my) for a, b in zip(rx, ry))
    sx = math.sqrt(sum((a - mx) ** 2 for a in rx))
    sy = math.sqrt(sum((b - my) ** 2 for b in ry))
    return sxy / (sx * sy) if sx and sy else None


def score(rows):
    """rows [(forecast, actual, base_mean)] -> record of the calls."""
    if len(rows) < 12:
        return None
    f = [r[0] for r in rows]
    a = [r[1] for r in rows]
    ic = spearman(f, a)
    srt = sorted(rows, key=lambda r: r[0])
    third = max(1, len(srt) // 3)
    lo, hi = srt[:third], srt[-third:]
    lo_mean = sum(r[1] for r in lo) / len(lo)
    hi_mean = sum(r[1] for r in hi) / len(hi)
    # better/worse than usual calls: right when the actual landed on the same side of the usual result
    side = [r for r in rows if abs(r[0] - r[2]) > 1e-9]
    right = sum(1 for r in side if (r[0] - r[2]) * (r[1] - r[2]) > 0)
    return {"months": len(rows), "rank_corr": ic, "top_third_mean": hi_mean, "bottom_third_mean": lo_mean,
            "spread": hi_mean - lo_mean, "side_right_pct": right / len(side) * 100 if side else None,
            "actual_mean": sum(a) / len(a), "up_pct": sum(1 for x in a if x > 0) / len(a) * 100}


def walk_forward(feats_ok, spx, last_month):
    """Calls made each month from TEST_FROM, scored once their outcome is known."""
    hist = {}
    months = sorted(m for m in feats_ok if m >= TEST_FROM)
    for key, k in HORIZONS:
        for m in months:
            c = call(feats_ok, spx, m, k)
            if not c:
                continue
            h = hist.setdefault(m, {})
            h[key] = c["expected"]
            h[key + "_base"] = c["base_mean"]
            h[key + "_up"] = c["prob_up"]
            act = forward(spx, m, k)
            if act is not None and add_months(m, k) <= last_month:
                h[key + "_actual"] = act
    test = {}
    for key, _ in HORIZONS:
        per = {}
        rows_all = []
        for a, b in ERAS:
            rows = [(h[key], h[key + "_actual"], h[key + "_base"]) for m, h in sorted(hist.items())
                    if a <= m <= b and key + "_actual" in h]
            rows_all += rows
            per["%s to %s" % (a[:4], min(b, last_month)[:4])] = score(rows)
        per["all"] = score(rows_all)
        test[key] = per
    return hist, test


def verdict(key, expected, base):
    d = expected - base
    band = VERDICT_BAND[key]
    if d >= band:
        return "Better than usual"
    if d <= -band:
        return "Worse than usual"
    return "About usual"


def reliability(test_key):
    """Plain grade of how well the calls ranked outcomes after 1996 (both recent eras must agree)."""
    if not test_key:
        return "untested"
    recent = [v for k, v in test_key.items() if k.startswith(("1996", "2010")) and v]
    ics = [v["rank_corr"] for v in recent if is_num(v.get("rank_corr"))]
    if len(ics) < 2:
        return "untested"
    lo = min(ics)
    if lo >= 0.25:
        return "strong"
    if lo >= 0.1:
        return "useful"
    if lo > 0:
        return "weak"
    return "not reliable"


def thirds(feats_ok, spx):
    """For each reading: the low/middle/high third of its history and what the S&P 500 did next in each."""
    out = {}
    for key, label, high in FACTORS:
        months = [m for m in feats_ok]
        vals = sorted(feats_ok[m][key] for m in months)
        if len(vals) < 60:
            continue
        c1, c2 = quantile(vals, 1 / 3), quantile(vals, 2 / 3)
        groups = {"low": [], "middle": [], "high": []}
        for m in months:
            v = feats_ok[m][key]
            groups["low" if v <= c1 else "high" if v > c2 else "middle"].append(m)
        res = {}
        for g, ms in groups.items():
            row = {"months": len(ms)}
            for hk, k in HORIZONS:
                xs = [forward(spx, m, k) for m in ms]
                xs = [x for x in xs if x is not None]
                if xs:
                    row[hk] = sum(xs) / len(xs)
                    row[hk + "_up"] = sum(1 for x in xs if x > 0) / len(xs) * 100
            res[g] = row
        out[key] = {"label": label, "high_means": high, "cuts": [c1, c2], "groups": res}
    return out


def which_third(t, v):
    if not t or not is_num(v):
        return None
    c1, c2 = t["cuts"]
    return "low" if v <= c1 else "high" if v > c2 else "middle"

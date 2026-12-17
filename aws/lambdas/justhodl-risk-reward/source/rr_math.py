"""rr_math - the arithmetic of the risk versus reward meter, pure Python (no numpy in the fleet's runtime).

Mirrored function by function in jh-risk-reward.js (window.JHRiskReward.math) so the page can answer any ticker or any
level the reader types; tests/fixtures/risk-reward/parity.json holds the answers both sides must give.

Everything here looks only backwards from the day it stands on: a plan entered on a past day sets its stop and target from
the volatility of the days before it, and a Monte Carlo path is built from history up to the day it starts.

Conventions
  closes   dividend-adjusted closes, oldest first, with their ISO dates
  A        observations a year: 252 for markets that close on weekends, 365 for coins
  B        observations a month (A / 12 rounded): the block length of the Monte Carlo and the unit of a horizon
  returns  fractions (0.05 = 5%); log returns where named
"""
from __future__ import annotations

import math
from datetime import date, timedelta

PCTS = (5, 10, 25, 50, 75, 90, 95)
FAN_PCTS = (5, 25, 50, 75, 95)


# ------------------------------------------------------------------ small tools

def per_year(dates):
    """252 for symbols that skip weekends, 365 for those that trade every day (coins)."""
    if not dates:
        return 252
    tail = dates[-400:]
    wk = sum(1 for d in tail if date.fromisoformat(d).weekday() >= 5)
    return 365 if wk > 0.1 * len(tail) else 252


def month_obs(A):
    return int(round(A / 12.0))


def pct(sorted_vals, q):
    """Percentile q (0-100) by linear interpolation between closest ranks (numpy's default)."""
    n = len(sorted_vals)
    if n == 0:
        return None
    if n == 1:
        return sorted_vals[0]
    pos = (n - 1) * q / 100.0
    lo = int(math.floor(pos))
    hi = min(lo + 1, n - 1)
    return sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (pos - lo)


def mean(xs):
    return sum(xs) / len(xs) if xs else None


def stdev(xs):
    n = len(xs)
    if n < 2:
        return None
    m = sum(xs) / n
    return math.sqrt(sum((x - m) ** 2 for x in xs) / (n - 1))


def years_back(d, k):
    """The same day k years earlier (28 February for a 29 February)."""
    x = date.fromisoformat(d)
    try:
        return x.replace(year=x.year - k).isoformat()
    except ValueError:
        return x.replace(year=x.year - k, day=28).isoformat()


def first_on_or_after(dates, d):
    lo, hi = 0, len(dates)
    while lo < hi:
        mid = (lo + hi) // 2
        if dates[mid] < d:
            lo = mid + 1
        else:
            hi = mid
    return lo


def rf_daily(dates, rf_points, A):
    """Risk-free return per observation from the 3-month bill rate (annual percent), carried forward to each day."""
    out, j, last = [], 0, None
    pts = sorted(rf_points or [])
    for d in dates:
        while j < len(pts) and pts[j][0] <= d:
            last = pts[j][1]
            j += 1
        out.append((last or 0.0) / 100.0 / A)
    return out


def fnv1a(text):
    h = 0x811C9DC5
    for ch in text.encode("utf-8"):
        h ^= ch
        h = (h * 0x01000193) & 0xFFFFFFFF
    return h


def mulberry32(seed):
    """The same random numbers as the page's mulberry32, so a seeded run gives the same paths on both sides."""
    st = [seed & 0xFFFFFFFF]

    def imul(a, b):
        return (a * b) & 0xFFFFFFFF

    def nxt():
        st[0] = (st[0] + 0x6D2B79F5) & 0xFFFFFFFF
        a = st[0]
        t = imul(a ^ (a >> 15), 1 | a)
        t = ((t + imul(t ^ (t >> 7), 61 | t)) & 0xFFFFFFFF) ^ t
        return ((t ^ (t >> 14)) & 0xFFFFFFFF) / 4294967296.0
    return nxt


# ------------------------------------------------------------------ return and risk over a window

def window(dates, closes, rf, A, i, j):
    """Return, volatility, Sharpe, Sortino, worst fall and Calmar from close i to close j (inclusive)."""
    if j - i < 20:
        return None
    rs, ex = [], []
    for k in range(i + 1, j + 1):
        r = closes[k] / closes[k - 1] - 1.0
        rs.append(r)
        ex.append(r - rf[k])
    days = (date.fromisoformat(dates[j]) - date.fromisoformat(dates[i])).days
    if days <= 0:
        return None
    total = closes[j] / closes[i] - 1.0
    cagr = (closes[j] / closes[i]) ** (365.25 / days) - 1.0
    sd = stdev(ex)
    me = mean(ex)
    down = math.sqrt(sum(min(0.0, e) ** 2 for e in ex) / len(ex))
    peak, pk_i, dd, dd_pk, dd_tr = closes[i], i, 0.0, i, i
    for k in range(i, j + 1):
        if closes[k] > peak:
            peak, pk_i = closes[k], k
        x = closes[k] / peak - 1.0
        if x < dd:
            dd, dd_pk, dd_tr = x, pk_i, k
    rec = None
    if dd < 0:
        for k in range(dd_tr, j + 1):
            if closes[k] >= closes[dd_pk]:
                rec = dates[k]
                break
    vol = stdev(rs)
    return {
        "from": dates[i], "to": dates[j], "n": j - i,
        "total": total, "ret": cagr,
        "vol": vol * math.sqrt(A) if vol is not None else None,
        "sharpe": (me * A) / (sd * math.sqrt(A)) if sd else None,
        "sortino": (me * A) / (down * math.sqrt(A)) if down > 0 else None,
        "dd": dd, "dd_peak": dates[dd_pk], "dd_low": dates[dd_tr], "dd_back": rec,
        "calmar": cagr / abs(dd) if dd < 0 else None,
    }


# ------------------------------------------------------------------ against the S&P 500

def common(dates, closes, bdates, bcloses):
    """Closes of the symbol and the benchmark on the days both have one."""
    bm = dict(zip(bdates, bcloses))
    d, a, b = [], [], []
    for x, c in zip(dates, closes):
        if x in bm:
            d.append(x)
            a.append(c)
            b.append(bm[x])
    return d, a, b


def month_ends(dates):
    """Index of the last observation of each month."""
    out = []
    for k in range(len(dates)):
        if k == len(dates) - 1 or dates[k + 1][:7] != dates[k][:7]:
            out.append(k)
    return out


def capture(ra, rb):
    """Upside and downside capture (geometric, Morningstar's way), beta and correlation of paired returns."""
    up = [(x, y) for x, y in zip(ra, rb) if y > 0]
    dn = [(x, y) for x, y in zip(ra, rb) if y < 0]

    def geo(pairs, side):
        if not pairs:
            return None
        k = len(pairs)
        pa = pb = 0.0
        for x, y in pairs:
            if x <= -1:
                return None
            pa += math.log1p(x)
            pb += math.log1p(y)
        ga, gb = math.exp(pa / k) - 1.0, math.exp(pb / k) - 1.0
        return ga / gb if gb else None
    n = len(ra)
    out = {"n": n, "up": geo(up, 1), "down": geo(dn, -1), "n_up": len(up), "n_down": len(dn),
           "beta": None, "corr": None}
    if n >= 10:
        ma, mb = mean(ra), mean(rb)
        cov = sum((x - ma) * (y - mb) for x, y in zip(ra, rb)) / (n - 1)
        va = sum((x - ma) ** 2 for x in ra) / (n - 1)
        vb = sum((y - mb) ** 2 for y in rb) / (n - 1)
        out["beta"] = cov / vb if vb > 0 else None
        out["corr"] = cov / math.sqrt(va * vb) if va > 0 and vb > 0 else None
    return out


def capture_daily(cd, ca, cb, d0, d1):
    """Capture on daily moves between the common days d0 and d1 (inclusive)."""
    i, j = first_on_or_after(cd, d0), first_on_or_after(cd, d1)
    if j >= len(cd) or cd[j] != d1:
        j = min(j, len(cd) - 1)
    ra = [ca[k] / ca[k - 1] - 1.0 for k in range(i + 1, j + 1)]
    rb = [cb[k] / cb[k - 1] - 1.0 for k in range(i + 1, j + 1)]
    out = capture(ra, rb)
    out["basis"] = "daily"
    return out


def capture_monthly(cd, ca, cb, d0, d1):
    """Capture on monthly moves (month-end closes) from d0 to d1."""
    me = [k for k in month_ends(cd) if d0 <= cd[k] <= d1]
    i0 = first_on_or_after(cd, d0)
    idx = [i0] + [k for k in me if k > i0]
    ra = [ca[idx[k]] / ca[idx[k - 1]] - 1.0 for k in range(1, len(idx))]
    rb = [cb[idx[k]] / cb[idx[k - 1]] - 1.0 for k in range(1, len(idx))]
    out = capture(ra, rb)
    out["basis"] = "monthly"
    return out


# ------------------------------------------------------------------ windows, years and the rolling record

WINDOWS = (("1y", 1), ("3y", 3), ("5y", 5), ("10y", 10), ("all", None))
SINCE = "1995-12-29"


def windows(dates, closes, rf, A, cd, ca, cb):
    """The standard windows up to the last close, each with capture against the S&P 500."""
    out = {}
    j = len(dates) - 1
    for key, yrs in WINDOWS:
        start = years_back(dates[j], yrs) if yrs else SINCE
        if dates[0] > (date.fromisoformat(start) + timedelta(days=7)).isoformat():
            if yrs:
                continue
            start = dates[0]
        i = first_on_or_after(dates, start)
        w = window(dates, closes, rf, A, i, j)
        if not w:
            continue
        if cd:
            w["cap"] = (capture_daily if yrs == 1 else capture_monthly)(cd, ca, cb, dates[i], dates[j])
        out[key] = w
    return out


def years(dates, closes, rf, A, cd, ca, cb):
    """Each calendar year from 1996 (or the first full year): the window stats, daily capture and the S&P 500's year."""
    ends = {}
    for k, d in enumerate(dates):
        ends[d[:4]] = k
    out = []
    ys = sorted(ends)
    for y in ys:
        if y < "1996":
            continue
        prev = str(int(y) - 1)
        if prev not in ends:
            continue
        i, j = ends[prev], ends[y]
        w = window(dates, closes, rf, A, i, j)
        if not w:
            continue
        row = {"y": int(y), "ret": w["total"], "vol": w["vol"], "sharpe": w["sharpe"], "sortino": w["sortino"],
               "dd": w["dd"], "calmar": (w["total"] / abs(w["dd"])) if w["dd"] < 0 else None,
               "partial": y == dates[-1][:4] and dates[-1][5:] < "12-24"}
        if cd:
            c = capture_daily(cd, ca, cb, dates[i], dates[j])
            row["up"], row["down"], row["beta"] = c["up"], c["down"], c["beta"]
            bi, bj = first_on_or_after(cd, dates[i]), min(first_on_or_after(cd, dates[j]), len(cd) - 1)
            row["spx"] = cb[bj] / cb[bi] - 1.0 if bj > bi else None
        out.append(row)
    return out


def rolling(dates, closes, rf, A, yrs=3):
    """Month-end record of the trailing yrs-year Sharpe, Sortino and yearly return (prefix sums, one pass)."""
    n = len(dates)
    s1 = [0.0] * n
    s2 = [0.0] * n
    sd = [0.0] * n
    for k in range(1, n):
        e = closes[k] / closes[k - 1] - 1.0 - rf[k]
        s1[k] = s1[k - 1] + e
        s2[k] = s2[k - 1] + e * e
        sd[k] = sd[k - 1] + (e * e if e < 0 else 0.0)
    out = []
    for j in month_ends(dates):
        st = years_back(dates[j], yrs)
        if st < dates[0]:
            continue
        i = first_on_or_after(dates, st)
        m = j - i
        if m < 60:
            continue
        a, b, c = s1[j] - s1[i], s2[j] - s2[i], sd[j] - sd[i]
        me = a / m
        var = (b - m * me * me) / (m - 1)
        days = (date.fromisoformat(dates[j]) - date.fromisoformat(dates[i])).days
        out.append([dates[j],
                    (me * A) / (math.sqrt(var) * math.sqrt(A)) if var > 0 else None,
                    (me * A) / (math.sqrt(c / m) * math.sqrt(A)) if c > 0 else None,
                    (closes[j] / closes[i]) ** (365.25 / days) - 1.0 if days > 0 else None])
    return out


# ------------------------------------------------------------------ every stretch of a given length

def stretches(dates, closes, H, since=SINCE):
    """Every H-observation stretch since `since`: odds of a gain, average gain and loss, expected value, Omega."""
    i0 = first_on_or_after(dates, since)
    rs = [closes[t + H] / closes[t] - 1.0 for t in range(i0, len(closes) - H)]
    if len(rs) < 20:
        return None
    s = sorted(rs)
    gains = [r for r in rs if r > 0]
    losses = [r for r in rs if r < 0]
    pos, neg = sum(gains), -sum(losses)
    return {"n": len(rs), "from": dates[i0], "p_up": len(gains) / len(rs),
            "gain": mean(gains), "loss": mean(losses), "ev": mean(rs),
            "omega": pos / neg if neg > 0 else None,
            "payoff": (mean(gains) / -mean(losses)) if gains and losses else None,
            "p": [pct(s, q) for q in PCTS]}


# ------------------------------------------------------------------ a stop and a target, tested on history

def sigma_at(logr, t, n=63):
    """Daily volatility of the n log returns ending at close t (logr[k] is the move into close k)."""
    if t < n:
        return None
    xs = logr[t - n + 1:t + 1]
    return stdev(xs)


def log_returns(closes):
    return [0.0] + [math.log(closes[k] / closes[k - 1]) for k in range(1, len(closes))]


def plan_levels(price, sigma, H, mode, a, b):
    """(stop price, target price) for a plan. mode vol: a and b in moves of the horizon's volatility; pct: fractions."""
    if mode == "vol":
        sh = sigma * math.sqrt(H)
        return price * math.exp(-a * sh), price * math.exp(b * sh)
    return price * (1.0 - a), price * (1.0 + b)


def plan_test(dates, closes, H, mode, a, b, step=5, since="1996-01-01", sig_n=63, keep=300):
    """Enter at a past close every `step` observations, exit at the first close at or past the stop or the target,
    or after H observations. Levels come only from the days before entry. Checked at closes (no intraday)."""
    logr = log_returns(closes)
    i0 = max(first_on_or_after(dates, since), sig_n if mode == "vol" else 0)
    trades = []
    n = len(closes)
    for t in range(i0, n - H, step):
        c0 = closes[t]
        sg = sigma_at(logr, t, sig_n) if mode == "vol" else 0.0
        if mode == "vol" and not sg:
            continue
        S, T = plan_levels(c0, sg, H, mode, a, b)
        risk = (c0 - S) / c0
        if risk <= 0:
            continue
        mae = mfe = 0.0
        out, k_exit = "time", H
        for k in range(1, H + 1):
            p = closes[t + k]
            x = p / c0 - 1.0
            if x < mae:
                mae = x
            if x > mfe:
                mfe = x
            if p <= S:
                out, k_exit = "stop", k
                break
            if p >= T:
                out, k_exit = "target", k
                break
        ret = closes[t + k_exit] / c0 - 1.0
        trades.append((dates[t], ret, ret / risk, mae / risk, mfe / risk, k_exit, out, mae, mfe, risk))
    return summarize(trades, keep)


def summarize(trades, keep=300):
    n = len(trades)
    if n < 10:
        return None
    rets = [x[1] for x in trades]
    rr = [x[2] for x in trades]
    wins = [x for x in trades if x[1] > 0]
    loss = [x for x in trades if x[1] < 0]
    tg = [x for x in trades if x[6] == "target"]
    st = [x for x in trades if x[6] == "stop"]
    pos, neg = sum(r for r in rets if r > 0), -sum(r for r in rets if r < 0)
    mae_w = sorted(-x[3] for x in wins)
    mae_all = sorted(-x[3] for x in trades)
    mfe_l = sorted(x[4] for x in loss)
    mfe_all = sorted(x[4] for x in trades)
    by_year = {}
    for x in trades:
        y = x[0][:4]
        b = by_year.setdefault(y, [0, 0, 0.0, 0])
        b[0] += 1
        b[1] += 1 if x[1] > 0 else 0
        b[2] += x[1]
        b[3] += 1 if x[6] == "target" else 0
    mean_mae = mean([-x[3] for x in trades])
    return {
        "n": n, "from": trades[0][0], "to": trades[-1][0],
        "win": len(wins) / n, "hit_target": len(tg) / n, "hit_stop": len(st) / n,
        "timed_out": (n - len(tg) - len(st)) / n,
        "ev": mean(rets), "ev_r": mean(rr),
        "avg_win": mean([x[1] for x in wins]), "avg_loss": mean([x[1] for x in loss]),
        "profit_factor": pos / neg if neg > 0 else None,
        "days_target": pct(sorted(x[5] for x in tg), 50) if tg else None,
        "days_stop": pct(sorted(x[5] for x in st), 50) if st else None,
        "mae_r": [pct(mae_all, q) for q in (50, 75, 90)],
        "mae_win_r": [pct(mae_w, q) for q in (50, 75, 90)] if mae_w else None,
        "mfe_r": [pct(mfe_all, q) for q in (50, 75, 90)],
        "mfe_loss_r": [pct(mfe_l, q) for q in (50, 75, 90)] if mfe_l else None,
        "mae_pct": pct(sorted(x[7] for x in trades), 50),
        "mfe_pct": pct(sorted(x[8] for x in trades), 50),
        "heat_wins": (sum(1 for x in wins if -x[3] >= 0.5) / len(wins)) if wins else None,
        "edge_ratio": (mean([x[4] for x in trades]) / mean_mae) if mean_mae else None,
        "years": [[int(y), v[0], v[1] / v[0], v[2] / v[0], v[3] / v[0]] for y, v in sorted(by_year.items())],
        "sample": [[x[0], round(x[3], 3), round(x[2], 3), {"target": 1, "stop": -1}.get(x[6], 0)]
                   for x in trades[-keep:]],
    }


# ------------------------------------------------------------------ Monte Carlo

def blocks(logr, B):
    """For every start of a B-observation block: its sum, highest and lowest running sum and its own worst fall."""
    out = []
    n = len(logr)
    for i in range(1, n - B + 1):
        c = 0.0
        hi = -1e9
        lo = 1e9
        pk = 0.0
        d = 0.0
        for k in range(i, i + B):
            c += logr[k]
            if c > hi:
                hi = c
            if c < lo:
                lo = c
            if c > pk:
                pk = c
            if pk - c > d:
                d = pk - c
        out.append((c, hi, lo, d))
    return out


def monte_carlo(logr, B, months=(1, 3, 6, 12), N=3000, seed=1, scale=1.0, plans=None, bl=None):
    """Moving-block bootstrap of history: paths of whole months of real days (keeps calm and stormy spells together).
    plans: list of (stop log level, target log level). Returns per horizon month: end-return percentiles, odds of a
    loss, of losing 10% and 20%, the worst fall along the way, and for each plan the odds of target or stop first and
    the plan's expected value; plus a fan of percentiles at every month end."""
    bl = bl if bl is not None else blocks(logr, B)
    ns = len(bl)
    if ns < 24:
        return None
    rng = mulberry32(seed)
    plans = plans or []
    K = max(months)
    ends = {m: [] for m in months}
    dds = {m: [] for m in months}
    fan = [[] for _ in range(K + 1)]
    pl_out = [{m: [0, 0, 0.0] for m in months} for _ in plans]
    for _ in range(N):
        c = 0.0
        run = 0.0
        mdd = 0.0
        state = [None] * len(plans)   # (kind, month) once resolved
        for k in range(K):
            i = int(rng() * ns)
            s, hi, lo, d = bl[i]
            s, hi, lo, d = s * scale, hi * scale, lo * scale, d * scale
            if d > mdd:
                mdd = d
            if run - (c + lo) > mdd:
                mdd = run - (c + lo)
            for q, (S, T) in enumerate(plans):
                if state[q] is not None:
                    continue
                ht, hs = c + hi >= T, c + lo <= S
                if ht and hs:
                    x = c
                    for j in range(i + 1, i + 1 + B):   # list index i holds the block that starts at logr[i + 1]
                        x += logr[j] * scale
                        if x <= S:
                            state[q] = ("S", k + 1)
                            break
                        if x >= T:
                            state[q] = ("T", k + 1)
                            break
                elif ht:
                    state[q] = ("T", k + 1)
                elif hs:
                    state[q] = ("S", k + 1)
            if c + hi > run:
                run = c + hi
            c += s
            m = k + 1
            fan[m].append(c)
            if m in ends:
                ends[m].append(c)
                dds[m].append(mdd)
                for q, (S, T) in enumerate(plans):
                    st = state[q]
                    o = pl_out[q][m]
                    if st is not None and st[0] == "T":
                        o[0] += 1
                        o[2] += math.exp(T) - 1.0
                    elif st is not None and st[0] == "S":
                        o[1] += 1
                        o[2] += math.exp(S) - 1.0
                    else:
                        o[2] += math.exp(c) - 1.0
    res = {"n": N, "block": B, "scale": scale, "h": {}}
    for m in months:
        e = sorted(ends[m])
        r = [math.exp(x) - 1.0 for x in e]
        dd = sorted(1.0 - math.exp(-x) for x in dds[m])
        res["h"][str(m)] = {
            "p": [pct(r, q) for q in PCTS],
            "mean": mean(r), "p_loss": sum(1 for x in r if x < 0) / N,
            "p_loss10": sum(1 for x in r if x <= -0.10) / N, "p_loss20": sum(1 for x in r if x <= -0.20) / N,
            "p_gain10": sum(1 for x in r if x >= 0.10) / N,
            "dd": [pct(dd, 50), pct(dd, 95)],
            "plans": [{"target": o[m][0] / N, "stop": o[m][1] / N, "ev": o[m][2] / N} for o in pl_out],
        }
    res["fan"] = []
    for m in range(K + 1):
        if m == 0:
            res["fan"].append([0, [0.0] * len(FAN_PCTS)])
            continue
        v = sorted(math.exp(x) - 1.0 for x in fan[m])
        res["fan"].append([m, [pct(v, q) for q in FAN_PCTS]])
    return res


def calibrate(dates, closes, B, months=3, N=800, since="2001-01-01", seed=7, every=3):
    """How honest the bands were: at past quarter ends, a Monte Carlo built only from the days before, then the
    real next `months` months. Expect about 90% inside the 5-95 band, 5% below and 5% above."""
    logr = log_returns(closes)
    H = B * months
    me = [k for k in month_ends(dates) if dates[k] >= since and int(dates[k][5:7]) % every == 0 and k + H < len(dates)]
    full = blocks(logr, B)
    inside = below = above = 0
    rows = []
    for k in me:
        m = monte_carlo(logr[:k + 1], B, months=(months,), N=N, seed=seed + k, bl=full[:k + 1 - B])
        if not m:
            continue
        p = m["h"][str(months)]["p"]
        real = closes[k + H] / closes[k] - 1.0
        lo, hi = p[0], p[-1]
        if real < lo:
            below += 1
        elif real > hi:
            above += 1
        else:
            inside += 1
        rows.append([dates[k], lo, p[3], hi, real])
    n = inside + below + above
    if not n:
        return None
    return {"n": n, "inside": inside / n, "below": below / n, "above": above / n, "months": months, "rows": rows}


# ------------------------------------------------------------------ rounding for the wire

def rnd(x, nd=4):
    if isinstance(x, float):
        if math.isnan(x) or math.isinf(x):
            return None
        return round(x, nd)
    if isinstance(x, dict):
        return {k: rnd(v, nd) for k, v in x.items()}
    if isinstance(x, (list, tuple)):
        return [rnd(v, nd) for v in x]
    return x

"""Pure logic for justhodl-stat-arb (no network, no AWS): cointegrated pairs and baskets inside the S&P 500.

Every number here is arithmetic on daily closes adjusted for splits and dividends:
  hedge ratio     ordinary least squares of log price A on log price B (and a constant)
  spread          log A - (alpha + beta * log B)
  z-score         today's spread over the spread's standard deviation in the same window
  cointegration   Engle-Granger: augmented Dickey-Fuller t on the spread (one lag); below -3.34 is the 5% level for two series
  half-life       ln 2 over the speed the spread pulls back, from an AR(1) fit of its daily change on its level
  record          walk-forward since the pair's first common day: every time |z| reaches the entry level on a
                  rolling 252-session fit, the fit is frozen and the trade is followed until |z| falls to the exit
                  level (reverted), reaches the stop level or runs past the time limit (failed)
"""
from __future__ import annotations

import math

EG_CRIT = {"1%": -3.90, "5%": -3.34, "10%": -3.04}
FORM = 504          # sessions for the live fit and the cointegration test (about two years)
ROLL = 252          # sessions for the walk-forward fit (about one year)
ENTRY, EXIT, STOP, MAX_HOLD = 2.0, 0.5, 4.0, 63
HL_MIN, HL_MAX = 2.0, 60.0


def align(a, b):
    """a, b: lists of [date, price] ascending -> (dates, log a, log b) on common dates with prices > 0."""
    mb = {d: p for d, p in b if p and p > 0}
    ds, xa, xb = [], [], []
    for d, p in a:
        q = mb.get(d)
        if q and p and p > 0:
            ds.append(d)
            xa.append(math.log(p))
            xb.append(math.log(q))
    return ds, xa, xb


def ols(x, y):
    n = len(x)
    if n < 3:
        return None
    mx, my = sum(x) / n, sum(y) / n
    sxx = sum((v - mx) ** 2 for v in x)
    if sxx <= 0:
        return None
    sxy = sum((x[i] - mx) * (y[i] - my) for i in range(n))
    b = sxy / sxx
    return my - b * mx, b


def adf_t(e):
    """t statistic of gamma in d e_t = gamma e_{t-1} + phi d e_{t-1} + u (no constant: the spread is centred)."""
    n = len(e)
    if n < 30:
        return None
    de = [e[i] - e[i - 1] for i in range(1, n)]
    rows = [(e[i - 1], de[i - 2], de[i - 1]) for i in range(2, n)]   # (level lag, change lag, change)
    s11 = sum(r[0] * r[0] for r in rows)
    s12 = sum(r[0] * r[1] for r in rows)
    s22 = sum(r[1] * r[1] for r in rows)
    s1y = sum(r[0] * r[2] for r in rows)
    s2y = sum(r[1] * r[2] for r in rows)
    det = s11 * s22 - s12 * s12
    if det <= 0:
        return None
    g = (s22 * s1y - s12 * s2y) / det
    p = (s11 * s2y - s12 * s1y) / det
    sse = sum((r[2] - g * r[0] - p * r[1]) ** 2 for r in rows)
    dof = len(rows) - 2
    if dof <= 0 or sse <= 0:
        return None
    se = math.sqrt(sse / dof * s22 / det)
    return g / se if se > 0 else None


def half_life(e):
    n = len(e)
    if n < 30:
        return None
    lag = e[:-1]
    d = [e[i] - e[i - 1] for i in range(1, n)]
    m = sum(lag) / len(lag)
    sxx = sum((v - m) ** 2 for v in lag)
    if sxx <= 0:
        return None
    md = sum(d) / len(d)
    b = sum((lag[i] - m) * (d[i] - md) for i in range(len(d))) / sxx
    if b >= 0 or b <= -1:
        return None
    return -math.log(2) / math.log(1 + b)


def sd(v):
    n = len(v)
    if n < 2:
        return None
    m = sum(v) / n
    s = math.sqrt(sum((x - m) ** 2 for x in v) / (n - 1))
    return s or None


def live(dates, ly, lx, form=FORM):
    """Today's fit over the last `form` sessions."""
    if len(dates) < 260:
        return None
    y, x = ly[-form:], lx[-form:]
    fit = ols(x, y)
    if not fit:
        return None
    a, b = fit
    e = [y[i] - a - b * x[i] for i in range(len(y))]
    s = sd(e)
    if not s:
        return None
    t = adf_t(e)
    hl = half_life(e)
    ry = [y[i] - y[i - 1] for i in range(1, len(y))]
    rx = [x[i] - x[i - 1] for i in range(1, len(x))]
    c = corr(ry, rx)
    z = e[-1] / s
    z5 = e[-6] / s if len(e) > 6 else None
    z20 = e[-21] / s if len(e) > 21 else None
    return {"alpha": a, "beta": b, "z": z, "z_5d": z5, "z_20d": z20, "adf_t": t, "half_life": hl, "corr": c,
            "spread_sd_pct": 100 * s, "n": len(e), "from": dates[-len(e)], "to": dates[-1],
            "coint": t is not None and t <= EG_CRIT["5%"], "coint_1pct": t is not None and t <= EG_CRIT["1%"]}


def corr(a, b):
    n = min(len(a), len(b))
    if n < 3:
        return None
    a, b = a[-n:], b[-n:]
    ma, mb = sum(a) / n, sum(b) / n
    va = sum((v - ma) ** 2 for v in a)
    vb = sum((v - mb) ** 2 for v in b)
    if va <= 0 or vb <= 0:
        return None
    return sum((a[i] - ma) * (b[i] - mb) for i in range(n)) / math.sqrt(va * vb)


def state(m):
    """Board state from a live fit."""
    if not m:
        return "no fit"
    z, hl = m["z"], m["half_life"]
    good = m["coint"] and hl is not None and HL_MIN <= hl <= HL_MAX
    if good and abs(z) >= ENTRY:
        return "setup"
    if good and abs(z) >= 1.5:
        return "watch"
    if good:
        return "in range"
    return "not cointegrated"


def legs(a, b, m):
    """Plain-words trade the setup points to (a = the y leg, b = the x leg). z > 0: A is rich against B."""
    if not m:
        return None
    if m["z"] > 0:
        return {"sell": a, "buy": b, "ratio": round(m["beta"], 3)}
    return {"buy": a, "sell": b, "ratio": round(m["beta"], 3)}


def record(dates, ly, lx, roll=ROLL, entry=ENTRY, exit_=EXIT, stop=STOP, max_hold=MAX_HOLD):
    """Walk-forward record. Rolling sums keep each step O(1); a trade freezes the fit at entry."""
    n = len(dates)
    trades = []
    if n < roll + 5:
        return trades
    sx = sy = sxx = sxy = syy = 0.0
    for i in range(roll):
        x, y = lx[i], ly[i]
        sx += x; sy += y; sxx += x * x; sxy += x * y; syy += y * y
    t = roll - 1
    busy_until = -1
    while t < n:
        if t >= roll:
            xo, yo, x, y = lx[t - roll], ly[t - roll], lx[t], ly[t]
            sx += x - xo; sy += y - yo; sxx += x * x - xo * xo; sxy += x * y - xo * yo; syy += y * y - yo * yo
        if t > busy_until:
            k = float(roll)
            vx = sxx / k - (sx / k) ** 2
            if vx > 1e-12:
                cxy = sxy / k - (sx / k) * (sy / k)
                b = cxy / vx
                a = sy / k - b * sx / k
                vy = syy / k - (sy / k) ** 2
                ve = vy - 2 * b * cxy + b * b * vx
                if ve > 1e-12:
                    s = math.sqrt(ve * k / (k - 1))
                    z = (ly[t] - a - b * lx[t]) / s
                    if abs(z) >= entry:
                        sign = 1 if z > 0 else -1
                        out, j = None, t
                        for j in range(t + 1, min(n, t + max_hold + 1)):
                            zj = (ly[j] - a - b * lx[j]) / s
                            if sign * zj <= exit_:
                                out = "reverted"
                                break
                            if sign * zj >= stop:
                                out = "stopped"
                                break
                        if out is None:
                            if j - t >= max_hold:
                                out = "timed out"
                            else:
                                out = "open"
                        e0 = ly[t] - a - b * lx[t]
                        e1 = ly[j] - a - b * lx[j]
                        trades.append({"d": dates[t], "z": round(z, 2), "out": out, "days": j - t,
                                       "pnl": round(100 * sign * (e0 - e1) / (1 + abs(b)), 2), "exit": dates[j]})
                        busy_until = j
        t += 1
    return trades


def summarize(trades):
    done = [x for x in trades if x["out"] != "open"]
    if not done:
        return {"n": 0}
    rev = [x for x in done if x["out"] == "reverted"]
    return {"n": len(done), "reverted": len(rev), "rate": round(100 * len(rev) / len(done), 1),
            "avg_days": round(sum(x["days"] for x in rev) / len(rev), 1) if rev else None,
            "avg_pnl": round(sum(x["pnl"] for x in done) / len(done), 2), "first": min(x["d"] for x in done), "last": max(x["d"] for x in done)}


def years(all_trades):
    """all_trades: list of trades from every pair -> per-year rows with change on a year."""
    by = {}
    for x in all_trades:
        if x["out"] == "open":
            continue
        y = x["d"][:4]
        r = by.setdefault(y, {"year": y, "n": 0, "reverted": 0, "stopped": 0, "timed_out": 0, "pnl": 0.0, "days": 0})
        r["n"] += 1
        r["pnl"] += x["pnl"]
        if x["out"] == "reverted":
            r["reverted"] += 1
            r["days"] += x["days"]
        elif x["out"] == "stopped":
            r["stopped"] += 1
        else:
            r["timed_out"] += 1
    out, prev = [], None
    for y in sorted(by):
        r = by[y]
        row = {"year": y, "signals": r["n"], "reverted": r["reverted"], "stopped": r["stopped"], "timed_out": r["timed_out"],
               "rate": round(100 * r["reverted"] / r["n"], 1) if r["n"] else None,
               "avg_pnl": round(r["pnl"] / r["n"], 2) if r["n"] else None,
               "avg_days": round(r["days"] / r["reverted"], 1) if r["reverted"] else None}
        if prev:
            row["signals_yoy_pct"] = round(100 * (row["signals"] - prev["signals"]) / prev["signals"], 1) if prev["signals"] else None
            row["rate_yoy_pts"] = round(row["rate"] - prev["rate"], 1) if row["rate"] is not None and prev["rate"] is not None else None
        out.append(row)
        prev = row
    return out


def basket(series_list):
    """Equal-weight daily-rebalanced index from [[date, price], ...] lists; a member joins on its first day."""
    days = sorted({d for s in series_list for d, _ in s})
    maps = [dict(s) for s in series_list]
    lvl, out, prev = 100.0, [], {}
    for d in days:
        rets = []
        for i, m in enumerate(maps):
            p = m.get(d)
            if p and p > 0:
                if i in prev:
                    rets.append(p / prev[i] - 1)
                prev[i] = p
        if rets:
            lvl *= 1 + sum(rets) / len(rets)
        out.append([d, lvl])
    return out


def zpath(dates, ly, lx, m, step=5, keep=520):
    """Spread z on the live fit for the chart: daily for the last `keep` sessions, then every `step` sessions before."""
    if not m:
        return []
    a, b = m["alpha"], m["beta"]
    s = m["spread_sd_pct"] / 100
    n = len(dates)
    out = []
    for i in range(n):
        if i >= n - keep or i % step == 0:
            out.append([dates[i], round((ly[i] - a - b * lx[i]) / s, 2)])
    return out


def rolling_z(dates, ly, lx, roll=ROLL, step=5):
    """The walk-forward z (each day's own trailing fit): what a trader would have seen that day."""
    n = len(dates)
    out = []
    if n < roll + 2:
        return out
    sx = sy = sxx = sxy = syy = 0.0
    for i in range(roll):
        x, y = lx[i], ly[i]
        sx += x; sy += y; sxx += x * x; sxy += x * y; syy += y * y
    k = float(roll)
    for t in range(roll - 1, n):
        if t >= roll:
            xo, yo, x, y = lx[t - roll], ly[t - roll], lx[t], ly[t]
            sx += x - xo; sy += y - yo; sxx += x * x - xo * xo; sxy += x * y - xo * yo; syy += y * y - yo * yo
        if (n - 1 - t) % step:
            continue
        vx = sxx / k - (sx / k) ** 2
        if vx <= 1e-12:
            continue
        cxy = sxy / k - (sx / k) * (sy / k)
        b = cxy / vx
        a = sy / k - b * sx / k
        ve = (syy / k - (sy / k) ** 2) - 2 * b * cxy + b * b * vx
        if ve <= 1e-12:
            continue
        out.append([dates[t], round((ly[t] - a - b * lx[t]) / math.sqrt(ve * k / (k - 1)), 2)])
    return out


def merge_rows(old, new, tol=0.0005):
    """Top up a banked adjusted-price list. Returns (rows, needs_full) - needs_full when the overlap no longer matches
    (a dividend or split re-based the adjusted history, so the whole list has to be fetched again)."""
    if not old:
        return new, False
    od = dict(old)
    for d, p in new:
        q = od.get(d)
        if q and p and abs(p / q - 1) > tol:
            return old, True
    last = old[-1][0]
    return old + [r for r in new if r[0] > last], False


def parse_fmp_rows(data):
    rows = data if isinstance(data, list) else (data or {}).get("historical", []) if isinstance(data, dict) else []
    out = []
    for r in rows:
        if not isinstance(r, dict):
            continue
        d = str(r.get("date") or "")[:10]
        p = r.get("adjClose")
        if p is None:
            p = r.get("close", r.get("price"))
        try:
            p = float(p)
        except (TypeError, ValueError):
            continue
        if len(d) == 10 and p > 0:
            out.append([d, round(p, 6)])
    out.sort()
    return out

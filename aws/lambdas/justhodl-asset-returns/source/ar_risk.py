"""ar_risk - drawdowns, swings and risk against return from the daily closes (pure, no I/O).

Series are lists of (YYYY-MM-DD, close) sorted by date. A drawdown is the close against the highest close before it.
A decline is counted from a high to the lowest close before the next new high; it is listed when it reaches the
threshold (10% by default: a correction; 20%: a bear market by the usual convention).
"""
from __future__ import annotations

from datetime import date
import math


def _days(a, b):
    return (date.fromisoformat(b) - date.fromisoformat(a)).days


def underwater(series, since="1996-01-01"):
    """[(day, drawdown %)] for every close since `since`; the high counts the whole series before it."""
    out, peak = [], None
    for d, v in series:
        peak = v if peak is None or v > peak else peak
        if d >= since:
            out.append((d, round((v / peak - 1) * 100, 2)))
    return out


def weekly(points):
    """last point of each ISO week (keeps the weekly shape of a daily line, a fifth of the size)."""
    out, last_wk = [], None
    for d, v in points:
        wk = date.fromisoformat(d).isocalendar()[:2]
        if out and wk == last_wk:
            out[-1] = (d, v)
        else:
            out.append((d, v))
        last_wk = wk
    return out


def declines(series, threshold=10.0, since="1996-01-01"):
    """every decline of `threshold` % or more whose low came on or after `since` (the high counts the whole series).
    Each: high day, low day, depth %, days high to low, recovery day (first close back at the high) and days low to
    recovery; an open decline has recovered None."""
    out = []
    peak_d, peak_v = None, None
    trough_d, trough_v = None, None
    for d, v in series:
        if peak_v is None or v >= peak_v:
            if peak_v is not None and trough_v is not None and (trough_v / peak_v - 1) * 100 <= -threshold and trough_d >= since:
                out.append({"high": peak_d, "low": trough_d, "depth": round((trough_v / peak_v - 1) * 100, 1),
                            "down_days": _days(peak_d, trough_d), "recovered": d, "up_days": _days(trough_d, d)})
            peak_d, peak_v, trough_d, trough_v = d, v, None, None
            continue
        if trough_v is None or v < trough_v:
            trough_d, trough_v = d, v
    if peak_v is not None and trough_v is not None and (trough_v / peak_v - 1) * 100 <= -threshold and trough_d >= since:
        out.append({"high": peak_d, "low": trough_d, "depth": round((trough_v / peak_v - 1) * 100, 1),
                    "down_days": _days(peak_d, trough_d), "recovered": None, "up_days": None})
    return out


def summary(series, since="1996-01-01"):
    """the drawdown read of one asset: now, the high it is measured from, the worst since `since` and its dates."""
    if len(series) < 30:
        return None
    peak_d, peak_v = series[0]
    worst = (0.0, None, None, None)          # depth, high day, low day, recovered day
    cur_high = (peak_d, peak_v)
    for d, v in series:
        if v >= cur_high[1]:
            cur_high = (d, v)
        dd = (v / cur_high[1] - 1) * 100
        if d >= since and dd < worst[0]:
            worst = (dd, cur_high[0], d, None)
    if worst[1]:
        hv = dict(series)[worst[1]]
        rec = next((d for d, v in series if d > worst[2] and v >= hv), None)
        worst = (worst[0], worst[1], worst[2], rec)
    last_d, last_v = series[-1]
    return {"now": round((last_v / cur_high[1] - 1) * 100, 2), "high_day": cur_high[0], "days_from_high": _days(cur_high[0], last_d),
            "worst": round(worst[0], 1), "worst_high": worst[1], "worst_low": worst[2], "worst_recovered": worst[3],
            "worst_days_down": _days(worst[1], worst[2]) if worst[1] else None,
            "worst_days_back": _days(worst[2], worst[3]) if worst[3] else None}


def window_risk(series, years):
    """(annual return %, annual volatility %, worst drawdown % inside the window) over the last `years` years."""
    if len(series) < 30:
        return None
    end = date.fromisoformat(series[-1][0])
    try:
        start = end.replace(year=end.year - years).isoformat()
    except ValueError:
        start = end.replace(year=end.year - years, day=28).isoformat()
    win = [p for p in series if p[0] >= start]
    if len(win) < 40 or _days(series[0][0], start) < -7:
        return None
    yrs = _days(win[0][0], win[-1][0]) / 365.25
    if yrs <= 0.5:
        return None
    ret = (win[-1][1] / win[0][1]) ** (1 / yrs) - 1
    lr = [math.log(win[i][1] / win[i - 1][1]) for i in range(1, len(win))]
    m = sum(lr) / len(lr)
    per_year = len(lr) / yrs              # 252 for a stock, 365 for a coin that trades every day
    sd = math.sqrt(sum((x - m) ** 2 for x in lr) / (len(lr) - 1)) * math.sqrt(per_year) if len(lr) > 1 else None
    peak, worst = win[0][1], 0.0
    for _, v in win:
        peak = max(peak, v)
        worst = min(worst, v / peak - 1)
    vol = round(sd * 100, 1) if sd is not None else None
    return {"ret": round(ret * 100, 2), "vol": vol, "dd": round(worst * 100, 1),
            "ratio": round(ret * 100 / vol, 2) if vol else None}


def daily_moves(series, since="1996-01-01"):
    """[(day, % change)] of each close against the close before it, from `since`."""
    out = []
    for i in range(1, len(series)):
        if series[i][0] >= since:
            out.append((series[i][0], (series[i][1] / series[i - 1][1] - 1) * 100))
    return out


def move_profile(series, since="1996-01-01", step=0.25, cap=5.0):
    """how the daily moves are spread: a histogram (bins of `step` %, tails folded at ±cap), the last move and how
    unusual it is, and the count of 1% and 2% days in each calendar year."""
    mv = daily_moves(series, since)
    if len(mv) < 100:
        return None
    nb = int(round(2 * cap / step))
    bins = [0] * nb
    for _, x in mv:
        k = int(math.floor((max(-cap, min(cap - 1e-9, x)) + cap) / step))
        bins[k] += 1
    last_d, last = mv[-1]
    absx = sorted(abs(x) for _, x in mv)
    rank = sum(1 for a in absx if a <= abs(last)) / len(absx) * 100
    years = {}
    for d, x in mv:
        y = years.setdefault(d[:4], {"days": 0, "up1": 0, "dn1": 0, "up2": 0, "dn2": 0})
        y["days"] += 1
        if x >= 1:
            y["up1"] += 1
        if x <= -1:
            y["dn1"] += 1
        if x >= 2:
            y["up2"] += 1
        if x <= -2:
            y["dn2"] += 1
    sd = math.sqrt(sum(x * x for _, x in mv) / len(mv))
    return {"since": mv[0][0], "n": len(mv), "step": step, "cap": cap, "bins": bins, "last_day": last_d, "last": round(last, 2),
            "last_rank": round(rank, 1), "last_sigmas": round(last / sd, 2) if sd else None,
            "up_share": round(sum(1 for _, x in mv if x > 0) / len(mv) * 100, 1),
            "biggest_up": [[d, round(x, 2)] for d, x in sorted(mv, key=lambda p: -p[1])[:5]],
            "biggest_down": [[d, round(x, 2)] for d, x in sorted(mv, key=lambda p: p[1])[:5]],
            "years": [[y, v["days"], v["up1"], v["dn1"], v["up2"], v["dn2"]] for y, v in sorted(years.items())]}

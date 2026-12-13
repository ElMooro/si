"""im_core - pure arithmetic for index point movers (no I/O).

Cap-weighted index (S&P 500, Russell 2000): a member's points over a period = the index level at the start x its weight
at the start x its return. The weight at the start is backed out of the newest published weight: w_start is proportional
to w_now / (1 + r). Summed over members this gives the index's own change; the share it explains is reported, since
the fund's weights and the desk's prices are a day apart now and then.
Price-weighted index (Dow): a member's points = its price change / the divisor, and the divisor = sum of member prices /
the index level on the same close.
"""
from __future__ import annotations

PERIODS = [("1d", "1 day", 1, "d", "x1"), ("1w", "1 week", 5, "w", "x5"), ("1m", "1 month", 21, "m", "x21"),
           ("3m", "3 months", 63, "q", "x63"), ("6m", "6 months", 126, "h", "x126")]


def member_return(period, row, spy):
    """percent return of a member over the period (desk's excess return + SPY's), or None."""
    pid, _, _, hk, xk = next(p for p in PERIODS if p[0] == period)
    if pid == "1d":
        pc, c = row.get("pc"), row.get("c")
        if pc and c:
            return (c / pc - 1) * 100
    x, s = row.get(xk), (spy or {}).get(hk)
    if x is None or s is None:
        return None
    return x + s


def roll_weights(weights, rets):
    """weights (percent) carried along by returns (percent): w * (1 + r), renormalised to the same total."""
    tot = sum(weights.values())
    moved = {t: w * (1 + (rets.get(t) or 0.0) / 100) for t, w in weights.items()}
    m = sum(moved.values())
    return {t: v * tot / m for t, v in moved.items()} if m else dict(weights)


def cap_points(level_start, weights_now, rets):
    """{ticker: points} for a cap-weighted index; members without a return count as unchanged."""
    start = {t: w / (1 + (rets.get(t) or 0.0) / 100) for t, w in weights_now.items()}
    tot = sum(start.values())
    if not tot or not level_start:
        return {}, {}
    w0 = {t: v / tot for t, v in start.items()}
    pts = {t: level_start * w0[t] * (rets[t] / 100) for t in w0 if rets.get(t) is not None}
    return pts, w0


def price_points(prices_now, rets, level_now):
    """{ticker: points} and the divisor for a price-weighted index."""
    if not level_now or not prices_now:
        return {}, None
    div = sum(prices_now.values()) / level_now
    pts = {}
    for t, p in prices_now.items():
        r = rets.get(t)
        if r is None:
            continue
        start = p / (1 + r / 100)
        pts[t] = (p - start) / div
    return pts, div


def rollup(pts, rets, w0, groups):
    """[{group, pts, n, up, down, w}] summed points per group, biggest absolute first."""
    out = {}
    for t, p in pts.items():
        g = groups.get(t) or "Other"
        o = out.setdefault(g, {"group": g, "pts": 0.0, "n": 0, "up": 0, "down": 0, "w": 0.0})
        o["pts"] += p
        o["n"] += 1
        o["w"] += (w0.get(t) or 0.0) * 100
        if rets.get(t, 0) > 0:
            o["up"] += 1
        elif rets.get(t, 0) < 0:
            o["down"] += 1
    rows = list(out.values())
    for o in rows:
        o["pts"] = round(o["pts"], 2)
        o["w"] = round(o["w"], 2)
    return sorted(rows, key=lambda o: -abs(o["pts"]))

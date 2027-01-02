"""Options payoff maps for the risk versus reward meter (pure: no network, no AWS).

For one symbol and one listed expiry (about 45 days out) it prices nine plain structures from the real option quotes
(bid/ask midpoint; else the last trade; else the quote's own implied volatility through Black-Scholes, never a
no-market placeholder, and only volatilities that fit the stock's own recent swings), draws each
one's profit and loss at expiry and gives two sets of odds:
  history - every overlapping stretch of the same number of trading days since 1996 (the symbol's own real moves),
  market  - the option market's own lognormal at the at-the-money implied volatility (no drift).
Profit and loss is per share and as a percent of the money put up (stock price, net debit, or the strike for a
cash-secured put).
"""
import math

STRATS = [
    # key, name, view, legs (kind, qty, strike as a multiple of spot)
    ("stock", "Buy the stock", "up", [("S", 1, None)]),
    ("call", "Buy a call", "up", [("C", 1, 1.00)]),
    ("call_spread", "Call spread", "up", [("C", 1, 1.00), ("C", -1, 1.10)]),
    ("protect", "Stock plus a put", "up", [("S", 1, None), ("P", 1, 0.95)]),
    ("collar", "Collar", "up", [("S", 1, None), ("P", 1, 0.92), ("C", -1, 1.08)]),
    ("covered", "Covered call", "flat", [("S", 1, None), ("C", -1, 1.05)]),
    ("sell_put", "Sell a cash-secured put", "flat", [("P", -1, 0.95)]),
    ("put", "Buy a put", "down", [("P", 1, 1.00)]),
    ("put_spread", "Put spread", "down", [("P", 1, 1.00), ("P", -1, 0.90)]),
]
VIEW = {"up": "for a rise", "flat": "for a flat or slow market", "down": "for a fall or a hedge"}


def ncdf(x):
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def ninv(p):
    """Inverse normal (Acklam), good to about 1e-9."""
    a = [-3.969683028665376e+01, 2.209460984245205e+02, -2.759285104469687e+02, 1.383577518672690e+02,
         -3.066479806614716e+01, 2.506628277459239e+00]
    b = [-5.447609879822406e+01, 1.615858368580409e+02, -1.556989798598866e+02, 6.680131188771972e+01,
         -1.328068155288572e+01]
    c = [-7.784894002430293e-03, -3.223964580411365e-01, -2.400758277161838e+00, -2.549732539343734e+00,
         4.374664141464968e+00, 2.938163982698783e+00]
    d = [7.784695709041462e-03, 3.224671290700398e-01, 2.445134137142996e+00, 3.754408661907416e+00]
    if p < 0.02425:
        q = math.sqrt(-2 * math.log(p))
        return (((((c[0] * q + c[1]) * q + c[2]) * q + c[3]) * q + c[4]) * q + c[5]) / \
            ((((d[0] * q + d[1]) * q + d[2]) * q + d[3]) * q + 1)
    if p > 1 - 0.02425:
        return -ninv(1 - p)
    q = p - 0.5
    r = q * q
    return (((((a[0] * r + a[1]) * r + a[2]) * r + a[3]) * r + a[4]) * r + a[5]) * q / \
        (((((b[0] * r + b[1]) * r + b[2]) * r + b[3]) * r + b[4]) * r + 1)


def bs(S, K, T, r, v, call):
    if T <= 0 or v <= 0:
        return max(0.0, (S - K) if call else (K - S))
    d1 = (math.log(S / K) + (r + 0.5 * v * v) * T) / (v * math.sqrt(T))
    d2 = d1 - v * math.sqrt(T)
    if call:
        return S * ncdf(d1) - K * math.exp(-r * T) * ncdf(d2)
    return K * math.exp(-r * T) * ncdf(-d2) - S * ncdf(-d1)


def pick_expiry(exps, now_ts, target=45, lo=25, hi=80):
    """The listed expiry nearest `target` days out, inside lo..hi when there is one, else the nearest past 14 days."""
    days = [(e, (e - now_ts) / 86400.0) for e in exps]
    inside = [x for x in days if lo <= x[1] <= hi]
    pool = inside or [x for x in days if x[1] >= 14]
    if not pool:
        return None
    return min(pool, key=lambda x: abs(x[1] - target))[0]


def placeholder_iv(v, bid):
    """Yahoo fills a quote with no live market with a round power-of-two volatility (0.03125, 0.046875, 0.0625,
    0.125, 0.25, 0.5 ...) or 1e-5; with no bid that number says nothing about the option's price."""
    if bid > 0 or not v:
        return False
    if v < 0.0001:
        return True
    return abs(v * 128 - round(v * 128)) < 1e-3


def implied_vol(p, S, K, T, r, call):
    """Volatility that makes Black-Scholes give price p (bisection); None when p sits outside what any volatility
    between 0.5% and 500% gives (a stale trade below what the option is worth today, say)."""
    if not p or p <= 0 or T <= 0:
        return None
    lo, hi = 0.005, 5.0
    if p <= bs(S, K, T, r, lo, call) or p >= bs(S, K, T, r, hi, call):
        return None
    for _ in range(80):
        mid = 0.5 * (lo + hi)
        if bs(S, K, T, r, mid, call) < p:
            lo = mid
        else:
            hi = mid
    return 0.5 * (lo + hi)


def sane_iv(v, hv):
    """A volatility worth pricing with: 4% to 300% a year, and (when the stock's own recent volatility is known)
    between a third of it and five times it."""
    if not v or not (0.04 <= v <= 3.0):
        return False
    if hv and hv > 0 and not (hv / 3.0 <= v <= hv * 5.0):
        return False
    return True


def price(c, S, T, r, hv=None):
    """(price, how, spread) of one contract: midpoint of a live two-sided quote; else its last trade when that trade
    implies a sane volatility; else Black-Scholes at the quote's own implied volatility when that is a real number
    (not a no-market placeholder) and sane. Otherwise it cannot be priced."""
    bid, ask = c.get("bid") or 0.0, c.get("ask") or 0.0
    if bid > 0 and ask >= bid and (ask - bid) <= max(0.25, 0.6 * ask):
        mid = 0.5 * (bid + ask)
        if sane_iv(implied_vol(mid, S, c["K"], T, r, c["call"]), hv):
            return mid, "mid", ask - bid
    last = c.get("last") or 0.0
    if last > 0 and sane_iv(implied_vol(last, S, c["K"], T, r, c["call"]), hv):
        return last, "last", None
    v = c.get("yiv") or 0.0
    if not placeholder_iv(v, bid) and sane_iv(v, hv):
        return bs(S, c["K"], T, r, v, c["call"]), "model", None
    return None, None, None


def atm_iv(rows, S, T=None, r=0.0, hv=None):
    """At-the-money implied volatility: the median of what the four strikes nearest the price imply from their own
    prices (live midpoint or last trade); else the median of their quoted volatilities when those are real."""
    near = sorted(rows, key=lambda c: abs(c["K"] - S))[:8]
    got = []
    if T:
        for c in near:
            p, how, _ = price(c, S, T, r, hv)
            if p and how in ("mid", "last"):
                v = implied_vol(p, S, c["K"], T, r, c["call"])
                if sane_iv(v, hv):
                    got.append(v)
    if not got:
        got = [c["yiv"] for c in near if not placeholder_iv(c.get("yiv") or 0, c.get("bid") or 0)
               and sane_iv(c.get("yiv"), hv)]
    if not got:
        return None
    got = sorted(got[:4])      # rows came nearest strike first: the four nearest, not the four lowest
    n = len(got)
    return got[n // 2] if n % 2 else 0.5 * (got[n // 2 - 1] + got[n // 2])


def choose(rows, call, K_target, S, T, r, used=None, hv=None):
    """Listed strike closest to K_target that can be priced (and is not already a leg of the same kind)."""
    best = None
    for c in rows:
        if c["call"] != call or (used and c["K"] in used):
            continue
        p, how, spr = price(c, S, T, r, hv)
        if p is None or p <= 0:
            continue
        dist = abs(c["K"] - K_target)
        if best is None or dist < best[0]:
            best = (dist, c, p, how, spr)
    return best


def pnl_at(legs, S0, ST):
    v = 0.0
    for kind, qty, K, prem in legs:
        if kind == "S":
            v += qty * (ST - S0)
        elif kind == "C":
            v += qty * (max(0.0, ST - K) - prem)
        else:
            v += qty * (max(0.0, K - ST) - prem)
    return v


def build_strategy(spec, rows, S, T, r, hv=None):
    key, name, view, legs = spec
    out_legs, used, spread, model = [], {"C": set(), "P": set()}, 0.0, False
    for kind, qty, m in legs:
        if kind == "S":
            out_legs.append(("S", qty, None, 0.0))
            continue
        ch = choose(rows, kind == "C", S * m, S, T, r, used[kind], hv)
        if ch is None:
            return None
        _, c, p, how, spr = ch
        used[kind].add(c["K"])
        out_legs.append((kind, qty, c["K"], p))
        model = model or how != "mid"
        spread += abs(qty) * 0.5 * (spr or 0.0)
    # spreads must keep their shape (the short leg beyond the long leg)
    opt = [l for l in out_legs if l[0] != "S"]
    if key == "call_spread" and not (opt[1][2] > opt[0][2]):
        return None
    if key == "put_spread" and not (opt[1][2] < opt[0][2]):
        return None
    if key == "collar" and not (opt[0][2] < opt[1][2]):
        return None
    has_stock = any(l[0] == "S" for l in out_legs)
    net = sum(q * p for k, q, K, p in out_legs if k != "S")          # + = paid, - = received
    if has_stock:
        capital = S + net
    elif key == "sell_put":
        capital = opt[0][2]
    else:
        capital = net
    # a debit that is a sliver of the price means a quote went wrong: no map is better than a false one
    if capital <= 0 or (not has_stock and key != "sell_put" and capital < 0.002 * S):
        return None
    return {"key": key, "name": name, "view": view, "legs": out_legs, "net": net, "capital": capital,
            "spread_cost": spread, "model": model}


def shape(st, S):
    """Max gain (None when it keeps growing), max loss, break-even prices: from the payoff on a fine grid."""
    legs = st["legs"]
    grid = [S * (i / 400.0) for i in range(0, 1201)]          # 0 .. 3x spot
    vals = [pnl_at(legs, S, x) for x in grid]
    slope_hi = vals[-1] - vals[-2]
    mx = None if slope_hi > 1e-9 else max(vals)
    mn = min(vals)
    bes = []
    for i in range(1, len(grid)):
        a, b = vals[i - 1], vals[i]
        if (a < 0 <= b) or (a >= 0 > b):
            x = grid[i - 1] + (grid[i] - grid[i - 1]) * (0 - a) / ((b - a) or 1e-12)
            if not bes or abs(x - bes[-1]) > S * 0.002:
                bes.append(x)
    return mx, mn, bes[:2]


def odds(st, S, ends):
    """ends: list of end prices. Chance of profit, expected P&L (% of capital), 10th/50th/90th percentile P&L."""
    if not ends:
        return None
    cap = st["capital"]
    v = sorted(pnl_at(st["legs"], S, x) / cap * 100.0 for x in ends)
    n = len(v)
    wins = [x for x in v if x > 0]
    losses = [x for x in v if x <= 0]

    def q(p):
        return v[min(n - 1, max(0, int(p * (n - 1) + 0.5)))]
    aw = sum(wins) / len(wins) if wins else 0.0
    al = -sum(losses) / len(losses) if losses else 0.0
    return {"pop": len(wins) / n, "ev": sum(v) / n, "p10": q(0.10), "p50": q(0.50), "p90": q(0.90),
            "avg_win": aw, "avg_loss": al, "big_loss": sum(1 for x in v if x <= -50) / n}


def history_ends(lr, S, days, since_index=0, scale=100000.0):
    """End prices from every overlapping run of `days` real daily log returns since the start of the record."""
    if days < 1 or len(lr) - since_index < days + 250:
        return []
    out = []
    c = 0.0
    xs = [x / scale for x in lr[since_index:]]
    for i in range(len(xs)):
        c += xs[i]
        if i >= days:
            c -= xs[i - days]
        if i >= days - 1:
            out.append(S * math.exp(c))
    return out


def market_ends(S, iv, T, n=400):
    if not iv or T <= 0:
        return []
    s = iv * math.sqrt(T)
    mu = -0.5 * s * s
    return [S * math.exp(mu + s * ninv((i + 0.5) / n)) for i in range(n)]


def curve(st, S, lo=0.6, hi=1.4, n=41):
    pts = []
    for i in range(n):
        x = S * (lo + (hi - lo) * i / (n - 1))
        pts.append([round(x / S, 4), round(pnl_at(st["legs"], S, x) / st["capital"] * 100.0, 2)])
    return pts


def histogram(ends, S, lo=0.6, hi=1.4, n=40):
    if not ends:
        return []
    h = [0] * n
    w = (hi - lo) / n
    for x in ends:
        k = int((x / S - lo) / w)
        if 0 <= k < n:
            h[k] += 1
    tot = float(len(ends))
    return [round(c / tot, 4) for c in h]


def recent_vol(lr, per_year=252, days=63, scale=100000.0):
    """The stock's own volatility over its last quarter, yearly (None with too little history)."""
    xs = [x / scale for x in lr[-days:]]
    if len(xs) < 20:
        return None
    m = sum(xs) / len(xs)
    var = sum((x - m) ** 2 for x in xs) / (len(xs) - 1)
    return math.sqrt(var * per_year) or None


def payoff_map(sym, chain, lr, now_ts, r, trading_days_per_year=252):
    """chain: {"spot", "expiries": [(expiry_ts, [contract dicts K/call/bid/ask/yiv])]}. Returns the map or None."""
    S = chain.get("spot")
    exps = [e for e, rows in chain.get("expiries") or [] if rows]
    if not S or S <= 0 or not exps:
        return None
    e = pick_expiry(exps, now_ts)
    if e is None:
        return None
    rows = next(rows for ee, rows in chain["expiries"] if ee == e)
    cal_days = (e - now_ts) / 86400.0
    T = max(1.0, cal_days) / 365.0
    tdays = max(1, int(round(cal_days * trading_days_per_year / 365.0)))
    hv = recent_vol(lr or [], trading_days_per_year)
    iv = atm_iv(rows, S, T, r, hv)
    hist = history_ends(lr or [], S, tdays)
    mkt = market_ends(S, iv, T)
    strats = []
    for spec in STRATS:
        st = build_strategy(spec, rows, S, T, r, hv)
        if not st:
            continue
        mx, mn, bes = shape(st, S)
        cap = st["capital"]
        oh = odds(st, S, hist)
        om = odds(st, S, mkt)
        rr = (mx / -mn) if (mx is not None and mn < 0) else None
        strats.append({
            "key": st["key"], "name": st["name"], "view": st["view"],
            "legs": [{"k": k, "q": q, "K": K, "p": round(p, 4)} for k, q, K, p in st["legs"]],
            "net": round(st["net"], 4), "capital": round(cap, 4),
            "max_gain": None if mx is None else round(mx / cap * 100.0, 2),
            "max_loss": round(mn / cap * 100.0, 2),
            "rr": None if rr is None else round(rr, 3),
            "be": [round(b, 4) for b in bes], "spread_cost": round(st["spread_cost"] / cap * 100.0, 3),
            "model": st["model"],
            "hist": {k: round(v, 4) for k, v in oh.items()} if oh else None,
            "mkt": {k: round(v, 4) for k, v in om.items()} if om else None,
            "curve": curve(st, S)})
    if not strats:
        return None
    return {"s": sym, "spot": round(S, 4), "expiry": e, "cal_days": round(cal_days, 1), "trading_days": tdays,
            "iv": None if iv is None else round(iv, 4), "hv": None if hv is None else round(hv, 4), "rate": round(r, 5), "hist_n": len(hist),
            "views": VIEW, "strategies": strats, "hist_hist": histogram(hist, S), "mkt_hist": histogram(mkt, S),
            "grid": [0.6, 1.4, 40]}

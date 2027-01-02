"""Pure build for justhodl-gamma-vol: dealer gamma, vanna and charm from option chains, the volatility surface, skew
and term structure, and the long volatility record from Cboe's index files.

No network, no AWS, no clock reads: the handler passes everything in. All exposure numbers are model estimates under
the common convention that dealers are long the calls and short the puts the public holds; nobody publishes dealers'
real books.
"""
import math
import statistics
from datetime import date, datetime, timedelta, timezone

SQRT2PI = math.sqrt(2.0 * math.pi)
YEAR_S = 365.0 * 86400.0
CLOSE_UTC_H = 21                  # US options stop at 4 pm New York; 21:00 UTC in winter, 20:00 in summer
MIN_T = 15 * 60 / YEAR_S          # a quarter hour: keeps same-day options finite
MONEYNESS = [0.80, 0.85, 0.90, 0.95, 0.975, 1.0, 1.025, 1.05, 1.10, 1.15, 1.20]
TENORS = [7, 14, 30, 60, 90, 180, 365]
DELTAS = [("10P", -0.10), ("25P", -0.25), ("ATM", None), ("25C", 0.25), ("10C", 0.10)]


# ---------------------------------------------------------------- Black-Scholes with a dividend / carry yield
def npdf(x):
    return math.exp(-0.5 * x * x) / SQRT2PI


def ncdf(x):
    return 0.5 * math.erfc(-x / math.sqrt(2.0))


def d1d2(S, K, T, r, q, v):
    sq = v * math.sqrt(T)
    d1 = (math.log(S / K) + (r - q + 0.5 * v * v) * T) / sq
    return d1, d1 - sq


def price(S, K, T, r, q, v, call):
    if T <= 0 or v <= 0:
        return max(0.0, (S - K) if call else (K - S))
    d1, d2 = d1d2(S, K, T, r, q, v)
    if call:
        return S * math.exp(-q * T) * ncdf(d1) - K * math.exp(-r * T) * ncdf(d2)
    return K * math.exp(-r * T) * ncdf(-d2) - S * math.exp(-q * T) * ncdf(-d1)


def implied(px, S, K, T, r, q, call):
    """Implied vol by bisection; None when the price sits outside what any vol can give."""
    if not (px and px > 0 and S > 0 and K > 0 and T > 0):
        return None
    lo, hi = 0.005, 6.0
    if px <= price(S, K, T, r, q, lo, call) or px >= price(S, K, T, r, q, hi, call):
        return None
    for _ in range(70):
        mid = 0.5 * (lo + hi)
        if price(S, K, T, r, q, mid, call) > px:
            hi = mid
        else:
            lo = mid
        if hi - lo < 1e-5:
            break
    return 0.5 * (lo + hi)


def greeks(S, K, T, r, q, v, call):
    """delta, gamma, vanna (d delta / d vol, per 1.00 of vol), charm (change in delta per calendar year passing)."""
    T = max(T, MIN_T)
    sqT = math.sqrt(T)
    d1, d2 = d1d2(S, K, T, r, q, v)
    eq = math.exp(-q * T)
    pd = npdf(d1)
    gamma = eq * pd / (S * v * sqT)
    vanna = -eq * pd * d2 / v
    core = eq * pd * (2 * (r - q) * T - d2 * v * sqT) / (2 * T * v * sqT)
    if call:
        delta = eq * ncdf(d1)
        charm = q * eq * ncdf(d1) - core
    else:
        delta = -eq * ncdf(-d1)
        charm = -q * eq * ncdf(-d1) - core
    return delta, gamma, vanna, charm


# ---------------------------------------------------------------- chains
def years_to(exp_ts, now_ts, close_h=CLOSE_UTC_H):
    """Yahoo stamps an expiry at midnight UTC of the expiry day; options stop at the close that day."""
    return max((exp_ts + close_h * 3600 - now_ts) / YEAR_S, MIN_T)


def pick_expiries(exps, now_ts, near_days=45, far_days=400):
    """Every expiry inside near_days, then only the third-Friday monthlies out to far_days."""
    out = []
    for e in sorted(set(int(x) for x in exps)):
        days = (e - now_ts) / 86400.0
        if days < -0.5 or days > far_days:
            continue
        d = datetime.fromtimestamp(e, tz=timezone.utc).date()
        third_friday = d.weekday() == 4 and 15 <= d.day <= 21
        if days <= near_days or third_friday:
            out.append(e)
    return out


def yahoo_contracts(block, kind):
    """Rows of one Yahoo options block -> plain dicts."""
    out = []
    for o in block or []:
        k = o.get("strike")
        if not k:
            continue
        out.append({"K": float(k), "call": kind == "C", "oi": float(o.get("openInterest") or 0),
                    "bid": float(o.get("bid") or 0), "ask": float(o.get("ask") or 0),
                    "last": float(o.get("lastPrice") or 0), "yiv": float(o.get("impliedVolatility") or 0),
                    "vol": float(o.get("volume") or 0)})
    return out


def parity_q(S, r, expiries):
    """Implied dividend / carry yield from put-call parity, median over strikes near spot on 20-120 day expiries.
    expiries: [(T, [contracts])]. Clamped to a sane range; 0 when nothing usable."""
    qs = []
    for T, rows in expiries:
        if not (20 / 365.0 <= T <= 120 / 365.0):
            continue
        calls = {c["K"]: c for c in rows if c["call"] and c["bid"] > 0 and c["ask"] >= c["bid"]}
        puts = {c["K"]: c for c in rows if not c["call"] and c["bid"] > 0 and c["ask"] >= c["bid"]}
        for K in sorted(set(calls) & set(puts), key=lambda k: abs(k - S))[:6]:
            if abs(K / S - 1) > 0.06:
                continue
            cm = 0.5 * (calls[K]["bid"] + calls[K]["ask"])
            pm = 0.5 * (puts[K]["bid"] + puts[K]["ask"])
            F = K + math.exp(r * T) * (cm - pm)
            if F > 0:
                qs.append(r - math.log(F / S) / T)
    if len(qs) < 3:
        return 0.0
    return max(-0.05, min(0.12, statistics.median(qs)))


def smile_points(S, T, r, q, rows):
    """Out-of-the-money quotes -> [(k = ln(K/F), iv)]. Mid price first; the quote's own vol only when there is a bid
    (Yahoo fills unquoted strikes with placeholder vols such as 0.5 or 0.75)."""
    F = S * math.exp((r - q) * T)
    pts = []
    for c in rows:
        K = c["K"]
        if c["call"] != (K >= F):
            continue
        if abs(math.log(K / F)) > 0.7:
            continue
        iv = None
        if c["bid"] > 0 and c["ask"] >= c["bid"]:
            iv = implied(0.5 * (c["bid"] + c["ask"]), S, K, T, r, q, c["call"])
            if iv is None and 0.02 < c["yiv"] < 4:
                iv = c["yiv"]
        elif c.get("mark") and 0.02 < c["yiv"] < 4:
            iv = c["yiv"]
        elif c.get("last", 0) > 0 and c["oi"] > 0:
            # Outside the session Yahoo zeroes stock option bids; the last trade still prices the strike.
            iv = implied(c["last"], S, K, T, r, q, c["call"])
        if iv and 0.02 < iv < 4:
            pts.append((math.log(K / F), iv))
    pts.sort()
    if len(pts) >= 5:                  # 3-point median filter: one bad quote does not bend the smile
        sm = [pts[0]]
        for i in range(1, len(pts) - 1):
            sm.append((pts[i][0], sorted((pts[i - 1][1], pts[i][1], pts[i + 1][1]))[1]))
        sm.append(pts[-1])
        pts = sm
    return pts


def interp(xs, ys, x):
    if not xs:
        return None
    if x <= xs[0]:
        return ys[0]
    if x >= xs[-1]:
        return ys[-1]
    lo, hi = 0, len(xs) - 1
    while hi - lo > 1:
        m = (lo + hi) // 2
        if xs[m] <= x:
            lo = m
        else:
            hi = m
    w = (x - xs[lo]) / (xs[hi] - xs[lo]) if xs[hi] != xs[lo] else 0.0
    return ys[lo] + w * (ys[hi] - ys[lo])


class Surface:
    """Smiles by expiry; between expiries total variance is interpolated in time at the same log-moneyness."""

    def __init__(self, smiles):
        self.sm = sorted((T, [p[0] for p in pts], [p[1] for p in pts]) for T, pts in smiles if len(pts) >= 4)

    def ok(self):
        return bool(self.sm)

    def iv(self, k, T):
        sm = self.sm
        if not sm:
            return None
        if T <= sm[0][0]:
            return interp(sm[0][1], sm[0][2], k)
        if T >= sm[-1][0]:
            return interp(sm[-1][1], sm[-1][2], k)
        for i in range(len(sm) - 1):
            T0, T1 = sm[i][0], sm[i + 1][0]
            if T0 <= T <= T1:
                v0, v1 = interp(sm[i][1], sm[i][2], k), interp(sm[i + 1][1], sm[i + 1][2], k)
                w0, w1 = v0 * v0 * T0, v1 * v1 * T1
                w = w0 + (w1 - w0) * (T - T0) / (T1 - T0)
                return math.sqrt(max(w, 1e-8) / T)
        return None


# ---------------------------------------------------------------- dealer exposures
def contracts_with_iv(S, r, q, chain, surf):
    """chain: [(T, exp_ts, rows)] -> flat [(K, T, iv, oi, call, exp_ts)] with open interest."""
    out = []
    for T, e, rows in chain:
        F = S * math.exp((r - q) * T)
        for c in rows:
            if c["oi"] <= 0 or abs(c["K"] / S - 1) > 0.5:
                continue
            iv = surf.iv(math.log(c["K"] / F), T) if surf.ok() else None
            if not iv:
                iv = c["yiv"] if 0.02 < c["yiv"] < 4 and (c["bid"] > 0 or c.get("mark") or c.get("last", 0) > 0) else None
            if not iv:
                continue
            out.append((c["K"], T, iv, c["oi"], c["call"], e))
    return out


def net_gex_at(x, r, q, cons, mult):
    """Dealer gamma in dollars per 1% move with spot at x (sticky-strike vols)."""
    tot = 0.0
    for K, T, iv, oi, call, _e in cons:
        sq = iv * math.sqrt(T)
        d1 = (math.log(x / K) + (r - q + 0.5 * iv * iv) * T) / sq
        g = math.exp(-q * T) * npdf(d1) / (x * sq)
        tot += (oi if call else -oi) * g
    return tot * mult * x * x * 0.01


def walls(near, S):
    """near: {K: [call gex, put gex, ...]}. Call wall = largest call gamma at or above spot, put wall = largest put gamma
    at or below spot (the usual reading; one round strike often holds both books, and without the side rule the two
    walls land on the same number). Falls back to the whole window when a side is empty."""
    above = {K: v for K, v in near.items() if K >= S and v[0] > 0}
    below = {K: v for K, v in near.items() if K <= S and v[1] < 0}
    cw = max(above, key=lambda K: above[K][0]) if above else (max(near, key=lambda K: near[K][0]) if near else None)
    pw = min(below, key=lambda K: below[K][1]) if below else (min(near, key=lambda K: near[K][1]) if near else None)
    return cw, pw


def exposures(S, r, q, cons, mult, grid_pct, now_ts):
    """Totals, by-strike and by-expiry dealer exposures, the spot profile and the levels."""
    call_g = put_g = vanna = charm = 0.0
    strikes, exps = {}, {}
    for K, T, iv, oi, call, e in cons:
        _dl, g, va, ch = greeks(S, K, T, r, q, iv, call)
        sgn = oi if call else -oi
        gx = sgn * g * mult * S * S * 0.01
        if call:
            call_g += gx
        else:
            put_g += gx
        vanna += sgn * va * mult * S * 0.01
        charm += sgn * ch / 365.0 * mult * S
        st = strikes.setdefault(K, [0.0, 0.0, 0.0, 0.0])     # call gex, put gex, call oi, put oi
        if call:
            st[0] += gx
            st[2] += oi
        else:
            st[1] += gx
            st[3] += oi
        ex = exps.setdefault(e, [0.0, 0.0, 0.0])               # net gex, call oi, put oi
        ex[0] += gx
        ex[1 if call else 2] += oi
    net = call_g + put_g
    n = 81
    grid = [S * (1 - grid_pct + 2 * grid_pct * i / (n - 1)) for i in range(n)]
    prof = [net_gex_at(x, r, q, cons, mult) for x in grid]
    flip = None
    best = None
    for i in range(n - 1):
        a, b = prof[i], prof[i + 1]
        if a == 0 or (a < 0) != (b < 0):
            x = grid[i] + (grid[i + 1] - grid[i]) * (a / (a - b) if a != b else 0)
            if best is None or abs(x - S) < abs(best - S):
                best = x
    flip = best
    near = {K: v for K, v in strikes.items() if abs(K / S - 1) <= grid_pct * 1.6}
    call_wall, put_wall = walls(near, S)
    top = sorted(near, key=lambda K: -abs(near[K][0] + near[K][1]))[:6]
    near_exp = sorted(exps)[:1]
    day_share = None
    if net:
        wk = sum(v[0] for e, v in exps.items() if (e + CLOSE_UTC_H * 3600 - now_ts) <= 7 * 86400)
        d0 = sum(v[0] for e, v in exps.items() if (e + CLOSE_UTC_H * 3600 - now_ts) <= 1 * 86400)
        tot_abs = sum(abs(v[0]) for v in exps.values()) or 1.0
        day_share = {"next_day": d0 / tot_abs, "next_week": wk / tot_abs}
    return {
        "net": net, "call": call_g, "put": put_g, "vanna": vanna, "charm": charm,
        "flip": flip, "call_wall": call_wall, "put_wall": put_wall, "top_strikes": sorted(top),
        "profile": [[round(x, 2), round(p)] for x, p in zip(grid, prof)],
        "by_strike": [[K, round(v[0]), round(v[1]), int(v[2]), int(v[3])] for K, v in sorted(near.items())],
        "by_expiry": [[e, round(v[0]), int(v[1]), int(v[2])] for e, v in sorted(exps.items())],
        "expiring": day_share, "near_expiry": near_exp[0] if near_exp else None,
    }


def max_pain(rows):
    ks = sorted(set(c["K"] for c in rows))
    if not ks:
        return None
    best, bp = None, None
    for P in ks:
        pay = 0.0
        for c in rows:
            if c["oi"] <= 0:
                continue
            pay += c["oi"] * (max(0.0, P - c["K"]) if c["call"] else max(0.0, c["K"] - P))
        if bp is None or pay < bp:
            best, bp = P, pay
    return best


def realised(closes, n):
    if len(closes) < n + 1:
        return None
    rets = [math.log(closes[i] / closes[i - 1]) for i in range(len(closes) - n, len(closes)) if closes[i - 1] > 0]
    if len(rets) < n * 0.8:
        return None
    return statistics.pstdev(rets) * math.sqrt(252)


def restate_rv21(series, closes_by_day, col=9):
    """Set the stored realised vol of index rows again from the dated closes. Runs come before the close, so a row holds
    the 21 sessions up to the day before it. A row the closes don't reach keeps what it has. Returns rows changed."""
    n = 0
    for row in series:
        if len(row) <= col or not closes_by_day or closes_by_day[-1][0] < row[0]:
            continue
        v = realised([c for d, c in closes_by_day if d < row[0]][-30:], 21)
        if v and row[col] != round(v * 100, 2):
            row[col] = round(v * 100, 2)
            n += 1
    return n


def delta_strike_k(surf, T, r, q, target):
    """Log-moneyness k (vs forward) whose delta equals target (call delta > 0, put delta < 0)."""
    best, bd = None, None
    k = -0.9
    while k <= 0.9:
        v = surf.iv(k, T)
        if v:
            sq = v * math.sqrt(T)
            d1 = (-k + 0.5 * v * v * T) / sq
            eq = math.exp(-q * T)
            dl = eq * ncdf(d1) if target > 0 else -eq * ncdf(-d1)
            if bd is None or abs(dl - target) < bd:
                best, bd = k, abs(dl - target)
        k += 0.005
    return best


def vol_surface(surf, r, q, max_T):
    """Grid of vols by tenor x moneyness (strike / forward), delta points, ATM term structure and skew numbers."""
    if not surf.ok():
        return None
    tenors = [d for d in TENORS if d / 365.0 <= max_T * 1.02] or [TENORS[0]]
    grid, deltas = [], []
    for d in tenors:
        T = d / 365.0
        grid.append([round(surf.iv(math.log(m), T) * 100, 2) for m in MONEYNESS])
        row = {}
        for name, tgt in DELTAS:
            if tgt is None:
                row[name] = round(surf.iv(0.0, T) * 100, 2)
            else:
                k = delta_strike_k(surf, T, r, q, tgt)
                row[name] = round(surf.iv(k, T) * 100, 2) if k is not None else None
        deltas.append(row)
    term = [[d, round(surf.iv(0.0, d / 365.0) * 100, 2)] for d in tenors]

    def at(d):
        for i, t in enumerate(tenors):
            if t == d:
                return i
        return None
    i30 = at(30) if at(30) is not None else 0
    dl = deltas[i30]
    out = {"tenors": tenors, "moneyness": MONEYNESS, "grid": grid, "deltas": deltas, "term": term,
           "atm30": dl.get("ATM"),
           "rr25": round(dl["25C"] - dl["25P"], 2) if dl.get("25C") and dl.get("25P") else None,
           "bf25": round(0.5 * (dl["25C"] + dl["25P"]) - dl["ATM"], 2) if dl.get("25C") and dl.get("25P") and dl.get("ATM") else None,
           "skew90_110": round(grid[i30][MONEYNESS.index(0.90)] - grid[i30][MONEYNESS.index(1.10)], 2)}
    i90 = at(90)
    out["term_90_30"] = round(term[i90][1] - term[i30][1], 2) if i90 is not None else None
    i7 = at(7)
    out["term_7_30"] = round(term[i7][1] - term[i30][1], 2) if i7 is not None else None
    return out


def regime(net, S, flip):
    if net is None:
        return None
    if net > 0:
        return "POSITIVE"
    return "NEGATIVE"


def says(name, u):
    """One plain sentence on what dealers' hedging means for this market. Estimates, said as estimates."""
    g = u.get("gex") or {}
    net = g.get("net")
    if net is None:
        return None
    S = u.get("spot")
    flip = g.get("flip")
    amt = abs(net) / 1e9
    unit = "$%.2fbn" % amt if amt >= 0.1 else "$%.0fM" % (abs(net) / 1e6)
    if net > 0:
        s = "Dealers look long gamma: if %s falls 1%% they would buy about %s and sell about as much into a 1%% rise, which tends to calm moves." % (name, unit)
    else:
        s = "Dealers look short gamma: if %s falls 1%% they would sell about %s and buy into rises, which tends to make moves bigger." % (name, unit)
    if flip and S:
        s += " The flip sits at %s (%+.1f%% from here)." % (fmt_px(flip), (flip / S - 1) * 100)
    lq = u.get("live_quotes_pct")
    if lq is not None and lq < 50:
        s += " Read while the market was shut, so strikes are priced from their last trades."
    return s


def fmt_px(x):
    return ("%.0f" % x) if x >= 1000 else ("%.2f" % x)


# ---------------------------------------------------------------- the long record from Cboe's index files
def parse_cboe_csv(text):
    """Cboe daily_prices CSV (DATE,OPEN,HIGH,LOW,CLOSE or DATE,<NAME>) -> [(iso, close)] oldest first. Weekend rows are
    dropped: no market trades then, and the S&P 500 file repeats a Friday close under Sunday 2026-12-06, which adds a
    zero return and pushes a real one out of every 21-day window that holds it."""
    rows = [r.strip() for r in text.splitlines() if r.strip()]
    if not rows:
        return []
    head = [h.strip().upper() for h in rows[0].split(",")]
    ci = head.index("CLOSE") if "CLOSE" in head else len(head) - 1
    out = []
    for r in rows[1:]:
        p = r.split(",")
        try:
            d = datetime.strptime(p[0].strip(), "%m/%d/%Y").date()
            v = float(p[ci])
        except (ValueError, IndexError):
            continue
        if v > 0 and d.weekday() < 5:
            out.append((d.isoformat(), v))
    out.sort()
    dd = {}
    for d, v in out:
        dd[d] = v
    return sorted(dd.items())


def parse_vx_settlements(text):
    """Cboe futures settlement CSV -> monthly VX contracts [(expiry iso, symbol, price)], nearest first."""
    out = []
    for line in text.splitlines()[1:]:
        p = [x.strip() for x in line.split(",")]
        if len(p) < 4 or p[0] != "VX":
            continue
        sym = p[1]
        if not sym.startswith("VX/"):
            continue                   # weeklies are VX01/.. style
        try:
            exp = datetime.strptime(p[2], "%Y-%m-%d").date().isoformat()
            px = float(p[3])
        except ValueError:
            continue
        if px > 0:
            out.append((exp, sym, px))
    out.sort()
    return out


def pct_rank(vals, x):
    if not vals or x is None:
        return None
    below = sum(1 for v in vals if v < x)
    eq = sum(1 for v in vals if v == x)
    return round(100.0 * (below + 0.5 * eq) / len(vals), 1)


def daily_record(ser, spx):
    """Join the Cboe series on the S&P 500's dates. ser: {name: [(iso, v)]}; spx: [(iso, close)].
    Adds trailing and forward 21-day realised vol of the S&P 500 (annualised, %)."""
    dates = [d for d, _ in spx]
    closes = [c for _, c in spx]
    lr = [None] + [math.log(closes[i] / closes[i - 1]) for i in range(1, len(closes))]
    rv_tr, rv_fw = [None] * len(dates), [None] * len(dates)
    for i in range(len(dates)):
        if i >= 21:
            w = lr[i - 20:i + 1]
            rv_tr[i] = statistics.pstdev(w) * math.sqrt(252) * 100
        if i + 21 < len(dates):
            w = lr[i + 1:i + 22]
            rv_fw[i] = statistics.pstdev(w) * math.sqrt(252) * 100
    maps = {k: dict(v) for k, v in ser.items()}
    rows = []
    for i, d in enumerate(dates):
        row = {"d": d, "spx": closes[i], "rv": rv_tr[i], "rvf": rv_fw[i]}
        for k, m in maps.items():
            row[k] = m.get(d)
        rows.append(row)
    return rows


def weekly(rows, keys, start="1990-01-01"):
    """Last row of each ISO week from start, keys only, rounded."""
    out, seen = [], {}
    for r in rows:
        if r["d"] < start:
            continue
        y, w, _ = date.fromisoformat(r["d"]).isocalendar()
        seen[(y, w)] = r
    for _, r in sorted(seen.items()):
        out.append([r["d"]] + [None if r.get(k) is None else round(r[k], 2) for k in keys])
    return out


def monthly_vrp(rows, start="1990-01-01"):
    """Month by month: VIX at the prior month's last close minus the S&P 500's realised vol during the month = the
    variance risk premium option sellers actually earned (vol points). Also average VIX and realised."""
    by = {}
    for r in rows:
        if r["d"] < start[:8] + "01":
            continue
        by.setdefault(r["d"][:7], []).append(r)
    months = sorted(by)
    out = []
    prev_vix = None
    prev_close = None
    for m in months:
        rs = by[m]
        closes = [x["spx"] for x in rs]
        rets = []
        if prev_close:
            rets.append(math.log(closes[0] / prev_close))
        rets += [math.log(closes[i] / closes[i - 1]) for i in range(1, len(closes))]
        rv = statistics.pstdev(rets) * math.sqrt(252) * 100 if len(rets) >= 5 else None
        vixs = [x["vix"] for x in rs if x.get("vix")]
        avg = sum(vixs) / len(vixs) if vixs else None
        earned = (prev_vix - rv) if (prev_vix is not None and rv is not None) else None
        out.append({"m": m, "vix": round(avg, 2) if avg else None, "rv": round(rv, 2) if rv else None,
                    "vrp": round(earned, 2) if earned is not None else None,
                    "ret": round((closes[-1] / prev_close - 1) * 100, 2) if prev_close else None})
        last_vix = [x["vix"] for x in rs if x.get("vix")]
        prev_vix = last_vix[-1] if last_vix else prev_vix
        prev_close = closes[-1]
    return out


def year_grid(months, key):
    """{year: {"m": [12 values], "y": year value}} for a heat map; year value = average of the months."""
    g = {}
    for r in months:
        y, mo = int(r["m"][:4]), int(r["m"][5:7])
        g.setdefault(y, [None] * 12)[mo - 1] = r.get(key)
    out = []
    for y in sorted(g, reverse=True):
        vals = [v for v in g[y] if v is not None]
        out.append({"y": y, "m": g[y], "avg": round(sum(vals) / len(vals), 2) if vals else None})
    return out


def forward_tests(rows):
    """What came after: S&P 500 return and realised vol over the next 21 trading days by VIX decile (since 1990) and in
    backwardation (VIX at or above VIX3M) versus contango (since VIX3M began). Overlapping windows; in-sample."""
    idx = {r["d"]: i for i, r in enumerate(rows)}
    fw = []
    for i, r in enumerate(rows):
        if i + 21 < len(rows):
            fw.append((i, rows[i + 21]["spx"] / r["spx"] - 1, r.get("rvf")))
    vix_rows = [(rows[i]["vix"], f, rv) for i, f, rv in fw if rows[i].get("vix")]
    deciles = []
    if vix_rows:
        vs = sorted(v for v, _, _ in vix_rows)
        cuts = [vs[int(len(vs) * k / 10)] for k in range(1, 10)]
        bins = [[] for _ in range(10)]
        for v, f, rv in vix_rows:
            b = sum(1 for c in cuts if v >= c)
            bins[b].append((v, f, rv))
        for b, xs in enumerate(bins):
            if not xs:
                continue
            rvs = [x[2] for x in xs if x[2] is not None]
            deciles.append({"decile": b + 1, "lo": round(min(x[0] for x in xs), 1), "hi": round(max(x[0] for x in xs), 1),
                            "n": len(xs), "ret": round(100 * sum(x[1] for x in xs) / len(xs), 2),
                            "up": round(100 * sum(1 for x in xs if x[1] > 0) / len(xs), 1),
                            "rvf": round(sum(rvs) / len(rvs), 1) if rvs else None})
    back, cont = [], []
    for i, f, rv in fw:
        r = rows[i]
        if r.get("vix") and r.get("vix3m"):
            (back if r["vix"] >= r["vix3m"] else cont).append((f, rv))

    def summ(xs):
        if not xs:
            return None
        rvs = [x[1] for x in xs if x[1] is not None]
        return {"n": len(xs), "ret": round(100 * sum(x[0] for x in xs) / len(xs), 2),
                "up": round(100 * sum(1 for x in xs if x[0] > 0) / len(xs), 1),
                "rvf": round(sum(rvs) / len(rvs), 1) if rvs else None}
    return {"deciles": deciles, "backwardation": summ(back), "contango": summ(cont)}


def ago(series, iso, days):
    """Value on or before iso minus days."""
    tgt = (date.fromisoformat(iso) - timedelta(days=days)).isoformat()
    best = None
    for d, v in series:
        if d <= tgt:
            best = v
        else:
            break
    return best


def index_row(name, sym, series, start=None):
    """One volatility index: level, changes, year-over-year change and rank in its own record."""
    if not series:
        return None
    d, v = series[-1]
    vals = [x for _, x in series]
    yr = ago(series, d, 365)
    return {"name": name, "sym": sym, "date": d, "last": round(v, 2),
            "d1": round(v - series[-2][1], 2) if len(series) > 1 else None,
            "m1": round(v - ago(series, d, 30), 2) if ago(series, d, 30) else None,
            "yoy": round(v - yr, 2) if yr else None,
            "yoy_pct": round((v / yr - 1) * 100, 1) if yr else None,
            "pct": pct_rank(vals, v), "pct_5y": pct_rank([x for dd, x in series if dd >= ago_iso(d, 5 * 365)], v),
            "since": series[0][0][:4], "lo": round(min(vals), 2), "hi": round(max(vals), 2)}


def ago_iso(iso, days):
    return (date.fromisoformat(iso) - timedelta(days=days)).isoformat()

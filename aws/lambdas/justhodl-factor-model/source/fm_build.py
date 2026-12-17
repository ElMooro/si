"""fm_build - the factor risk model, built from inputs handed in by lambda_function.py. Pure: no S3, no clock, no network.

Khalid, 2026-12-17 05:06 UTC ("I like these build all of them"), item 1 of the list he answered: a Barra-style factor
risk model splitting every stock's moves into value, momentum, size, quality, low volatility and sector/industry, with
daily factor returns, exposures per stock and factor crowding.

The model (USE4 practice, see fm_math):
  * estimation universe: US common stocks worth at least MIN_CAP, one sector each from the factor book
  * styles re-measured at every month end from prices (beta, momentum, residual volatility, size) and from the
    fundamentals each company had filed by that day (book, earnings, cash flow, profitability, leverage)
  * one weighted regression per session: market + 11 sectors (summing to zero) + 6 styles; what is left is the stock's
    own (specific) move
  * risk: exponentially weighted factor covariance (half-life 90 sessions) and specific variance (half-life 60,
    pulled a quarter of the way to its sector's typical level)
  * crowding per style: how cheap the long side still is against the short side, how tightly the stocks on each side
    move together, how hard the factor swings, how far it has run, and how much the hedge funds lean into it
"""
import math

import fm_math as M

MIN_CAP = 500e6               # dollars: the estimation universe
MIN_PRICE_DAYS = 126          # a stock needs this many returns in the last year for its beta
LOOKBACK = 252                # sessions in a year
SKIP = 21                     # momentum skips the latest month (short-term reversal)
RET_CAP = 0.35                # a day's print beyond +-35% is pulled in before the regression
COV_HL = 90
SPEC_HL = 60
SPEC_SHRINK = 0.25
QUINTILE = 0.2

STYLES = [("value", "Value"), ("momentum", "Momentum"), ("size", "Size"), ("quality", "Quality"),
          ("lowvol", "Low volatility"), ("beta", "Beta")]
STYLE_IDS = [s for s, _ in STYLES]
STYLE_NOTE = {
    "value": "cheap minus expensive: book, earnings and cash flow against market value",
    "momentum": "last year's winners minus losers, skipping the latest month",
    "size": "large minus small (log market value)",
    "quality": "profitable, high margin and lightly indebted minus the opposite",
    "lowvol": "calm minus jumpy stocks (own volatility once beta and size are taken out)",
    "beta": "high minus low sensitivity to the market",
}
# the factor book spells sectors as Financial Modeling Prep does; the page uses the S&P names
SECTOR_MAP = {
    "Technology": "Information Technology", "Information Technology": "Information Technology",
    "Healthcare": "Health Care", "Health Care": "Health Care",
    "Financial Services": "Financials", "Financials": "Financials", "Financial": "Financials",
    "Consumer Cyclical": "Consumer Discretionary", "Consumer Discretionary": "Consumer Discretionary",
    "Consumer Defensive": "Consumer Staples", "Consumer Staples": "Consumer Staples",
    "Industrials": "Industrials", "Communication Services": "Communication Services",
    "Energy": "Energy", "Basic Materials": "Materials", "Materials": "Materials",
    "Real Estate": "Real Estate", "Utilities": "Utilities",
}
SECTORS = ["Information Technology", "Financials", "Health Care", "Consumer Discretionary", "Communication Services",
           "Industrials", "Consumer Staples", "Energy", "Utilities", "Real Estate", "Materials"]
FACTORS = ["market"] + ["sec:" + s for s in SECTORS] + STYLE_IDS
FACTOR_NAMES = ["Market"] + SECTORS + [n for _, n in STYLES]


def sector_of(name):
    return SECTOR_MAP.get((name or "").strip())


# ----------------------------------------------------------------------------------------------------- prices
def calendar(series, min_count=200):
    """Sessions printed by at least min_count stocks (a session most of the market traded), oldest first."""
    count = {}
    for rows in series.values():
        for d, _ in rows:
            count[d] = count.get(d, 0) + 1
    need = min(min_count, max(1, len(series) // 2))
    return sorted(d for d, n in count.items() if n >= need)


def align(rows, cal_index, n):
    out = [None] * n
    for d, c in rows:
        i = cal_index.get(d)
        if i is not None and c and c > 0:
            out[i] = float(c)
    return out


def day_returns(closes):
    """Session returns: None when either close is missing (a gap is not a one-day move)."""
    r = [None] * len(closes)
    for i in range(1, len(closes)):
        a, b = closes[i - 1], closes[i]
        if a and b:
            x = b / a - 1.0
            r[i] = max(-RET_CAP, min(RET_CAP, x))
    return r


def last_close(closes, i, back=5):
    for j in range(i, max(-1, i - back - 1), -1):
        if closes[j]:
            return j, closes[j]
    return None, None


def month_ends(cal):
    """Indexes of the last session of every month (the newest session counts only when its month has ended)."""
    out = []
    for i in range(len(cal) - 1):
        if cal[i][:7] != cal[i + 1][:7]:
            out.append(i)
    return out


def market_returns(R, C, caps_now, close_now, n):
    """Cap-weighted universe return per session; weight = today's market value scaled by yesterday's close."""
    num = [0.0] * n
    den = [0.0] * n
    for t, r in R.items():
        c = C[t]
        k = caps_now[t] / close_now[t]
        for i in range(1, n):
            x = r[i]
            if x is None or not c[i - 1]:
                continue
            w = k * c[i - 1]
            num[i] += w * x
            den[i] += w
    return [num[i] / den[i] if den[i] else None for i in range(n)]


def stock_stats(r, closes, m, idxs):
    """Beta on the market over the year to each session in idxs, the annualised volatility the market does not
    explain, and 12-1 month momentum. One pass over running sums, so a stock costs O(sessions) whatever len(idxs).
    Returns {i: (beta, resid_vol, momentum)}; a part is None when the stock has fewer than MIN_PRICE_DAYS returns."""
    n = len(r)
    ps = [[0.0] * (n + 1) for _ in range(6)]          # count, sx, sy, sxx, sxy, syy
    c0, c1, c2, c3, c4, c5 = ps
    for j in range(n):
        x, y = m[j], r[j]
        if x is None or y is None:
            c0[j + 1], c1[j + 1], c2[j + 1], c3[j + 1], c4[j + 1], c5[j + 1] = c0[j], c1[j], c2[j], c3[j], c4[j], c5[j]
        else:
            c0[j + 1] = c0[j] + 1
            c1[j + 1] = c1[j] + x
            c2[j + 1] = c2[j] + y
            c3[j + 1] = c3[j] + x * x
            c4[j + 1] = c4[j] + x * y
            c5[j + 1] = c5[j] + y * y
    out = {}
    for i in idxs:
        lo, hi = max(0, i - LOOKBACK + 1), i + 1
        k = c0[hi] - c0[lo]
        beta = rv = None
        if k >= MIN_PRICE_DAYS:
            sx, sy = c1[hi] - c1[lo], c2[hi] - c2[lo]
            sxx, sxy, syy = c3[hi] - c3[lo], c4[hi] - c4[lo], c5[hi] - c5[lo]
            vx = sxx - sx * sx / k
            if vx > 0:
                beta = (sxy - sx * sy / k) / vx
                vy = syy - sy * sy / k
                ss = max(0.0, vy - beta * beta * vx)
                rv = math.sqrt(ss / max(1, k - 2)) * M.SQRT252
        out[i] = (beta, rv, momentum(closes, i))
    return out


def momentum(closes, i):
    if i - LOOKBACK < 0:
        return None
    _, a = last_close(closes, i - SKIP)
    _, b = last_close(closes, i - LOOKBACK)
    if a is None or b is None:
        return None
    return math.log(a / b)


# ----------------------------------------------------------------------------------------------- fundamentals
def year_known(row, day):
    filed = row.get("filed") or []
    for i in range(len(filed) - 1, -1, -1):
        if filed[i] and filed[i] <= day:
            return i
    return None


def as_filed(row, line, i):
    """A line's value for fiscal-year place i as it was first filed (point in time), else as it stands."""
    if i is None:
        return None
    was = ((row.get("first") or {}).get(line) or {}).get(str(i))
    if was is not None:
        return was
    col = row.get(line) or []
    return col[i] if i < len(col) else None


def fundamentals_at(row, day):
    """Book, earnings, cash flow, profitability and leverage as known on a day, or {} when nothing had been filed."""
    if not row:
        return {}
    i = year_known(row, day)
    if i is None:
        return {}
    g = lambda line: as_filed(row, line, i)  # noqa: E731
    return {"equity": g("equity"), "net_income": g("net_income"), "ocf": g("operating_cash_flow"),
            "revenue": g("revenue"), "gross_profit": g("gross_profit"), "debt": g("total_debt"), "assets": g("assets"),
            "fy": (row.get("fy") or [None] * (i + 1))[i]}


def ratio(a, b, positive_b=True):
    if a is None or b is None:
        return None
    if positive_b and b <= 0:
        return None
    if b == 0:
        return None
    return a / b


# --------------------------------------------------------------------------------------------------- exposures
def _z(vals, caps):
    return M.standardize(vals, caps)


def _blend_sources(primary, fallback, caps):
    """Standardise each source on its own (no unit clash) and use the fallback's score where the primary is missing."""
    zp = _z(primary, caps)
    if fallback is None:
        return zp
    zf = _z(fallback, caps)
    return [p if p is not None else f for p, f in zip(zp, zf)]


def _orthogonalize(y, xs, weights):
    """Residual of a weighted regression of y on [1] + xs (None in y stays None)."""
    idx = [i for i, v in enumerate(y) if v is not None]
    if len(idx) < 30:
        return y
    p = 1 + len(xs)
    a = [[0.0] * p for _ in range(p)]
    b = [0.0] * p
    for i in idx:
        row = [1.0] + [x[i] or 0.0 for x in xs]
        w = weights[i]
        for u in range(p):
            b[u] += w * row[u] * y[i]
            for v in range(p):
                a[u][v] += w * row[u] * row[v]
    coef = M.solve(a, b)
    if coef is None:
        return y
    out = []
    for i, v in enumerate(y):
        if v is None:
            out.append(None)
        else:
            row = [1.0] + [x[i] or 0.0 for x in xs]
            out.append(v - sum(c * r for c, r in zip(coef, row)))
    return out


def exposures(stocks, sectors, caps, raw, fallback=None):
    """Style exposures for one date.

    stocks/sectors/caps: aligned lists. raw: {descriptor: list} with size, beta, rvol, mom, bp, ep, cp, roe, gm, lev.
    fallback: same keys for the newest date only, from the factor book, used where the filings give nothing.
    Returns {style: list} with every stock filled (sector median where the stock gives nothing)."""
    fb = fallback or {}
    w = [math.sqrt(max(c, 0.0)) for c in caps]
    size = _z(raw["size"], caps)
    beta = _z(raw["beta"], caps)
    mom = _z(raw["mom"], caps)
    bp = _blend_sources(raw["bp"], fb.get("bp"), caps)
    ep = _blend_sources(raw["ep"], fb.get("ep"), caps)
    cp = _blend_sources(raw["cp"], fb.get("cp"), caps)
    value = M.standardize(M.combine([bp, ep, cp], [0.5, 0.25, 0.25]), caps)
    roe = _blend_sources(raw["roe"], fb.get("roe"), caps)
    gm = _blend_sources(raw["gm"], fb.get("gm"), caps)
    lev = _blend_sources(raw["lev"], fb.get("lev"), caps)
    quality = M.standardize(M.combine([roe, gm, lev], [1.0, 1.0, 1.0]), caps)
    size_f = M.fill_missing(size, sectors)
    beta_f = M.fill_missing(beta, sectors)
    rv = _z(raw["rvol"], caps)
    rv = _orthogonalize(rv, [beta_f, size_f], w)
    lowvol = M.standardize([None if v is None else -v for v in rv], caps)
    out = {"value": value, "momentum": mom, "size": size, "quality": quality, "lowvol": lowvol, "beta": beta}
    return {k: M.fill_missing(v, sectors) for k, v in out.items()}, {
        "value": sum(1 for v in value if v is not None), "quality": sum(1 for v in quality if v is not None)}


def descriptors(tickers, C, stats, i, cal_day, caps_now, close_now, panel, spell):
    """Raw descriptors for every ticker with a close at session i (stats from stock_stats). Returns (kept tickers,
    caps, raw dict)."""
    kept, caps = [], []
    raw = {k: [] for k in ("size", "beta", "rvol", "mom", "bp", "ep", "cp", "roe", "gm", "lev")}
    for t in tickers:
        c = C[t]
        if not c[i]:
            continue
        mcap = caps_now[t] * c[i] / close_now[t]
        if mcap <= 0:
            continue
        kept.append(t)
        caps.append(mcap)
        beta, rv, mom = (stats.get(t) or {}).get(i) or (None, None, None)
        f = fundamentals_at(panel.get(spell(t)), cal_day)
        raw["size"].append(math.log(mcap))
        raw["beta"].append(beta)
        raw["rvol"].append(rv)
        raw["mom"].append(mom)
        raw["bp"].append(ratio(f.get("equity"), mcap))
        raw["ep"].append(ratio(f.get("net_income"), mcap))
        raw["cp"].append(ratio(f.get("ocf"), mcap))
        raw["roe"].append(ratio(f.get("net_income"), f.get("equity")))
        raw["gm"].append(ratio(f.get("gross_profit"), f.get("revenue")))
        lv = ratio(f.get("debt"), f.get("assets"))
        raw["lev"].append(None if lv is None else -lv)
    return kept, caps, raw


def factor_book_fallback(tickers, book):
    """Factor book ratios in the same descriptor slots (signs as the descriptors: higher = cheaper / better)."""
    def g(t, k):
        v = (book.get(t) or {}).get(k)
        return v if isinstance(v, (int, float)) and math.isfinite(v) else None
    out = {k: [] for k in ("bp", "ep", "cp", "roe", "gm", "lev")}
    for t in tickers:
        pb = g(t, "pb")
        out["bp"].append(1.0 / pb if pb and pb > 0 else None)
        out["ep"].append(g(t, "earnings_yield"))
        out["cp"].append(g(t, "fcf_yield"))
        out["roe"].append(g(t, "roe"))
        out["gm"].append(g(t, "gross_margin"))
        de = g(t, "debt_to_equity")
        out["lev"].append(None if de is None else -de)
    return out


# --------------------------------------------------------------------------------------------------- the model
class Snapshot:
    """Exposures of the universe at one session: rows aligned to `tickers`, columns FACTORS."""

    def __init__(self, day, tickers, sectors, caps, styles):
        self.day = day
        self.tickers = tickers
        self.sectors = sectors
        self.caps = caps
        self.styles = styles
        self.pos = {t: k for k, t in enumerate(tickers)}

    def row(self, t):
        k = self.pos.get(t)
        if k is None:
            return None
        sec = self.sectors[k]
        return [1.0] + [1.0 if sec == s else 0.0 for s in SECTORS] + [self.styles[s][k] for s in STYLE_IDS]

    def design(self):
        return M.Design(self.sectors, SECTORS, [self.styles[s] for s in STYLE_IDS], self.caps)


def snapshot(tickers, sector, C, stats, i, day, caps_now, close_now, panel, spell, book=None):
    kept, caps, raw = descriptors(tickers, C, stats, i, day, caps_now, close_now, panel, spell)
    fb = factor_book_fallback(kept, book) if book else None
    styles, cover = exposures(kept, [sector[t] for t in kept], caps, raw, fb)
    snap = Snapshot(day, kept, [sector[t] for t in kept], caps, styles)
    snap.raw = raw
    snap.cover = cover
    return snap


def run_regressions(cal, snaps, R, mkt):
    """Daily factor returns for every session after the first snapshot. snaps: list of (month-end index, Snapshot),
    oldest first; a session uses the newest snapshot taken before it. A stock with no print that session counts at
    the market's return (so it pulls on nothing). Returns (rows of FACTORS returns, days, residuals {t: list aligned
    with days})."""
    from operator import mul
    n = len(cal)
    if not snaps:
        return [], [], {}
    start = snaps[0][0] + 1
    days = cal[start:]
    rows = [None] * len(days)
    resid = {}
    k = 0
    design = snap = None
    for i in range(start, n):
        while k < len(snaps) and snaps[k][0] < i:
            snap = snaps[k][1]
            design = snap.design()
            k += 1
        if design is None or not design.ok:
            continue
        mk = mkt[i] or 0.0
        r = [R[t][i] for t in snap.tickers]
        rr = [mk if x is None else x for x in r]
        f = [sum(map(mul, prow, rr)) for prow in design.pinv]
        sec = f[1:design.k]
        last = -sum(design.sector_weight[j] / (design.sector_weight[-1] or 1e-9) * sec[j] for j in range(design.k - 1))
        rows[i - start] = [f[0]] + sec + [last] + f[design.k:]
        di = i - start
        for t, row, x in zip(snap.tickers, design.rows, r):
            if x is None:
                continue
            e = x - sum(map(mul, row, f))
            lst = resid.get(t)
            if lst is None:
                lst = resid[t] = [None] * len(days)
            lst[di] = e
    keep = [j for j, row in enumerate(rows) if row is not None]
    if len(keep) != len(days):
        days = [days[j] for j in keep]
        rows = [rows[j] for j in keep]
        resid = {t: [v[j] for j in keep] for t, v in resid.items()}
    return rows, days, resid


def spec_vols(resid, days, sector, snap):
    """Annualised specific volatility per stock, shrunk a quarter of the way to its sector's median."""
    raw = {}
    for t in snap.tickers:
        xs = (resid.get(t) or [])[-504:]
        if sum(1 for x in xs if x is not None) < 40:
            continue
        v = M.ewma_var(xs, SPEC_HL)
        if v:
            raw[t] = math.sqrt(v) * M.SQRT252
    by = {}
    for t, v in raw.items():
        by.setdefault(sector[t], []).append(v)
    med = {s: sorted(v)[len(v) // 2] for s, v in by.items() if v}
    out = {}
    for t in snap.tickers:
        m = med.get(sector[t])
        v = raw.get(t)
        if v is None and m is None:
            continue
        out[t] = m if v is None else (v if m is None else (1 - SPEC_SHRINK) * v + SPEC_SHRINK * m)
    return out


# ------------------------------------------------------------------------------------------------ factor reads
def windows(days, rets):
    """Compounded factor return over the usual windows; rets aligned with days."""
    if not days:
        return {}
    last = days[-1]
    year = last[:4]
    out = {}
    for name, n in (("1d", 1), ("1w", 5), ("1m", 21), ("3m", 63), ("6m", 126), ("1y", 252)):
        if len(rets) >= n:
            out[name] = M.cum(rets[-n:])
    ytd = [r for d, r in zip(days, rets) if d[:4] == year]
    out["ytd"] = M.cum(ytd)
    out["all"] = M.cum(rets)
    return out


def rolling_vol(rets, n=63):
    xs = [x for x in rets[-n:] if x is not None]
    s = M.stdev(xs)
    return None if s is None else s * M.SQRT252


def trailing(rets, n):
    return M.cum(rets[-n:]) if len(rets) >= n else None


def quintiles(snap, style):
    """(top tickers, bottom tickers) by exposure, largest stocks first within each."""
    xs = snap.styles[style]
    order = sorted(range(len(xs)), key=lambda k: xs[k])
    q = max(5, int(len(order) * QUINTILE))
    bot = order[:q]
    top = order[-q:]
    by_cap = lambda ks: [snap.tickers[k] for k in sorted(ks, key=lambda k: -snap.caps[k])]  # noqa: E731
    return by_cap(top), by_cap(bot)


def median(xs):
    xs = sorted(x for x in xs if x is not None)
    if not xs:
        return None
    m = len(xs) // 2
    return xs[m] if len(xs) % 2 else 0.5 * (xs[m - 1] + xs[m])


def value_spread(snap, style):
    """Value exposure of the factor's long side minus its short side: the lower it is against its own past, the
    dearer the long side has become (crowded)."""
    top, bot = quintiles(snap, style)
    v = snap.styles["value"]
    pos = snap.pos
    a = median([v[pos[t]] for t in top])
    b = median([v[pos[t]] for t in bot])
    return None if a is None or b is None else a - b


def comomentum(snap, style, resid, lo, hi, sample=120):
    """Average pairwise correlation of the specific returns inside each side (Lou and Polk's comomentum), the two
    sides averaged. Higher = more money moving the same stocks together."""
    top, bot = quintiles(snap, style)
    out = []
    for side in (top, bot):
        rows = []
        for t in side[:sample]:
            row = (resid.get(t) or [None] * hi)[lo:hi]
            if len(row) == hi - lo and sum(1 for x in row if x is not None) >= (hi - lo) * 0.8:
                rows.append(row)
        c = M.avg_pairwise_corr(rows)
        if c is not None:
            out.append(c)
    return sum(out) / len(out) if out else None


def short_spread(snap, style, short_pct):
    """Median short interest (% of float) on the short side minus the long side, in points."""
    top, bot = quintiles(snap, style)
    a = median([short_pct.get(t) for t in bot])
    b = median([short_pct.get(t) for t in top])
    return None if a is None or b is None else a - b


def hf_tilt(snap, style, weights):
    """Exposure of the hedge funds' combined long book to the style (weights {ticker: share of book})."""
    xs = snap.styles[style]
    num = den = 0.0
    for t, w in weights.items():
        k = snap.pos.get(t)
        if k is None:
            continue
        num += w * xs[k]
        den += w
    return num / den if den > 0.2 else None


LEVELS = [(70, "Crowded"), (58, "Getting crowded"), (42, "Normal"), (30, "Light"), (-1, "Uncrowded")]


def level(score):
    if score is None:
        return None
    for cut, name in LEVELS:
        if score >= cut:
            return name
    return LEVELS[-1][1]


def crowding_score(parts):
    """Mean of the available 0-100 parts (each already 'higher = more crowded'); needs two."""
    xs = [p for p in parts.values() if p is not None]
    return round(sum(xs) / len(xs), 1) if len(xs) >= 2 else None


# ---------------------------------------------------------------------------------------------------- portfolio
def portfolio_exposure(weights, snap):
    """Weighted average exposure row of a portfolio {ticker: weight}; weights rescaled to the names the model holds."""
    p = len(FACTORS)
    x = [0.0] * p
    tot = 0.0
    for t, w in weights.items():
        row = snap.row(t)
        if row is None or not w:
            continue
        tot += w
        for j in range(p):
            x[j] += w * row[j]
    if not tot:
        return None, 0.0
    return [v / tot for v in x], tot


def risk_split(x, cov_annual, spec_var_annual):
    """Total, factor and specific volatility and each factor's share of the variance (shares add to 100)."""
    tot, fvar, contrib = M.portfolio_risk(x, cov_annual, spec_var_annual)
    if tot <= 0:
        return None
    return {"total_vol": math.sqrt(tot), "factor_vol": math.sqrt(max(fvar, 0.0)), "specific_vol": math.sqrt(max(spec_var_annual, 0.0)),
            "factor_share": fvar / tot, "contrib": [c / tot for c in contrib]}


def group_contrib(contrib):
    """Fold the per-factor shares into market / sectors / each style."""
    k = len(SECTORS)
    out = {"market": contrib[0], "sectors": sum(contrib[1:1 + k])}
    for j, s in enumerate(STYLE_IDS):
        out[s] = contrib[1 + k + j]
    return out


def attribution(rows_by_day, rets, frows, spans):
    """A stock's return over each span (sessions back from the newest) split into market, sector, each style and its
    own part. rows_by_day: the stock's exposure row for each session (None when the model did not hold it); rets: its
    returns aligned with frows. Parts are sums of daily simple returns, so they add up to the total.
    Returns {span: {...}} for spans with at least 70% of the sessions."""
    p = len(FACTORS)
    k = len(SECTORS)
    n = len(frows)
    longest = min(max(spans), n)
    acc = [0.0] * p
    total = 0.0
    seen = 0
    marks = {}
    want = sorted(set(min(s, n) for s in spans))
    for back in range(1, longest + 1):
        j = n - back
        row, r = rows_by_day[j], rets[j]
        if row is not None and r is not None:
            seen += 1
            total += r
            f = frows[j]
            for q in range(p):
                acc[q] += row[q] * f[q]
        if back in want:
            marks[back] = (seen, total, list(acc))
    out = {}
    for s in spans:
        if s > n:
            continue
        b = s
        got = marks.get(b)
        if not got or got[0] < 0.7 * b:
            continue
        cnt, tot, parts = got
        fac = sum(parts)
        d = {"total": tot, "market": parts[0], "sector": sum(parts[1:1 + k]), "specific": tot - fac}
        for j, st in enumerate(STYLE_IDS):
            d[st] = parts[1 + k + j]
        out[s] = d
    return out


# ------------------------------------------------------------------------------------------ Ken French long record
KF_MAP = {   # our style -> (file key, column(s), sign) ; "Lo 20"/"Hi 20" are the portfolio files' quintile columns
    "market": ("ff5", ["Mkt-RF", "+RF"], 1),
    "value": ("ff5", ["HML"], 1),
    "size": ("ff5", ["SMB"], -1),
    "quality": ("ff5", ["RMW"], 1),
    "momentum": ("mom", ["Mom"], 1),
    "lowvol": ("var", ["Lo 20", "-Hi 20"], 1),
    "beta": ("beta", ["Hi 20", "-Lo 20"], 1),
}
KF_NOTE = {
    "market": "US stock market return (Kenneth French, CRSP)",
    "value": "HML: cheap minus expensive by book to market (Fama and French)",
    "size": "minus SMB: large minus small (Fama and French), sign flipped so it matches our Size",
    "quality": "RMW: robust minus weak profitability (Fama and French 5 factors)",
    "momentum": "UMD: winners minus losers, 12-2 months (Kenneth French)",
    "lowvol": "lowest minus highest fifth of stocks by return variance, value weighted, monthly",
    "beta": "highest minus lowest fifth of stocks by market beta, value weighted, monthly",
}


def parse_kf(text):
    """Kenneth French CSV -> (columns, [(date 'YYYY-MM-DD' or 'YYYY-MM', {col: decimal return})]) for the first block.
    Values are percent in the file; -99.99 marks a gap."""
    cols = None
    rows = []
    for line in text.splitlines():
        s = line.strip()
        if not s:
            if rows:
                break
            continue
        parts = [p.strip() for p in s.split(",")]
        head = parts[0]
        if head == "" and len(parts) > 1 and cols is None:
            cols = parts[1:]
            continue
        if cols is None:
            continue
        if not head.isdigit():
            if rows:
                break
            continue
        if len(head) == 8:
            d = "%s-%s-%s" % (head[:4], head[4:6], head[6:])
        elif len(head) == 6:
            d = "%s-%s" % (head[:4], head[4:])
        else:
            if rows:
                break
            continue
        vals = {}
        for c, v in zip(cols, parts[1:]):
            try:
                x = float(v)
            except ValueError:
                continue
            if x <= -99.99 or x >= 999:
                continue
            vals[c] = x / 100.0
        rows.append((d, vals))
    return cols or [], rows


def kf_series(files, style):
    """Daily or monthly return series of a style from the parsed files {key: rows}; [(date, ret)]."""
    key, cols, sign = KF_MAP[style]
    rows = files.get(key) or []
    out = []
    for d, vals in rows:
        x = 0.0
        ok = True
        for c in cols:
            neg = c.startswith("-")
            plus = c.startswith("+")
            name = c[1:] if (neg or plus) else c
            v = vals.get(name)
            if v is None:
                ok = False
                break
            x += -v if neg else v
        if ok:
            out.append((d, sign * x))
    return out


def to_monthly(series):
    """Daily (date, ret) -> monthly (YYYY-MM, compounded ret); monthly input passes through."""
    if not series:
        return []
    if len(series[0][0]) == 7:
        return list(series)
    out = []
    cur = None
    g = 1.0
    for d, r in series:
        m = d[:7]
        if m != cur:
            if cur is not None:
                out.append((cur, g - 1.0))
            cur, g = m, 1.0
        g *= 1.0 + r
    if cur is not None:
        out.append((cur, g - 1.0))
    return out


def long_record(monthly, since="1996-01"):
    """The long view of one style: yearly returns, the 12-month return every month (the year-over-year change that
    shows a turn), the growth of $1 and the drawdown, from `since`. Plus percentile helpers over the whole file."""
    allm = [(m, r) for m, r in monthly if r is not None]
    keep = [(m, r) for m, r in allm if m >= since]
    years = {}
    for m, r in keep:
        years.setdefault(m[:4], []).append(r)
    yearly = [[y, round(M.cum(rs), 5), len(rs)] for y, rs in sorted(years.items())]
    roll = []
    for k in range(len(allm)):
        if allm[k][0] < since or k < 11:
            continue
        roll.append([allm[k][0], round(M.cum([r for _, r in allm[k - 11:k + 1]]), 5)])
    g, peak = 1.0, 1.0
    growth = []
    for m, r in keep:
        g *= 1.0 + r
        peak = max(peak, g)
        growth.append([m, round(g, 5), round(g / peak - 1.0, 5)])
    run12 = [M.cum([r for _, r in allm[k - 11:k + 1]]) for k in range(11, len(allm))]
    vol12 = []
    for k in range(11, len(allm)):
        s = M.stdev([r for _, r in allm[k - 11:k + 1]])
        vol12.append(None if s is None else s * math.sqrt(12))
    return {"from": keep[0][0] if keep else None, "to": keep[-1][0] if keep else None, "yearly": yearly, "rolling_12m": roll,
            "growth": growth, "file_from": allm[0][0] if allm else None, "_run12": run12, "_vol12": vol12}

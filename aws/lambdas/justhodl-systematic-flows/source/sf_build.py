"""Pure models for justhodl-systematic-flows: no network, no AWS. Everything here takes plain lists and returns plain
dicts so it can be tested on fixed data.

Three kinds of rule-following money move markets without anyone deciding to: trend followers (CTAs), volatility-control
funds and risk-parity funds. Each one's position can be worked out from prices alone, the same way their rules work it
out. The dollar amounts need an assumption about how much money follows each rule, so every dollar figure here is an
estimate and is labelled as one. The positions (as a share of the most a rule would hold) need no such assumption.
"""
import math
import flow_calendar as D
from datetime import date, datetime, timedelta, timezone

LOOKBACKS = (21, 63, 126, 252)          # one, three, six and twelve months of trading days
VOL_WIN = 63                             # three months of daily moves for each market's volatility
FIRST_YEAR = 1996

# Assumptions (estimates, shown on the page). Changing one only scales the dollar figures.
CTA_AUM_BN = 300.0        # trend-following money
CTA_TARGET_VOL = 0.10     # the yearly volatility trend followers run at
VC_CAPITAL_BN = 300.0     # money run by volatility-control rules (risk-control indexes, variable annuities, vol-target funds)
VC_TARGET_VOL = 0.10
VC_CAP = 1.5              # most a vol-control rule holds, 150% of capital
RP_CAPITAL_BN = 200.0     # risk-parity money
RP_TARGET_VOL = 0.10
RP_MAX_LEV = 4.0

# Markets trend followers trade. Risk weights: the share of the trend book's risk each market gets (sums to 1 per class
# times the class budget). The S&P 500 first in every list.
CLASS_BUDGET = {"eq": 0.30, "bd": 0.30, "fx": 0.20, "cm": 0.20}
CLASS_LABEL = {"eq": "Stock indexes", "bd": "Government bonds", "fx": "Currencies (vs US dollar)", "cm": "Commodities"}
MARKETS = [
    # id, name, class, weight in class, CFTC code (for the hedge-fund cross-check)
    ("SPX", "S&P 500", "eq", 0.35, "13874A"),
    ("NDX", "Nasdaq 100", "eq", 0.15, "209742"),
    ("RUT", "Russell 2000", "eq", 0.05, "239742"),
    ("NKY", "Nikkei 225", "eq", 0.10, "240743"),
    ("DAX", "DAX (Germany)", "eq", 0.10, None),
    ("SX5E", "Euro Stoxx 50", "eq", 0.10, None),
    ("UKX", "FTSE 100", "eq", 0.08, None),
    ("HSI", "Hang Seng", "eq", 0.07, None),
    ("US10", "US 10-year Treasury", "bd", 0.25, "043602"),
    ("US2", "US 2-year Treasury", "bd", 0.15, "042601"),
    ("US5", "US 5-year Treasury", "bd", 0.20, "044601"),
    ("US30", "US 30-year Treasury", "bd", 0.10, "020601"),
    ("BUND", "German 10-year Bund", "bd", 0.20, None),
    ("JGB", "Japan 10-year JGB", "bd", 0.10, None),
    ("EUR", "Euro", "fx", 0.20, "099741"),
    ("JPY", "Japanese yen", "fx", 0.20, "097741"),
    ("GBP", "British pound", "fx", 0.12, "096742"),
    ("AUD", "Australian dollar", "fx", 0.12, "232741"),
    ("CAD", "Canadian dollar", "fx", 0.10, "090741"),
    ("CHF", "Swiss franc", "fx", 0.08, "092741"),
    ("MXN", "Mexican peso", "fx", 0.08, "095741"),
    ("NZD", "New Zealand dollar", "fx", 0.05, "112741"),
    ("CL", "WTI crude oil", "cm", 0.25, "067651"),
    ("GC", "Gold", "cm", 0.20, "088691"),
    ("HG", "Copper", "cm", 0.12, "085692"),
    ("NG", "Natural gas", "cm", 0.10, "023651"),
    ("ZC", "Corn", "cm", 0.09, "002602"),
    ("SI", "Silver", "cm", 0.08, "084691"),
    ("ZW", "Wheat", "cm", 0.08, "001602"),
    ("ZS", "Soybeans", "cm", 0.08, "005602"),
]
BOND_DURATION = {"US2": 1.9, "US5": 4.6, "US10": 8.3, "US30": 17.0, "BUND": 8.8, "JGB": 9.3}
SHOCKS = (-5, -3, -2, -1, 1, 2, 3, 5)


def r2(x, n=2):
    if x is None or isinstance(x, float) and (math.isnan(x) or math.isinf(x)):
        return None
    return round(x, n)


def to_day(iso):
    return datetime.strptime(str(iso)[:10], "%Y-%m-%d").date()


def clean(pts):
    """Sorted, one value per day, positive numbers only."""
    d = {}
    for t, v in pts or []:
        try:
            v = float(v)
        except (TypeError, ValueError):
            continue
        if v == v:
            d[str(t)[:10]] = v
    return sorted(d.items())


def despike(pts, lim=0.35):
    """Drop single-day prints that jump away and come straight back (bad ticks), not real moves."""
    if len(pts) < 3:
        return pts
    out = [pts[0]]
    for i in range(1, len(pts) - 1):
        a, b, c = out[-1][1], pts[i][1], pts[i + 1][1]
        if a > 0 and c > 0 and b > 0 and abs(math.log(b / a)) > lim and abs(math.log(c / b)) > lim and abs(math.log(c / a)) < lim / 3:
            continue
        out.append(pts[i])
    out.append(pts[-1])
    return out


def bond_prices(yields, duration):
    """A bond-futures-like price from a yield series: each day's move is minus duration times the yield change. Rising
    yields lower the price, as they do for a Treasury future, so a trend follower short the price is short bonds."""
    out, p, prev = [], 100.0, None
    for d, y in yields:
        if y is None:
            continue
        if prev is not None:
            p *= math.exp(-duration * (y - prev) / 100.0)
        prev = y
        out.append((d, p))
    return out


def bond_total_return(yields, duration):
    """Price move from the yield change plus a day's interest (yield / 252): close to a 10-year Treasury fund's return."""
    out, p, prev = [], 100.0, None
    for d, y in yields:
        if y is None:
            continue
        if prev is not None:
            p *= math.exp(-duration * (y - prev) / 100.0) * (1 + prev / 100.0 / 252)
        prev = y
        out.append((d, p))
    return out


# ------------------------------------------------------------------------------------------------- statistics
def log_returns(px):
    return [math.log(px[i][1] / px[i - 1][1]) if px[i - 1][1] > 0 and px[i][1] > 0 else 0.0 for i in range(1, len(px))]


def rolling_sd(rets, win):
    """sd[i] = sample sd of rets[i-win+1..i] (None before win)."""
    out = [None] * len(rets)
    s = ss = 0.0
    for i, r in enumerate(rets):
        s += r
        ss += r * r
        if i >= win:
            o = rets[i - win]
            s -= o
            ss -= o * o
        if i >= win - 1:
            var = (ss - s * s / win) / (win - 1)
            out[i] = math.sqrt(var) if var > 0 else 0.0
    return out


def pct_rank(vals, x):
    vals = [v for v in vals if v is not None]
    if not vals or x is None:
        return None
    return r2(100.0 * sum(1 for v in vals if v < x) / len(vals) + 50.0 * sum(1 for v in vals if v == x) / len(vals), 0)


def corr(a, b):
    n = min(len(a), len(b))
    if n < 8:
        return None
    a, b = a[-n:], b[-n:]
    ma, mb = sum(a) / n, sum(b) / n
    va = sum((x - ma) ** 2 for x in a)
    vb = sum((y - mb) ** 2 for y in b)
    if va <= 0 or vb <= 0:
        return None
    return sum((x - ma) * (y - mb) for x, y in zip(a, b)) / math.sqrt(va * vb)


# ------------------------------------------------------------------------------------------------- CTA trend model
def signal_one(lnr, sd_daily, L):
    """One lookback's trend signal, -1..+1: the move over L days in units of the move one standard deviation would
    give, capped at two standard deviations either way."""
    if not sd_daily or sd_daily <= 0:
        return 0.0
    z = lnr / (sd_daily * math.sqrt(L))
    return max(-2.0, min(2.0, z)) / 2.0


def position_at(price, pivots, sd_daily):
    """Average of the four lookbacks' signals if the market closed at `price`, against each lookback's pivot (the close
    that drops out of the window)."""
    s = [signal_one(math.log(price / pv), sd_daily, L) for L, pv in pivots if pv and pv > 0]
    return sum(s) / len(s) if s else 0.0


def cta_series(px):
    """Daily trend position (-1..+1) and daily volatility for one market from its closes."""
    n = len(px)
    rets = log_returns(px)
    sd = rolling_sd(rets, VOL_WIN)            # sd[i] belongs to px[i+1]
    dates, pos, sds, sigs = [], [], [], []
    need = max(LOOKBACKS)
    for i in range(need, n):
        s_d = sd[i - 1]
        if s_d is None:
            continue
        sg = [signal_one(math.log(px[i][1] / px[i - L][1]), s_d, L) for L in LOOKBACKS]
        dates.append(px[i][0])
        pos.append(sum(sg) / len(sg))
        sds.append(s_d)
        sigs.append(sg)
    return dates, pos, sds, sigs


def flip_level(price, pivots, sd_daily, lo=0.80, hi=1.25):
    """The close tomorrow at which the averaged position would cross zero, searched within -20%..+25%."""
    p0 = position_at(price, pivots, sd_daily)
    if p0 == 0:
        return price
    a, b = (price * lo, price) if p0 > 0 else (price, price * hi)
    fa, fb = position_at(a, pivots, sd_daily), position_at(b, pivots, sd_daily)
    if fa * fb > 0:
        return None
    for _ in range(60):
        m = (a + b) / 2
        fm = position_at(m, pivots, sd_daily)
        if fa * fm <= 0:
            b, fb = m, fm
        else:
            a, fa = m, fm
    return (a + b) / 2


def path_position(px, sd_daily, path):
    """Position after following a price path day by day (path = list of next closes). Each day the window moves on
    one close, so the pivots move too."""
    closes = [c for _, c in px]
    pos = None
    for k, p in enumerate(path, start=1):
        n = len(closes)               # index the new close would have
        pivots = [(L, closes[n - L]) for L in LOOKBACKS if n - L >= 0]
        pos = position_at(p, pivots, sd_daily)
        closes.append(p)
    return pos


def cta_market(mid, px, full_bn):
    """Everything the page shows for one market. full_bn = the estimated dollars at a full (100%) position."""
    dates, pos, sds, sigs = cta_series(px)
    if not dates:
        return None
    last_p, last_sd = px[-1][1], sds[-1]
    n = len(px)
    pivots_next = [(L, px[n - L][1]) for L in LOOKBACKS]       # tomorrow's window drops these closes
    p_now = pos[-1]
    flip = flip_level(last_p, pivots_next, last_sd)

    def flows_day(x):
        return (position_at(last_p * (1 + x / 100.0), pivots_next, last_sd) - p_now) * full_bn

    def flows_week(x):
        step = (1 + x / 100.0) ** (1 / 5.0)
        path = [last_p * step ** k for k in range(1, 6)]
        return (path_position(px, last_sd, path) - p_now) * full_bn

    yr = [p for d, p in zip(dates, pos) if d >= str(FIRST_YEAR)]
    back = lambda k: pos[-1 - k] if len(pos) > k else None
    p1w, p1m, p1y = back(5), back(21), back(252)
    out = {
        "id": mid, "last": r2(last_p, 4), "date": px[-1][0], "first": dates[0],
        "pos": r2(100 * p_now, 1), "pos_1w": r2(100 * p1w, 1) if p1w is not None else None,
        "pos_1m": r2(100 * p1m, 1) if p1m is not None else None, "pos_1y": r2(100 * p1y, 1) if p1y is not None else None,
        "signals": {str(L): r2(100 * s, 0) for L, s in zip(LOOKBACKS, sigs[-1])},
        "vol_pct": r2(100 * last_sd * math.sqrt(252), 1),
        "full_bn": r2(full_bn, 1), "notional_bn": r2(p_now * full_bn, 1),
        "rank": pct_rank(yr, p_now),
        "pivots": [{"lookback": L, "level": r2(pv, 4), "dist_pct": r2(100 * (pv / last_p - 1), 2),
                    "now": "above" if last_p > pv else "below"} for L, pv in pivots_next],
        "flip": {"level": r2(flip, 4), "dist_pct": r2(100 * (flip / last_p - 1), 2)} if flip else None,
        "flows_1d": {str(x): r2(flows_day(x), 2) for x in SHOCKS},
        "flows_1w": {str(x): r2(flows_week(x), 2) for x in (-5, -2, 0, 2, 5)},
    }
    out["state"] = state_of(out["pos"])
    return out, dates, pos, sds


def state_of(p):
    if p is None:
        return None
    a = abs(p)
    side = "long" if p > 0 else "short"
    if a >= 80:
        return "max " + side
    if a >= 40:
        return side
    if a >= 15:
        return "leaning " + side
    return "flat"


def align(dates_vals, grid, max_gap_days=10):
    """Last value at or before each grid date, if not older than max_gap_days."""
    out, j = [], 0
    dv = dates_vals
    for g in grid:
        while j + 1 < len(dv) and dv[j + 1][0] <= g:
            j += 1
        if dv and dv[j][0] <= g and (to_day(g) - to_day(dv[j][0])).days <= max_gap_days:
            out.append(dv[j][1])
        else:
            out.append(None)
    return out


def weekly_grid(dates, first="%d-01-01" % FIRST_YEAR):
    """Fridays (or the last trading day of each week) from `dates`."""
    out = []
    for i, d in enumerate(dates):
        if d < first:
            continue
        if i + 1 == len(dates) or to_day(dates[i + 1]).isocalendar()[1] != to_day(d).isocalendar()[1]:
            out.append(d)
    return out


def covariance_scale(rets_by, ids, weights, sds_ann, window=252):
    """k such that a book holding weights[i] / sd[i] of each market (signs as given) runs at 1.0 yearly volatility,
    from the last year's daily moves. Markets without a year of shared days count as uncorrelated."""
    v = {i: weights[i] / sds_ann[i] for i in ids if sds_ann.get(i)}
    keys = [i for i in v]
    var = 0.0
    tails = {i: rets_by.get(i, {}) for i in keys}
    common = None
    for i in keys:
        ds = set(list(tails[i])[-window * 2:])
        common = ds if common is None else common & ds
    common = sorted(common or [])[-window:]
    for a in keys:
        for b in keys:
            if a == b:
                var += v[a] * v[a] * sds_ann[a] ** 2
            elif len(common) >= 120:
                ra = [tails[a][d] for d in common]
                rb = [tails[b][d] for d in common]
                c = corr(ra, rb) or 0.0
                var += v[a] * v[b] * c * sds_ann[a] * sds_ann[b]
    return 1.0 / math.sqrt(var) if var > 0 else 0.0


def build_cta(prices, cot=None, funds=None):
    """prices: {id: [(iso, close)]} oldest first. cot: {code: COT desk market row}. funds: {name: [(iso, close)]} for
    trend ETFs (DBMF, KMLM) to check the model against real trend funds."""
    meta = {m[0]: m for m in MARKETS}
    base, rets_by, sds_ann = {}, {}, {}
    for mid, m in meta.items():
        px = prices.get(mid) or []
        if len(px) < max(LOOKBACKS) + VOL_WIN + 5:
            continue
        rets = log_returns(px)
        rets_by[mid] = {px[i + 1][0]: r for i, r in enumerate(rets)}
        sd = rolling_sd(rets, VOL_WIN)[-1]
        if sd:
            sds_ann[mid] = max(sd * math.sqrt(252), 0.02)     # a floor so a near-still market cannot take a huge position
            base[mid] = px
    rw = {mid: CLASS_BUDGET[meta[mid][2]] * meta[mid][3] for mid in base}
    # rescale class weights over the markets we actually have
    for cls in CLASS_BUDGET:
        have = [mid for mid in base if meta[mid][2] == cls]
        tot = sum(meta[mid][3] for mid in have)
        for mid in have:
            rw[mid] = CLASS_BUDGET[cls] * meta[mid][3] / tot if tot else 0
    # first pass for today's signs, then the covariance scale at full positions with those signs
    first = {}
    for mid, px in base.items():
        d, p, s, _ = cta_series(px)
        first[mid] = p[-1] if p else 0.0
    signed = {mid: (1.0 if first[mid] >= 0 else -1.0) * rw[mid] for mid in base}
    k = covariance_scale(rets_by, list(base), signed, sds_ann)
    rows, series = [], {}
    for mid, name, cls, w, code in MARKETS:
        if mid not in base:
            continue
        full = CTA_AUM_BN * CTA_TARGET_VOL * k * rw[mid] / sds_ann[mid]
        got = cta_market(mid, base[mid], full)
        if not got:
            continue
        row, dates, pos, sds = got
        row.update({"name": name, "cls": cls, "risk_weight": r2(100 * rw[mid], 2)})
        if cot and code and code in cot:
            row["cftc"] = cftc_row(cot[code], dates, pos)
        rows.append(row)
        series[mid] = (dates, pos, sds)
    # classes
    classes = []
    for cls in CLASS_BUDGET:
        rr = [r for r in rows if r["cls"] == cls]
        if not rr:
            continue
        tw = sum(rw[r["id"]] for r in rr)
        avg = sum(rw[r["id"]] * r["pos"] for r in rr) / tw if tw else 0
        avg1w = sum(rw[r["id"]] * (r["pos_1w"] or 0) for r in rr) / tw if tw else 0
        classes.append({"cls": cls, "label": CLASS_LABEL[cls], "pos": r2(avg, 1), "pos_1w": r2(avg1w, 1),
                        "notional_bn": r2(sum(r["notional_bn"] or 0 for r in rr), 1),
                        "gross_bn": r2(sum(abs(r["notional_bn"] or 0) for r in rr), 1), "markets": len(rr), "state": state_of(avg)})
    # S&P 500 flow ladder: one day and one week of steady moves, -10%..+10%
    ladder = None
    if "SPX" in base:
        spx = next(r for r in rows if r["id"] == "SPX")
        px = base["SPX"]
        _, _, sds = series["SPX"][:3]
        sd_d = sds[-1]
        n = len(px)
        piv = [(L, px[n - L][1]) for L in LOOKBACKS]
        lp = px[-1][1]
        steps = []
        for x in range(-10, 11):
            p1 = position_at(lp * (1 + x / 100.0), piv, sd_d)
            st = (1 + x / 100.0) ** 0.2
            pw = path_position(px, sd_d, [lp * st ** j for j in range(1, 6)])
            steps.append({"move": x, "level": r2(lp * (1 + x / 100.0), 2), "pos_1d": r2(100 * p1, 1),
                          "flow_1d_bn": r2((p1 - spx["pos"] / 100) * spx["full_bn"], 2),
                          "pos_1w": r2(100 * pw, 1), "flow_1w_bn": r2((pw - spx["pos"] / 100) * spx["full_bn"], 2)})
        ladder = steps
    # history: weekly positions per market and per class since 1996
    hist = history_cta(series, rw)
    model = model_returns(base, series, rw)
    check = {}
    for fname, fpx in (funds or {}).items():
        check[fname] = fund_check(model, fpx)
    return {"markets": rows, "classes": classes, "ladder": ladder, "scale_k": r2(k, 3),
            "history": hist, "model": model_summary(model), "fund_check": check}


def cftc_row(m, dates, pos):
    """Hedge funds' (leveraged funds / managed money) net position from the COT desk beside the model's position."""
    g = m.get("g") or {}
    key = "lf" if "lf" in g else ("mm" if "mm" in g else "nc")
    x = g.get(key) or {}
    spark = (m.get("spark") or {}).get("fast" if key in ("lf", "mm") else "spec") or []
    # model position on the same weeks (Tuesdays the report is for, newest last)
    mp = []
    rep = m.get("date")
    if rep and spark:
        end = to_day(rep)
        wk = [(end - timedelta(days=7 * (len(spark) - 1 - i))).isoformat() for i in range(len(spark))]
        mp = align(list(zip(dates, pos)), wk)
    pairs = [(a, b) for a, b in zip(spark, mp) if a is not None and b is not None]
    c = corr([a for a, _ in pairs], [b for _, b in pairs]) if len(pairs) >= 20 else None
    return {"group": {"lf": "Leveraged funds", "mm": "Managed money", "nc": "Large speculators"}[key],
            "date": rep, "net_pct_oi": x.get("pct"), "chg_4w": x.get("d4_pct"), "rank_3y": (x.get("p") or {}).get("3y"),
            "usd_bn": r2((x.get("usd") or 0) / 1e9, 1) if x.get("usd") is not None else None,
            "corr_52w": r2(c, 2)}


def history_cta(series, rw):
    if not series:
        return {}
    alld = sorted({d for s in series.values() for d in s[0]})
    grid = weekly_grid(alld)
    cols = {}
    for mid, (dates, pos, _) in series.items():
        a = align(list(zip(dates, pos)), grid)
        cols[mid] = [None if v is None else int(round(100 * v)) for v in a]
    meta = {m[0]: m for m in MARKETS}
    for cls in CLASS_BUDGET:
        ids = [mid for mid in series if meta[mid][2] == cls]
        vals = []
        for i in range(len(grid)):
            num = den = 0.0
            for mid in ids:
                v = cols[mid][i]
                if v is not None:
                    num += rw[mid] * v
                    den += rw[mid]
            vals.append(r2(num / den, 1) if den else None)
        cols["cls:" + cls] = vals
    return {"dates": grid, "cols": cols}


def model_returns(base, series, rw):
    """Daily return of the model trend book: yesterday's position in each market, sized by risk weight over the
    market's volatility, times today's move, then scaled so the book runs at the target volatility (using only past
    days). This is how the model is checked against real trend funds."""
    pos_by = {mid: dict(zip(s[0], zip(s[1], s[2]))) for mid, s in series.items()}
    rets_by = {}
    for mid, px in base.items():
        rets_by[mid] = {px[i][0]: px[i][1] / px[i - 1][1] - 1 for i in range(1, len(px))}
    alld = sorted({d for mid in base for d in rets_by[mid]})
    last = {}
    raw = []
    for d in alld:
        r = 0.0
        for mid in base:
            if d in rets_by[mid] and mid in last:
                p, sd = last[mid]
                if sd and sd > 0:
                    r += rw[mid] * p / (sd * math.sqrt(252)) * rets_by[mid][d]
        raw.append((d, r))
        for mid in base:
            if d in pos_by[mid]:
                last[mid] = pos_by[mid][d]
    out, hist = [], []
    for d, r in raw:
        if len(hist) >= 126:
            tail = hist[-252:]
            m = sum(tail) / len(tail)
            sd = math.sqrt(sum((x - m) ** 2 for x in tail) / (len(tail) - 1)) * math.sqrt(252)
            scale = CTA_TARGET_VOL / sd if sd > 0 else 0
            out.append((d, r * min(scale, 5.0)))
        hist.append(r)
    return out


def model_summary(model):
    years = {}
    for d, r in model:
        years.setdefault(d[:4], 1.0)
        years[d[:4]] *= 1 + r
    rows = [{"year": int(y), "ret_pct": r2(100 * (g - 1), 1)} for y, g in sorted(years.items()) if int(y) >= FIRST_YEAR]
    # growth of $1 weekly for the chart
    g, curve = 1.0, []
    lastwk = None
    for d, r in model:
        g *= 1 + r
        wk = to_day(d).isocalendar()[:2]
        if d >= str(FIRST_YEAR) and wk != lastwk:
            curve.append([d, r2(g, 4)])
            lastwk = wk
    return {"years": rows, "curve": curve}


def weekly_returns(pts):
    out, last_wk, last_v, prev = {}, None, None, None
    for d, v in pts:
        wk = to_day(d).isocalendar()[:2]
        if last_wk is not None and wk != last_wk:
            if prev is not None:
                out[last_wk] = last_v / prev - 1
            prev = last_v
        last_wk, last_v = wk, v
    return out


def fund_check(model, fund_px):
    """Correlation of weekly returns: model trend book against a real trend-following ETF, on the weeks both exist."""
    if not model or not fund_px:
        return None
    g, pts = 1.0, []
    for d, r in model:
        g *= 1 + r
        pts.append((d, g))
    a, b = weekly_returns(pts), weekly_returns(fund_px)
    common = sorted(set(a) & set(b))
    if len(common) < 26:
        return None
    c = corr([a[w] for w in common], [b[w] for w in common])
    c1 = corr([a[w] for w in common[-52:]], [b[w] for w in common[-52:]])
    return {"weeks": len(common), "from": "%d-W%02d" % common[0], "corr": r2(c, 2), "corr_52w": r2(c1, 2)}


# ------------------------------------------------------------------------------------------------- vol control
def vc_exposure(sd21, sd63):
    vol = max(sd21, sd63) * math.sqrt(252)
    return (min(VC_CAP, VC_TARGET_VOL / vol) if vol > 0 else VC_CAP), vol


def build_vol_control(spx):
    """spx: [(iso, close)]. Exposure = target volatility / the larger of one- and three-month realized volatility,
    capped at 150%. Dollars at an assumed capital (estimate)."""
    if len(spx) < 300:
        return None
    rets = log_returns(spx)
    s21, s63 = rolling_sd(rets, 21), rolling_sd(rets, 63)
    hist = []
    for i in range(63, len(rets)):
        e, v = vc_exposure(s21[i], s63[i])
        hist.append((spx[i + 1][0], e, v, s21[i] * math.sqrt(252), s63[i] * math.sqrt(252)))
    d, e, v, v21, v63 = hist[-1]

    def after(new):
        rr = rets + new
        a, b = rolling_sd(rr[-30:], 21)[-1], rolling_sd(rr[-80:], 63)[-1]
        return vc_exposure(a, b)

    shocks = []
    for x in SHOCKS:
        e2, v2 = after([math.log(1 + x / 100.0)])
        shocks.append({"move": x, "exposure_pct": r2(100 * e2, 1), "vol_pct": r2(100 * v2, 1),
                       "change_bn": r2(VC_CAPITAL_BN * (e2 - e), 1)})
    flat = []
    for days in (5, 10, 21):
        e2, v2 = after([0.0] * days)
        flat.append({"days": days, "exposure_pct": r2(100 * e2, 1), "vol_pct": r2(100 * v2, 1),
                     "change_bn": r2(VC_CAPITAL_BN * (e2 - e), 1)})
    # which past days leave the one-month window soonest (big ones leaving = mechanical buying)
    leaving = [{"date": spx[len(spx) - 21 + k][0], "move_pct": r2(100 * (math.exp(rets[len(rets) - 21 + k]) - 1), 2)}
               for k in range(5)]
    yrs = [h[1] for h in hist if h[0] >= str(FIRST_YEAR)]
    grid = weekly_grid([h[0] for h in hist])
    gd = {h[0]: h for h in hist}
    series = {"dates": grid, "exposure": [r2(100 * gd[g][1], 1) for g in grid], "vol": [r2(100 * gd[g][2], 1) for g in grid],
              "vol21": [r2(100 * gd[g][3], 1) for g in grid]}
    return {"date": d, "exposure_pct": r2(100 * e, 1), "vol_pct": r2(100 * v, 1), "vol21_pct": r2(100 * v21, 1),
            "vol63_pct": r2(100 * v63, 1), "equity_bn": r2(VC_CAPITAL_BN * e, 1), "rank": pct_rank(yrs, e),
            "exposure_1w": r2(100 * hist[-6][1], 1), "exposure_1m": r2(100 * hist[-22][1], 1),
            "exposure_1y": r2(100 * hist[-253][1], 1) if len(hist) > 253 else None,
            "shocks": shocks, "flat": flat, "leaving": leaving, "history": series}


# ------------------------------------------------------------------------------------------------- risk parity
def _cov(a, b):
    n = len(a)
    ma, mb = sum(a) / n, sum(b) / n
    return sum((x - ma) * (y - mb) for x, y in zip(a, b)) / (n - 1)


def rp_weights(cols, win=63):
    """cols: {asset: [daily returns]} same length. Inverse-volatility weights levered so the mix runs at the target."""
    keys = list(cols)
    sd = {k: math.sqrt(max(_cov(cols[k][-win:], cols[k][-win:]), 1e-12)) * math.sqrt(252) for k in keys}
    inv = {k: 1 / sd[k] for k in keys}
    tot = sum(inv.values())
    w = {k: inv[k] / tot for k in keys}
    var = 0.0
    for a in keys:
        for b in keys:
            var += w[a] * w[b] * _cov(cols[a][-win:], cols[b][-win:]) * 252
    vol = math.sqrt(var) if var > 0 else 0
    lev = min(RP_MAX_LEV, RP_TARGET_VOL / vol) if vol > 0 else 1.0
    return {k: w[k] * lev for k in keys}, lev, vol, sd


def build_risk_parity(stocks, bonds, comm):
    """Three-asset risk parity (US stocks, 10-year Treasuries, commodities): weights by inverse three-month volatility,
    the whole mix levered to 10% a year, at most 4x."""
    series = {"stocks": stocks, "bonds": bonds, "commodities": comm}
    rets = {k: dict((v[i][0], v[i][1] / v[i - 1][1] - 1) for i in range(1, len(v))) for k, v in series.items() if v and len(v) > 300}
    if len(rets) < 2 or "stocks" not in rets or "bonds" not in rets:
        return None
    common = sorted(set.intersection(*[set(r) for r in rets.values()]))
    cols = {k: [rets[k][d] for d in common] for k in rets}
    hist = []
    grid = set(weekly_grid(common))
    for i in range(63, len(common)):
        if common[i] not in grid and i != len(common) - 1:
            continue
        sub = {k: c[i - 62:i + 1] for k, c in cols.items()}
        w, lev, vol, sd = rp_weights(sub)
        sb = corr(sub["stocks"], sub["bonds"])
        hist.append((common[i], w, lev, sb))
    d, w, lev, sb = hist[-1]
    w0, _, vol0, sd0 = rp_weights({k: c[-63:] for k, c in cols.items()})
    hold = {k: r2(RP_CAPITAL_BN * v, 1) for k, v in w.items()}

    def scenario(name, cols2):
        w2, lev2, vol2, _ = rp_weights(cols2)
        return {"name": name, "leverage": r2(lev2, 2), "exposure_pct": {k: r2(100 * v, 1) for k, v in w2.items()},
                "change_bn": {k: r2(RP_CAPITAL_BN * (w2[k] - w[k]), 1) for k in w2},
                "total_bn": r2(RP_CAPITAL_BN * sum(w2[k] - w[k] for k in w2), 1)}

    scen = []
    # one bad day for everything at once
    shock = {"stocks": -0.03, "bonds": -0.012, "commodities": -0.02}
    scen.append(scenario("One day: stocks -3%, Treasuries -1.2% (10-year yield about +15 bp), commodities -2%",
                         {k: c[-63:] + [shock[k]] for k, c in cols.items()}))
    # a week like that
    scen.append(scenario("Five such days in a row", {k: c[-63:] + [shock[k]] * 5 for k, c in cols.items()}))
    # stocks and bonds falling together for a month: correlation turns positive and volatility rises by half
    sc = {k: [x * 1.5 for x in c[-63:]] for k, c in cols.items()}
    if "bonds" in sc:
        sc["bonds"] = [0.5 * b + 0.5 * s * (sd0["bonds"] / sd0["stocks"]) for b, s in zip(sc["bonds"], sc["stocks"])]
    scen.append(scenario("Volatility up by half and Treasuries moving with stocks (like 2022)", sc))
    keys = list(w)
    out_hist = {"dates": [h[0] for h in hist], "leverage": [r2(h[2], 2) for h in hist],
                "stock_bond_corr": [r2(h[3], 2) for h in hist]}
    for k in keys:
        out_hist[k] = [r2(100 * h[1].get(k, 0), 1) for h in hist]
    yrs = [h[2] for h in hist if h[0] >= str(FIRST_YEAR)]
    return {"date": d, "leverage": r2(lev, 2), "mix_vol_pct": r2(100 * vol0, 1),
            "exposure_pct": {k: r2(100 * v, 1) for k, v in w.items()}, "holdings_bn": hold,
            "vol_pct": {k: r2(100 * v, 1) for k, v in sd0.items()}, "stock_bond_corr": r2(sb, 2),
            "rank": pct_rank(yrs, lev), "leverage_1m": r2(hist[-5][2], 2) if len(hist) > 5 else None,
            "leverage_1y": r2(hist[-53][2], 2) if len(hist) > 53 else None,
            "scenarios": scen, "history": out_hist, "assets": keys}


def portfolio_returns(model_daily, fund_px):
    return fund_check(model_daily, fund_px)


def rp_model_daily(stocks, bonds, comm):
    """Daily return of the risk-parity model (yesterday's weights), to check against real risk-parity funds."""
    series = {"stocks": stocks, "bonds": bonds, "commodities": comm}
    rets = {k: dict((v[i][0], v[i][1] / v[i - 1][1] - 1) for i in range(1, len(v))) for k, v in series.items() if v and len(v) > 300}
    if "stocks" not in rets or "bonds" not in rets:
        return []
    common = sorted(set.intersection(*[set(r) for r in rets.values()]))
    common = [d for d in common if d >= "2018-01-01"]
    cols = {k: [rets[k][d] for d in common] for k in rets}
    out = []
    w = None
    for i in range(63, len(common)):
        if w is not None:
            out.append((common[i], sum(w[k] * cols[k][i] for k in w)))
        if i % 5 == 0 or w is None:
            w, _, _, _ = rp_weights({k: c[i - 62:i + 1] for k, c in cols.items()})
    return out


# ------------------------------------------------------------------------------------------------- flow calendar
def is_open(d):
    """the exchange's own rules, from aws/shared/flow_calendar, the one calendar every engine shares"""
    return D.is_open(d)


def prev_open(d):
    return D.back(d)


def third_friday(y, m):
    d = date(y, m, 15)
    while d.weekday() != 4:
        d += timedelta(days=1)
    return d


def nth_friday(y, m, n):
    d = date(y, m, 1)
    while d.weekday() != 4:
        d += timedelta(days=1)
    return d + timedelta(days=7 * (n - 1))


def last_business_day(y, m):
    d = (date(y + (m == 12), m % 12 + 1, 1) - timedelta(days=1))
    return prev_open(d)


def month_add(y, m, k):
    t = y * 12 + (m - 1) + k
    return t // 12, t % 12 + 1


def opex_dates(today, months=4):
    out = []
    for k in range(0, months + 1):
        y, m = month_add(today.year, today.month, k)
        f = prev_open(third_friday(y, m))
        if f >= today:
            out.append({"date": f.isoformat(), "kind": "quarterly" if m in (3, 6, 9, 12) else "monthly"})
        # VIX: the Wednesday 30 days before the next month's third Friday (a day earlier if that Wednesday is a holiday)
        y2, m2 = month_add(y, m, 1)
        v = third_friday(y2, m2) - timedelta(days=30)
        while not is_open(v):
            v -= timedelta(days=1)
        if v >= today:
            out.append({"date": v.isoformat(), "kind": "vix"})
    return sorted(out, key=lambda x: x["date"])


def index_events(today, months=7):
    """Scheduled index changes in the next months, by each index family's published rule."""
    ev = []
    for k in range(0, months + 1):
        y, m = month_add(today.year, today.month, k)
        if m in (3, 6, 9, 12):
            f = prev_open(third_friday(y, m))
            ev.append({"date": f.isoformat(), "index": "sp500", "title": "S&P 500 quarterly rebalance",
                       "rule": "after the close on the third Friday of March, June, September and December"})
            ev.append({"date": f.isoformat(), "index": "ndx", "title": "Nasdaq-100 %s" % ("annual reconstitution" if m == 12 else "quarterly rebalance"),
                       "rule": "after the close on the third Friday; the yearly change of members is in December"})
        if m == 6:
            ev.append({"date": prev_open(nth_friday(y, 6, 4)).isoformat(), "index": "russell", "title": "Russell reconstitution (June)",
                       "rule": "usually after the close on the fourth Friday of June (FTSE Russell confirms each year)"})
        if m == 12:
            ev.append({"date": prev_open(nth_friday(y, 12, 2)).isoformat(), "index": "russell", "title": "Russell reconstitution (December)",
                       "rule": "semi-annual from December 2026; the 2026 one took effect after the close on Friday, December 11"})
        if m in (2, 5, 8, 11):
            ev.append({"date": last_business_day(y, m).isoformat(), "index": "msci", "title": "MSCI quarterly index review",
                       "rule": "usually effective after the close on the last business day of February, May, August and November"})
    return sorted([e for e in ev if e["date"] >= today.isoformat()], key=lambda e: e["date"])


INDEX_FUND_RULES = [
    ("sp500", "S&P 500", r"S&P 500 (ETF|Index|Fund)( Trust)?$", ("SPY", "IVV", "VOO", "SPLG", "SPYM")),
    ("ndx", "Nasdaq-100", r"(Nasdaq|NASDAQ)[- ]?100 (ETF|Index|Fund)( Trust)?$", ("QQQ", "QQQM", "QNDX", "IQQ")),
    ("russell", "Russell US indexes", r"Russell (1000|2000|3000|Midcap|Mid-Cap|Top 200|Microcap)( Growth| Value)? (ETF|Index)", ("IWM", "IWB", "IWF", "IWD", "VTWO")),
    ("msci", "MSCI indexes", r"MSCI", ("EFA", "IEFA", "EEM", "IEMG")),
]


def index_fund_assets(funds_doc):
    """Assets of US-listed ETFs that track each index family (no leverage, not inverse, not active). Index mutual funds
    and institutional index money track the same lists and are larger still; they are not counted here."""
    import re
    cols = funds_doc.get("columns") or []
    out = {}
    for key, label, rx, pins in INDEX_FUND_RULES:
        pat = re.compile(rx)
        rows = []
        for r in funds_doc.get("rows") or []:
            d = dict(zip(cols, r))
            if d.get("lev") or d.get("active") or not d.get("aum"):
                continue
            nm = d.get("name") or ""
            if re.search(r"(Inverse|Short|Bear|2X|3X|Ultra|Leveraged|Buffer|Covered Call|Option|Income|Hedged|Defined|Equal Weight|BuyWrite|Autocall|Collar|Risk Managed|Tail Risk|VIX|Dividend|Multifactor|Yield)", nm, re.I):
                continue
            if pat.search(nm) or d.get("t") in pins:
                rows.append((d["t"], nm, float(d["aum"])))
        rows.sort(key=lambda x: -x[2])
        out[key] = {"label": label, "aum_bn": r2(sum(x[2] for x in rows) / 1e9, 1), "funds": len(rows),
                    "top": [{"t": t, "name": n, "aum_bn": r2(a / 1e9, 1)} for t, n, a in rows[:5]]}
    return out


def buyback_calendar(today, companies, days=90, before=35, after=2):
    """companies: [{t, name, bb_usd (last 12 months), next (iso or None), last (iso or None)}].
    A company is in its blackout from `before` calendar days ahead of its report until `after` days after it. That is
    the usual sell-side rule; each company's own window is not public. When the next report date is not known it is
    taken as the last report plus 91 days."""
    rows, sched = [], []
    for c in companies:
        bb = c.get("bb_usd") or 0
        if bb <= 0:
            continue
        nxt = c.get("next")
        guessed = False
        if not nxt and c.get("last"):
            n = to_day(c["last"]) + timedelta(days=91)
            while n < today:
                n += timedelta(days=91)
            nxt, guessed = n.isoformat(), True
        if not nxt:
            continue
        reps = [to_day(nxt) + timedelta(days=91 * k) for k in range(-1, 3)]
        if c.get("last"):
            reps.append(to_day(c["last"]))
        wins = [(r - timedelta(days=before), r + timedelta(days=after)) for r in reps]
        sched.append((c, wins, bb))
        state = "blackout" if any(a <= today <= b for a, b in wins) else "open"
        nxt_d = to_day(nxt)
        rows.append({"t": c["t"], "name": c.get("name"), "bb_bn": r2(bb / 1e9, 2), "next_report": nxt,
                     "guessed": guessed, "state": state,
                     "blackout_from": (nxt_d - timedelta(days=before)).isoformat(),
                     "reopens": (nxt_d + timedelta(days=after)).isoformat()})
    total = sum(bb for _, _, bb in sched)
    open_share = 1 - (before + after + 1) / 91.0
    out_days = []
    d = today
    while len(out_days) < days:
        if is_open(d):
            blocked = sum(bb for c, wins, bb in sched if any(a <= d <= b for a, b in wins))
            free = total - blocked
            out_days.append({"date": d.isoformat(), "blackout_pct": r2(100 * blocked / total, 1) if total else None,
                             "bn_per_day": r2(free / (252 * open_share) / 1e9, 2)})
        d += timedelta(days=1)
    rows.sort(key=lambda r: -r["bb_bn"])
    now = out_days[0] if out_days else None
    return {"total_bn": r2(total / 1e9, 1), "companies": len(rows), "now": now, "days": out_days, "top": rows[:40],
            "rule": {"before_days": before, "after_days": after}, "open_share": r2(open_share, 3)}


def pension_rebalance(spx, bonds_tr, assets_bn, eq_share, today, bond_share=None, traded=None):
    """Month-end and quarter-end rebalancing estimate: after stocks beat bonds, a fund that keeps a fixed mix sells
    the gap back. flow = -(w' - w) x assets after the move, w' = the stock share after the month's (or quarter's)
    moves. Negative = selling stocks. An upper bound: real plans rebalance only part of the gap and over several days.
    bond_share: the part that moves like Treasuries (the rest is taken as flat). traded: the share of the full amount plans
    really traded back within a quarter since 2011, from their own books at the Fed (justhodl-flow-dates)."""
    if not spx or not bonds_tr or not assets_bn or not eq_share:
        return None
    s, b = dict(spx), dict(bonds_tr)
    days = sorted(set(s) & set(b))

    def ret(series, a, z):
        return series[z] / series[a] - 1

    month_ends, q_ends = [], []
    for i in range(1, len(days)):
        if days[i][:7] != days[i - 1][:7]:
            month_ends.append(days[i - 1])
    w = eq_share
    hist = []
    for i in range(1, len(month_ends)):
        a, z = month_ends[i - 1], month_ends[i]
        if z < str(FIRST_YEAR):
            continue
        re_, rb = ret(s, a, z), ret(b, a, z)
        hist.append([z, "m", r2(flow_of(assets_bn, w, re_, rb, bond_share), 1), r2(100 * re_, 2), r2(100 * rb, 2)])
        if z[5:7] in ("03", "06", "09", "12") and i >= 3:
            a3 = month_ends[i - 3]
            r3, b3 = ret(s, a3, z), ret(b, a3, z)
            hist.append([z, "q", r2(flow_of(assets_bn, w, r3, b3, bond_share), 1), r2(100 * r3, 2), r2(100 * b3, 2)])
    # the coming month-end, so far
    last_me = month_ends[-1]
    z = days[-1]
    re_, rb = ret(s, last_me, z), ret(b, last_me, z)
    nxt_m = last_business_day(today.year, today.month)
    if nxt_m < today:
        y, m = month_add(today.year, today.month, 1)
        nxt_m = last_business_day(y, m)
    coming = {"date": nxt_m.isoformat(), "kind": "month", "flow_bn": r2(flow_of(assets_bn, w, re_, rb, bond_share), 1),
              "stocks_pct": r2(100 * re_, 2), "bonds_pct": r2(100 * rb, 2), "through": z}
    q_start = None
    for me in reversed(month_ends):
        if me[5:7] in ("03", "06", "09", "12") and me < z:
            q_start = me
            break
    comingq = None
    if q_start and nxt_m.month in (3, 6, 9, 12):
        r3, b3 = ret(s, q_start, z), ret(b, q_start, z)
        comingq = {"date": nxt_m.isoformat(), "kind": "quarter", "flow_bn": r2(flow_of(assets_bn, w, r3, b3, bond_share), 1),
                   "stocks_pct": r2(100 * r3, 2), "bonds_pct": r2(100 * b3, 2), "through": z}
    for c in (coming, comingq):
        if c and traded:
            c["usual_bn"] = r2(c["flow_bn"] * traded, 1)
    return {"traded_share_pct": r2(100 * traded, 0) if traded else None, "assets_bn": r2(assets_bn, 0), "eq_share_pct": r2(100 * eq_share, 1), "coming_month": coming,
            "coming_quarter": comingq, "history": hist}


def one_number(pension, flow):
    """the coming quarter-end's size from the quarter-end engine when it has read a later close, so two pages never differ"""
    now = (flow or {}).get("now") or {}
    rd, q = now.get("reading") or {}, (pension or {}).get("coming_quarter")
    books = next((h.get("books") for h in now.get("holders") or [] if h.get("books")), None)
    if q and books and rd.get("quarter") and rd.get("date") == q["date"] and str(rd.get("through") or "") >= q["through"] and books.get("full_bn") is not None:
        q.update(flow_bn=books["full_bn"], usual_bn=books.get("usual_bn"), stocks_pct=rd["quarter"].get("stocks"), bonds_pct=rd["quarter"].get("bonds"), through=rd["through"])
    return pension


def flow_of(assets_bn, w, re_, rb, bond_share):
    a2 = assets_bn * (w * (1 + re_) + (1 - w) * (1 + rb))
    w2 = w * (1 + re_) / (w * (1 + re_) + (1 - w) * (1 + rb))
    return -(w2 - w) * a2


def bs_delta(S, K, T, iv, call, r=0.04):
    """Black-Scholes delta (no dividend). None when the inputs can't give one."""
    try:
        if not (S and K and T and iv) or S <= 0 or K <= 0 or T <= 0 or iv <= 0:
            return None
        d1 = (math.log(S / K) + (r + 0.5 * iv * iv) * T) / (iv * math.sqrt(T))
        n = 0.5 * (1 + math.erf(d1 / math.sqrt(2)))
        return round(n if call else n - 1, 4)
    except (ValueError, ZeroDivisionError, OverflowError):
        return None


def expiry_iso(e):
    """An expiry as ISO date from an epoch (seconds) or an ISO string."""
    if isinstance(e, (int, float)):
        return datetime.fromtimestamp(int(e), tz=timezone.utc).date().isoformat()
    return str(e)[:10]


def chain_rows(expiries, spot, today):
    """[(expiry, [{K, call, oi, yiv}])] -> [(expiry iso, 'C'|'P', open interest, delta)]. Delta from each
    contract's implied volatility; years to expiry counted to the expiry's close."""
    out = []
    for e, rows in expiries or []:
        iso = expiry_iso(e)
        try:
            T = max((date.fromisoformat(iso) - today).days + 0.7, 0.3) / 365.0
        except ValueError:
            continue
        for c in rows or []:
            if isinstance(c, (list, tuple)):          # gamma-vol bank compact row [K, call, oi, bid, ask, yiv, mark]
                c = {"K": c[0], "call": bool(c[1]), "oi": c[2], "yiv": c[5] if len(c) > 5 else 0}
            oi = float(c.get("oi") or 0)
            if oi <= 0:
                continue
            call = bool(c.get("call"))
            out.append((iso, "C" if call else "P", oi, bs_delta(spot, float(c.get("K") or 0), T, float(c.get("yiv") or 0), call)))
    return out


def options_expiry(chains, spots, today, horizon_days=100):
    """chains: {underlying: [(expiry iso, 'C'|'P', open interest, delta or None)]}. Notional = open interest x 100 x
    the underlying's price; delta-weighted = the same times |delta|."""
    out = {}
    end = (today + timedelta(days=horizon_days)).isoformat()
    for und, rows in chains.items():
        spot = spots.get(und)
        if not spot:
            continue
        by = {}
        for exp, cp, oi, dl in rows:
            if not oi or exp < today.isoformat() or exp > end:
                continue
            e = by.setdefault(exp, {"calls": 0.0, "puts": 0.0, "delta": 0.0})
            n = oi * 100 * spot
            e["calls" if cp == "C" else "puts"] += n
            if dl is not None:
                e["delta"] += abs(dl) * n
        out[und] = {e: {"calls_bn": r2(v["calls"] / 1e9, 1), "puts_bn": r2(v["puts"] / 1e9, 1),
                        "total_bn": r2((v["calls"] + v["puts"]) / 1e9, 1), "delta_bn": r2(v["delta"] / 1e9, 1)}
                    for e, v in sorted(by.items())}
    return out


def calendar_events(today, opex, idx, idx_assets, oe, buyback, pension):
    """One dated list for the next months, biggest-money items flagged."""
    ev = []
    for o in opex:
        d = o["date"]
        tot = sum((oe.get(u) or {}).get(d, {}).get("total_bn") or 0 for u in oe)
        dl = sum((oe.get(u) or {}).get(d, {}).get("delta_bn") or 0 for u in oe)
        parts = {u: (oe.get(u) or {}).get(d, {}).get("total_bn") for u in oe if (oe.get(u) or {}).get(d)}
        if o["kind"] == "vix":
            ev.append({"date": d, "kind": "opex", "title": "VIX options and futures expire", "size_bn": None,
                       "note": "VIX settles on the morning's S&P 500 option prices", "est": False})
            continue
        ev.append({"date": d, "kind": "opex",
                   "title": ("Quarterly options expiry (stock, index and futures options)" if o["kind"] == "quarterly" else "Monthly options expiry"),
                   "size_bn": r2(tot, 0) if tot else None, "delta_bn": r2(dl, 0) if dl else None, "parts": parts,
                   "note": "open interest expiring that day, S&P 500 index, SPY, QQQ and IWM options, at today's prices", "est": False})
    for e in idx:
        a = idx_assets.get(e["index"]) or {}
        ev.append({"date": e["date"], "kind": "index", "title": e["title"], "size_bn": a.get("aum_bn"),
                   "note": "ETF money tracking %s (%s funds); %s" % (a.get("label", ""), a.get("funds", 0), e["rule"]),
                   "est": False, "aum": True})
    if pension:
        for c in (pension.get("coming_quarter"), pension.get("coming_month")):
            if c:
                ev.append({"date": c["date"], "kind": "pension",
                           "title": "Pension %s-end rebalancing (estimate)" % c["kind"], "size_bn": c.get("usual_bn", c["flow_bn"]), "most_bn": c["flow_bn"],
                           "note": "stocks %+.1f%% vs Treasuries %+.1f%% since the last %s-end, through %s%s" % (
                               c["stocks_pct"], c["bonds_pct"], c["kind"], c["through"],
                               "; all the way back would take $%.0fbn, plans usually trade about %.0f%% of it" % (abs(c["flow_bn"]), pension["traded_share_pct"]) if c.get("usual_bn") is not None else ""), "est": True})
                break
    if buyback and buyback.get("days"):
        ds = buyback["days"]
        peak = max(ds, key=lambda x: x["blackout_pct"] or 0)
        low = min(ds, key=lambda x: x["blackout_pct"] or 0)
        ev.append({"date": peak["date"], "kind": "buyback", "title": "Buyback blackout at its widest (estimate)",
                   "size_bn": peak["bn_per_day"], "note": "%.0f%% of S&P 500 buyback dollars out of the market; about $%.1fbn a day still buying" % (
                       peak["blackout_pct"] or 0, peak["bn_per_day"] or 0), "est": True})
        reopen = next((x for x in ds if x["date"] > peak["date"] and (x["blackout_pct"] or 0) < 30), None)
        if reopen:
            ev.append({"date": reopen["date"], "kind": "buyback", "title": "Buyback window mostly open again (estimate)",
                       "size_bn": reopen["bn_per_day"], "note": "blackout share down to %.0f%%" % (reopen["blackout_pct"] or 0), "est": True})
    ev.sort(key=lambda e: (e["date"], -(abs(e.get("size_bn") or 0))))
    return ev

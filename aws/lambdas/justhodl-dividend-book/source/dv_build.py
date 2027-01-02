"""dv_build - dividend forecasts, ex-date calendar and a dividend discount model for the S&P 500 (Bloomberg BDVD / DDM screens
built for JustHodl, 2026-12-30, on Khalid's "Keep adding all the features from Bloomberg that my system dont have yet").

Pure functions, no I/O, no clock: the handler passes each company's per-payment dividend history (FMP rows: date (ex-date),
paymentDate, declarationDate, adjDividend or dividend, frequency), its price and beta, the risk-free rate and equity premium,
and the day.

Forecast: the next four payments repeat the company's own rhythm (the usual gap between ex-dates) and its last regular amount,
raised by its usual raise in the month it usually raises. A one-off payment far above the regular amount is a special and
is left out of the regular rate.
DDM: two stages, five years at the company's own five-year dividend growth (kept between 0% and 15%), then 4% a year for good;
the discount rate is the 10-year Treasury yield plus beta times the equity risk premium. Beside it, the growth the price
already assumes (the reverse model), which is the more honest read: a value model is a lens, not a tested signal.
"""
from __future__ import annotations

from datetime import date, timedelta

LONG_RUN_G = 0.04
STAGE_YEARS = 5
G_CAP = 0.15
SPECIAL_X = 1.8          # a payment this many times the regular one is a special


def num(x):
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if v == v else None


def d_of(s):
    try:
        return date.fromisoformat(str(s)[:10])
    except (TypeError, ValueError):
        return None


def payments(rows):
    """[(ex_date, amount, pay_date)] oldest first, one per ex-date, split-adjusted amounts"""
    seen = {}
    for r in rows or []:
        if not isinstance(r, dict):
            continue
        d = d_of(r.get("date"))
        a = num(r.get("adjDividend"))
        if a is None:
            a = num(r.get("dividend"))
        if d is None or a is None or a <= 0:
            continue
        seen[d] = (d, a, d_of(r.get("paymentDate")))
    return [seen[k] for k in sorted(seen)]


def median(xs):
    xs = sorted(x for x in xs if x is not None)
    if not xs:
        return None
    n = len(xs)
    return xs[n // 2] if n % 2 else (xs[n // 2 - 1] + xs[n // 2]) / 2


def regular(pays):
    """split payments into regular and special: a payment SPECIAL_X times the median of its neighbours is special"""
    reg, spec = [], []
    for i, p in enumerate(pays):
        near = [q[1] for q in pays[max(0, i - 4):i] + pays[i + 1:i + 5]]
        m = median(near)
        (spec if m and p[1] > SPECIAL_X * m else reg).append(p)
    return reg, spec


def per_year(pays, kind="regular"):
    by = {}
    for d, a, _ in pays:
        by[d.year] = by.get(d.year, 0.0) + a
    return by


def gap_days(reg):
    """usual days between ex-dates over the last two years of regular payments"""
    if len(reg) < 3:
        return None
    last = reg[-1][0]
    gaps = [(reg[i][0] - reg[i - 1][0]).days for i in range(1, len(reg)) if (last - reg[i][0]).days <= 730]
    g = median(gaps)
    return int(round(g)) if g else None


def per_year_count(gap):
    if not gap:
        return None
    for n, lo, hi in ((12, 20, 45), (4, 70, 110), (2, 150, 220), (1, 300, 430)):
        if lo <= gap <= hi:
            return n
    return max(1, round(365 / gap))


def raises(reg):
    """each change in the regular amount: [(ex_date, pct)] (rises and cuts)"""
    out = []
    for i in range(1, len(reg)):
        a, b = reg[i - 1][1], reg[i][1]
        if a > 0 and abs(b / a - 1) > 0.005:
            out.append((reg[i][0], 100.0 * (b / a - 1)))
    return out


def usual_raise(reg, today):
    """the company's usual raise (median of rises in the last five years) and the month it usually comes"""
    rs = [(d, p) for d, p in raises(reg) if (today - d).days <= 5 * 366 and p > 0]
    if not rs:
        return None, None
    months = {}
    for d, _ in rs:
        months[d.month] = months.get(d.month, 0) + 1
    return round(median([p for _, p in rs]), 2), max(months, key=lambda m: (months[m], -m))


def forecast(reg, today, n=4):
    """next n payments: [{ex, amount, raise}]; empty when the rhythm can't be read or the company has stopped paying"""
    gap = gap_days(reg)
    if not gap or not reg:
        return []
    last_d, last_a = reg[-1][0], reg[-1][1]
    if (today - last_d).days > gap * 2.2:
        return []          # missed its rhythm: probably suspended
    pct, month = usual_raise(reg, today)
    last_raise = next((d for d, p in reversed(raises(reg)) if p > 0), None)
    out, d, a = [], last_d, last_a
    while len(out) < n:
        d = d + timedelta(days=gap)
        up = None
        if pct and month and d.month == month and (last_raise is None or (d - last_raise).days > 300):
            a = a * (1 + pct / 100.0)
            up = pct
            last_raise = d
        if d > today:
            out.append({"ex": d.isoformat(), "amount": round(a, 4), "raise": up})
    return out


def cagr(by_year, years, end_year):
    a, b = by_year.get(end_year - years), by_year.get(end_year)
    if not a or not b or a <= 0:
        return None
    return round(100.0 * ((b / a) ** (1.0 / years) - 1), 2)


def streak(by_year, end_year):
    """years in a row the regular annual dividend did not fall (to end_year, the last full year)"""
    n, y = 0, end_year
    while (y - 1) in by_year and y in by_year and by_year[y] >= by_year[y - 1] * 0.995:
        n += 1
        y -= 1
    return n


def cuts_since(by_year, since=1996, end_year=None):
    return [y for y in sorted(by_year) if y > since and (end_year is None or y <= end_year) and (y - 1) in by_year and by_year[y] < by_year[y - 1] * 0.9]


def ddm(d1, r, g1, g2=LONG_RUN_G, years=STAGE_YEARS):
    """value today of a dividend d1 next year growing g1 for `years`, then g2 for good, discounted at r"""
    if d1 is None or d1 <= 0 or r is None or r <= g2 + 0.005:
        return None
    v, d = 0.0, d1
    for t in range(1, years + 1):
        v += d / (1 + r) ** t
        if t < years:
            d *= 1 + g1
    v += d * (1 + g2) / (r - g2) / (1 + r) ** years
    return v


def implied_growth(price, d1, r, g2=LONG_RUN_G, years=STAGE_YEARS):
    """the first-stage growth that makes the model equal the price (bisection between -30% and +60%)"""
    if not price or not d1 or d1 <= 0 or r is None or r <= g2 + 0.005:
        return None
    lo, hi = -0.30, 0.60
    if ddm(d1, r, hi, g2, years) < price:
        return None
    if ddm(d1, r, lo, g2, years) > price:
        return None
    for _ in range(80):
        mid = (lo + hi) / 2
        if ddm(d1, r, mid, g2, years) < price:
            lo = mid
        else:
            hi = mid
    return round(100.0 * (lo + hi) / 2, 2)


def company(t, rows, quote, rf, erp, today):
    pays = payments(rows)
    if not pays:
        return None
    reg, spec = regular(pays)
    if not reg:
        return None
    by = per_year(reg)
    full = today.year - 1
    gap = gap_days(reg)
    nper = per_year_count(gap)
    fc = forecast(reg, today)
    ttm = round(sum(a for d, a, _ in reg if 0 <= (today - d).days < 365), 4)      # declared ex-dates still ahead are not past payouts
    fwd = None
    if fc and nper:
        k = min(nper, len(fc))
        fwd = round(sum(p["amount"] for p in fc[:k]) * nper / k, 4)      # monthly payers: four forecast months scaled to twelve
    price = num((quote or {}).get("price"))
    beta = num((quote or {}).get("beta"))
    g5 = cagr(by, 5, full)
    g10 = cagr(by, 10, full)
    r = None
    if rf is not None and erp is not None:
        b = min(2.0, max(0.5, beta if beta is not None else 1.0))
        r = (rf + b * erp) / 100.0
    g1 = min(G_CAP, max(0.0, (g5 or 0) / 100.0))
    d1 = fwd if fwd else (ttm * (1 + g1) if ttm else None)
    val = ddm(d1, r, g1) if r else None
    pct, month = usual_raise(reg, today)
    years = sorted(y for y in by if y >= 1996 and y <= full)
    return {"t": t, "name": (quote or {}).get("name"), "sector": (quote or {}).get("sector"), "price": price, "beta": beta,
            "freq": nper, "gap": gap, "last": {"ex": reg[-1][0].isoformat(), "amount": round(reg[-1][1], 4), "pay": reg[-1][2].isoformat() if reg[-1][2] else None},
            "ttm": ttm, "fwd": fwd, "yield": round(100.0 * ttm / price, 2) if price and ttm else None, "fwd_yield": round(100.0 * fwd / price, 2) if price and fwd else None,
            "g5": g5, "g10": g10, "streak": streak(by, full), "cuts": cuts_since(by, end_year=full), "raise_pct": pct, "raise_month": month,
            "next": fc, "specials": [[d.isoformat(), round(a, 4)] for d, a, _ in spec if (today - d).days <= 5 * 366],
            "r": round(100.0 * r, 2) if r else None, "ddm": round(val, 2) if val else None,
            "ddm_vs_price": round(100.0 * (val / price - 1), 1) if val and price else None,
            "implied_g": implied_growth(price, d1, r) if r else None,
            "years": [[y, round(by[y], 4), round(100.0 * (by[y] / by[y - 1] - 1), 2) if by.get(y - 1) else None] for y in years]}


def breadth(companies, since=1996):
    """S&P 500 members (today's) by year: how many raised, held and cut the regular annual dividend, and the median change"""
    by = {}
    for c in companies:
        for y, v, ch in c.get("years") or []:
            if ch is None or y < since:
                continue
            b = by.setdefault(y, {"raised": 0, "held": 0, "cut": 0, "ch": []})
            b["raised" if ch > 0.5 else ("cut" if ch < -0.5 else "held")] += 1
            b["ch"].append(ch)
    out = []
    for y in sorted(by):
        b = by[y]
        n = b["raised"] + b["held"] + b["cut"]
        out.append({"y": y, "n": n, "raised": b["raised"], "held": b["held"], "cut": b["cut"], "raised_pct": round(100.0 * b["raised"] / n, 1),
                    "cut_pct": round(100.0 * b["cut"] / n, 1), "median_ch": round(median(b["ch"]), 2)})
    for i, r in enumerate(out):
        if i and out[i - 1]["y"] == r["y"] - 1:
            r["raised_chg"] = round(r["raised_pct"] - out[i - 1]["raised_pct"], 1)
    return out


def calendar(cal_rows, members, today, days=45):
    """coming ex-dates of today's S&P 500 members from the dividends calendar"""
    end = today + timedelta(days=days)
    out = []
    for r in cal_rows or []:
        t = str(r.get("symbol") or "").upper().replace(".", "-")
        d = d_of(r.get("date"))
        if t not in members or d is None or d < today or d > end:
            continue
        out.append({"t": t, "ex": d.isoformat(), "amount": num(r.get("adjDividend")) or num(r.get("dividend")), "pay": str(r.get("paymentDate") or "")[:10] or None,
                    "record": str(r.get("recordDate") or "")[:10] or None, "declared": str(r.get("declarationDate") or "")[:10] or None,
                    "freq": r.get("frequency"), "yield": num(r.get("yield"))})
    out.sort(key=lambda x: (x["ex"], x["t"]))
    return out

"""fc_build - pure rules of the futures curve desk (justhodl-futures-curves). No I/O.

Khalid, 2026-12-23 16:53 UTC: "Also keep adding features and tools and data from bloomberg that my system don't have".
Bloomberg's CTM / FWCV / CCRV screens show each commodity's futures prices by delivery month (the curve). When the nearest
month costs more than the next (backwardation) a holder of futures earns the gap as the contract rolls toward the price of
the nearer one; when it costs less (contango) the holder pays it. The rule tested here was fixed from that reasoning before
any test (no parameter was fitted): hold a market's futures only while its nearest contract is above the next one.

Curves today come from each listed contract's own daily closes. The test runs on the U.S. Energy Information Administration's
daily prices of contracts 1 to 4 for crude oil, heating oil, gasoline and natural gas (1983-2024; EIA stopped publishing them
in April 2024), so it uses prices as they were at the time."""
from __future__ import annotations

import math
from datetime import date

VERSION = "1.0.0"
MON = "FGHJKMNQUVXZ"
MONTH_NAME = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")

# root, exchange suffix on Yahoo, name, group, unit, months that trade (other months are not listed or barely trade)
ROOTS = (
    ("CL", "NYM", "Crude oil (WTI)", "Energy", "$ a barrel", MON),
    ("BZ", "NYM", "Brent crude oil", "Energy", "$ a barrel", MON),
    ("HO", "NYM", "Heating oil (diesel)", "Energy", "$ a gallon", MON),
    ("RB", "NYM", "Gasoline (RBOB)", "Energy", "$ a gallon", MON),
    ("NG", "NYM", "Natural gas", "Energy", "$ per million Btu", MON),
    ("GC", "CMX", "Gold", "Metals", "$ an ounce", "GJMQVZ"),
    ("SI", "CMX", "Silver", "Metals", "$ an ounce", "HKNUZ"),
    ("HG", "CMX", "Copper", "Metals", "$ a pound", "HKNUZ"),
    ("PL", "NYM", "Platinum", "Metals", "$ an ounce", "FJNV"),
    ("PA", "NYM", "Palladium", "Metals", "$ an ounce", "HMUZ"),
    ("ZC", "CBT", "Corn", "Grains", "cents a bushel", "HKNUZ"),
    ("ZW", "CBT", "Wheat (Chicago)", "Grains", "cents a bushel", "HKNUZ"),
    ("KE", "CBT", "Wheat (Kansas City)", "Grains", "cents a bushel", "HKNUZ"),
    ("ZS", "CBT", "Soybeans", "Grains", "cents a bushel", "FHKNQUX"),
    ("ZM", "CBT", "Soybean meal", "Grains", "$ a short ton", "FHKNQUVZ"),
    ("ZL", "CBT", "Soybean oil", "Grains", "cents a pound", "FHKNQUVZ"),
    ("KC", "NYB", "Coffee", "Softs", "cents a pound", "HKNUZ"),
    ("SB", "NYB", "Sugar", "Softs", "cents a pound", "HKNV"),
    ("CC", "NYB", "Cocoa", "Softs", "$ a tonne", "HKNUZ"),
    ("CT", "NYB", "Cotton", "Softs", "cents a pound", "HKNVZ"),
    ("OJ", "NYB", "Orange juice", "Softs", "cents a pound", "FHKNUX"),
    ("LE", "CME", "Live cattle", "Meats", "cents a pound", "GJMQVZ"),
    ("GF", "CME", "Feeder cattle", "Meats", "cents a pound", "FHJKQUVX"),
    ("HE", "CME", "Lean hogs", "Meats", "cents a pound", "GJKMNQVZ"),
)
SEASONAL = {"NG": "heating season", "HO": "heating season", "RB": "driving season", "HE": "summer demand", "LE": "grilling season",
            "ZC": "harvest", "ZS": "harvest", "ZW": "harvest", "KE": "harvest", "SB": "harvest", "CT": "harvest", "KC": "harvest",
            "OJ": "harvest", "CC": "harvest", "GF": "grazing season"}
GROUPS = ("Energy", "Metals", "Grains", "Softs", "Meats")

# EIA daily series for contracts 1-4 (the test); gasoline is regular unleaded to May 2006, RBOB from June 2006
EIA = {
    "CL": {"route": "petroleum/pri/fut", "c": ("RCLC1", "RCLC2", "RCLC3", "RCLC4")},
    "HO": {"route": "petroleum/pri/fut", "c": ("EER_EPD2F_PE1_Y35NY_DPG", "EER_EPD2F_PE2_Y35NY_DPG", "EER_EPD2F_PE3_Y35NY_DPG", "EER_EPD2F_PE4_Y35NY_DPG")},
    "RB": {"route": "petroleum/pri/fut", "c": ("EER_EPMRR_PE1_Y35NY_DPG", "EER_EPMRR_PE2_Y35NY_DPG", "EER_EPMRR_PE3_Y35NY_DPG", "EER_EPMRR_PE4_Y35NY_DPG"),
           "old": ("EER_EPMR_PE1_Y35NY_DPG", "EER_EPMR_PE2_Y35NY_DPG", "EER_EPMR_PE3_Y35NY_DPG", "EER_EPMR_PE4_Y35NY_DPG"), "switch": "2006-06"},
    "NG": {"route": "natural-gas/pri/fut", "c": ("RNGC1", "RNGC2", "RNGC3", "RNGC4")},
}
TEST = ("CL", "HO", "RB", "NG")
ROLL_DAY = 24      # monthly date: the last trading day on or before the 24th, after crude's last trading day (22nd at the latest)
RULE = {"hold_when": "nearest contract above the next one", "fitted": False, "set_before": "2011-01", "kind": "funds"}


def contract_month(code):
    """'CLH27' -> (2027, 3)"""
    m = MON.index(code[-3]) + 1
    return 2000 + int(code[-2:]), m


def label(y, m):
    return "%s %02d" % (MONTH_NAME[m - 1], y % 100)


def candidates(root, months, year, month, span=20):
    """the contract codes to ask for: every month that trades from this month on, span months ahead"""
    out = []
    y, m = year, month
    for _ in range(span + 1):
        if MON[m - 1] in months:
            out.append("%s%s%02d" % (root, MON[m - 1], y % 100))
        m += 1
        if m == 13:
            y, m = y + 1, 1
    return out


def months_between(a, b):
    return (b[0] - a[0]) * 12 + (b[1] - a[1])


def live_contracts(bars, newest):
    """bars: {code: [[date, close, volume], ...]} -> the contracts still trading (a close within 6 days of the newest close
    anywhere on the curve) whose delivery month is still ahead, in delivery order"""
    if not newest:
        return []
    from datetime import date
    ny = date.fromisoformat(newest)
    out = []
    for code, rows in bars.items():
        rows = [r for r in rows if r[1] is not None and r[1] > 0]
        if not rows:
            continue
        last = date.fromisoformat(rows[-1][0])
        y, m = contract_month(code)
        if (ny - last).days <= 6 and (y, m) > (ny.year, ny.month):
            out.append(code)          # a contract in its own delivery month trades thinly and is left off the curve
    return sorted(out, key=contract_month)


def close_on(rows, day):
    """the last close on or before day"""
    best = None
    for d, c, *_ in rows:
        if d <= day and c is not None and c > 0:
            best = c
        elif d > day:
            break
    return best


def ann_gap(p_near, p_far, months):
    """the yearly rate at which the near price sits above the far one: what a holder earns a year from rolling (+) or pays (-)"""
    if not p_near or not p_far or months <= 0:
        return None
    return (p_near / p_far) ** (12.0 / months) - 1


def shape(f1, f2, f12):
    if f1 is None or f2 is None:
        return None
    a = f1 > f2
    b = f12 is None or f1 > f12
    if a and b:
        return "backwardation"
    if not a and (f12 is None or f1 < f12):
        return "contango"
    return "mixed"


def curve_metrics(contracts, price):
    """contracts: codes in delivery order; price: {code: close} -> the curve's reading"""
    pts = [(c, price.get(c)) for c in contracts if price.get(c)]
    if len(pts) < 2:
        return None
    (c1, f1), (c2, f2) = pts[0], pts[1]
    m1, m2 = contract_month(c1), contract_month(c2)
    far = None
    for c, p in pts[1:]:
        g = months_between(m1, contract_month(c))
        if 9 <= g <= 15 and (far is None or abs(g - 12) < abs(far[2] - 12)):
            far = (c, p, g)
    roll = ann_gap(f1, f2, months_between(m1, m2))
    carry = ann_gap(f1, far[1], far[2]) if far else None
    return {"front": c1, "front_label": label(*m1), "f1": f1, "second": c2, "second_label": label(*m2), "f2": f2,
            "roll_yield": roll, "carry_1y": carry, "far": far and far[0], "far_label": far and label(*contract_month(far[0])),
            "f12": far and far[1], "shape": shape(f1, f2, far and far[1]),
            "points": [[label(*contract_month(c)), round(p, 6)] for c, p in pts]}


# ---------------- the test on EIA contracts 1-4 ----------------

def roll_dates(days):
    """days: sorted trading dates -> one date a month: the last trading day on or before the 24th"""
    by = {}
    for d in days:
        if int(d[8:10]) <= ROLL_DAY:
            by[d[:7]] = d
    return [by[k] for k in sorted(by)]


def series_for(market, closes):
    """closes: {series id: {date: value}} -> {date: (c1, c2, c3, c4)} for one market (gasoline joins its two series at the switch)"""
    spec = EIA[market]
    out = {}
    ids = spec["c"]
    old = spec.get("old")
    dates = set(closes.get(ids[0], {})) | set(closes.get(old[0], {}) if old else ())
    for d in dates:
        use = ids if (not old or d[:7] >= spec["switch"]) else old
        row = tuple(closes.get(s, {}).get(d) for s in use)
        if row[0] and row[1]:
            out[d] = row
    return out


def monthly(market, closes):
    """-> [(month, slope c1/c2-1 at the roll date, return of holding contract 2 to the next roll date)]; the contract that is
    second at one roll date is first at the next (every energy contract expires between the 19th and the month's last trading
    day, so the 24th sits after crude's expiry and before heating oil's, gasoline's and gas's)"""
    s = series_for(market, closes)
    days = sorted(s)
    rd = roll_dates(days)
    old = EIA[market].get("old")
    out = []
    for a, b in zip(rd, rd[1:]):
        if old and a[:7] < EIA[market]["switch"] <= b[:7]:
            continue          # the month that crosses from one gasoline contract to the other has no like-for-like return
        c1a, c2a = s[a][0], s[a][1]
        c1b = s[b][0]
        if not (c1a and c2a and c1b):
            continue
        out.append((a[:7], c1a / c2a - 1, c1b / c2a - 1))
    return out


def timing_rows(mon):
    """hold while the nearest contract is above the next (picks [market]) else cash (picks ['cash'], return 0); base = always held"""
    rows = []
    for m, slope, r in mon:
        hold = slope > 0
        rows.append((m, ["hold"] if hold else ["cash"], r if hold else 0.0, r))
    return rows


def pick_rows(mons):
    """each month hold the market whose nearest contract stands furthest above its next; base = all four in equal parts"""
    by = {}
    for mk, mon in mons.items():
        for m, slope, r in mon:
            by.setdefault(m, {})[mk] = (slope, r)
    rows = []
    for m in sorted(by):
        x = by[m]
        if len(x) < 3:
            continue
        best = max(x, key=lambda k: x[k][0])
        rows.append((m, [best], x[best][1], sum(v[1] for v in x.values()) / len(x)))
    return rows


def equal_rows(mons):
    """all four timed in equal parts against all four always held"""
    by = {}
    for mk, mon in mons.items():
        for m, slope, r in mon:
            by.setdefault(m, {})[mk] = (slope, r)
    rows = []
    for m in sorted(by):
        x = by[m]
        if len(x) < 3:
            continue
        held = sorted(k for k in x if x[k][0] > 0)
        r = sum(x[k][1] for k in held) / len(x)
        rows.append((m, held or ["cash"], r, sum(v[1] for v in x.values()) / len(x)))
    return rows


def hit_rates(mon, split="2011-01"):
    """how often the next month's return was above zero after backwardation vs after contango, early and late"""
    def part(xs):
        b = [r for _, s, r in xs if s > 0]
        c = [r for _, s, r in xs if s <= 0]
        f = lambda v: None if not v else {"n": len(v), "up": round(sum(1 for r in v if r > 0) / len(v), 3), "avg": round(sum(v) / len(v), 5)}
        return {"backwardation": f(b), "contango": f(c)}
    return {"early": part([x for x in mon if x[0] < split]), "late": part([x for x in mon if x[0] >= split])}


def slope_history(market, closes):
    """month-end reading of the curve since the data starts: slope c1/c2-1 and c1/c4-1 at the roll date, and the slope a year earlier"""
    s = series_for(market, closes)
    rd = roll_dates(sorted(s))
    out = []
    prev = {}
    for d in rd:
        c = s[d]
        sl = c[0] / c[1] - 1 if c[0] and c[1] else None
        sl4 = c[0] / c[3] - 1 if c[0] and c[3] else None
        yago = prev.get("%04d-%s" % (int(d[:4]) - 1, d[5:7]))
        out.append([d[:7], r5(sl), r5(sl4), r5(c[0]), r5(None if sl is None or yago is None else sl - yago)])
        prev[d[:7]] = sl
    return out


def r5(x):
    return None if x is None or (isinstance(x, float) and math.isnan(x)) else round(x, 5)


def signal_today(metrics):
    """the tested rule read on today's curve"""
    if not metrics or metrics.get("f1") is None or metrics.get("f2") is None:
        return None
    return "hold" if metrics["f1"] > metrics["f2"] else "out"


# ---------------- energy stocks against their 5-year range (Bloomberg's DOE / NRG screens), round 3 ----------------
# Khalid, 2026-12-23: Bloomberg's energy monitor shows U.S. stocks of crude, gasoline, distillate and gas in storage against the
# range of the same week in the last five years. The rule tested (set from reasoning, nothing fitted): hold a market's futures
# while its stocks are below their five-year average for that week (a shortage pays the holder), and the stricter form that
# also wants the curve backwardated (stocks short and the market paying to have barrels now).
STOCKS = {"CL": ("WCESTUS1", "Crude oil, excluding the reserve", "million barrels", 1000.0),
          "RB": ("WGTSTUS1", "Gasoline", "million barrels", 1000.0),
          "HO": ("WDISTUS1", "Distillate (diesel and heating oil)", "million barrels", 1000.0),
          "NG": ("NW2_EPG0_SWO_R48_BCF", "Natural gas in storage (Lower 48)", "billion cubic feet", 1.0)}
PUBLISH_LAG_DAYS = 5     # a week ending Friday is published the next Wednesday


def _d(s):
    return date.fromisoformat(s)


def five_year(series):
    """series: {date: value} weekly -> {date: (value, 5-year average of the same week, 5-year low, 5-year high)} for weeks with
    at least four of the five earlier years found (the same week = that year's reading within six days of the same date)"""
    from datetime import timedelta
    days = sorted(series)
    idx = {d: i for i, d in enumerate(days)}
    out = {}
    for d in days:
        dd = _d(d)
        past = []
        for k in range(1, 6):
            try:
                target = dd.replace(year=dd.year - k)
            except ValueError:            # 29 February
                target = dd.replace(year=dd.year - k, day=28)
            best = None
            for off in (0, -1, 1, -2, 2, -3, 3, -4, 4, -5, 5, -6, 6):
                c = (target + timedelta(days=off)).isoformat()
                if c in idx and c[:4] == target.isoformat()[:4]:     # that year's reading, never the next year's
                    best = series[c]
                    break
            if best is not None:
                past.append(best)
        if len(past) >= 4:
            out[d] = (series[d], sum(past) / len(past), min(past), max(past))
    return out


def surplus_at(fy, day):
    """the newest published reading on `day`: (week, surplus against the 5-year average) or None"""
    from datetime import timedelta
    cut = (_d(day) - timedelta(days=PUBLISH_LAG_DAYS)).isoformat()
    best = None
    for d in fy:
        if d <= cut and (best is None or d > best):
            best = d
    if best is None or (_d(day) - _d(best)).days > 21:
        return None
    v, avg, lo, hi = fy[best]
    return best, v / avg - 1


def stock_rows(mon, fy, need_back=False):
    """mon from monthly(); hold while stocks are below their 5-year average (and, with need_back, contract 1 above contract 2)"""
    weeks = sorted(fy)
    rows = []
    for m, slope, r in mon:
        rd = _roll_day_of(m)
        s = _surplus_fast(weeks, fy, rd)
        if s is None:
            continue
        hold = s < 0 and (slope > 0 if need_back else True)
        rows.append((m, ["hold"] if hold else ["cash"], r if hold else 0.0, r))
    return rows


def _roll_day_of(m):
    return m + "-%02d" % ROLL_DAY


def _surplus_fast(weeks, fy, day):
    import bisect
    from datetime import timedelta
    cut = (_d(day) - timedelta(days=PUBLISH_LAG_DAYS)).isoformat()
    i = bisect.bisect_right(weeks, cut) - 1
    if i < 0:
        return None
    w = weeks[i]
    if (_d(day) - _d(w)).days > 21:
        return None
    v, avg, lo, hi = fy[w]
    return v / avg - 1


def stock_hits(mon, fy, split="2011-01"):
    """how often the next month's return was above zero when stocks were below their 5-year average vs above it"""
    weeks = sorted(fy)
    tagged = []
    for m, s, r in mon:
        sp = _surplus_fast(weeks, fy, _roll_day_of(m))
        if sp is not None:
            tagged.append((m, sp, r))
    f = lambda v: None if not v else {"n": len(v), "up": round(sum(1 for r in v if r > 0) / len(v), 3), "avg": round(sum(v) / len(v), 5)}

    def part(xs):
        return {"below": f([r for _, sp, r in xs if sp < 0]), "above": f([r for _, sp, r in xs if sp >= 0])}
    return {"early": part([x for x in tagged if x[0] < split]), "late": part([x for x in tagged if x[0] >= split])}


def stock_today(series):
    """the newest week, its value, the 5-year average, low and high of that week, and this year's path against the 5-year
    band by week of the year (for the chart)"""
    fy = five_year(series)
    if not fy:
        return None
    last = max(fy)
    v, avg, lo, hi = fy[last]
    yr = last[:4]
    band = []
    for d in sorted(fy):
        if d[:4] == yr or (d > "%04d-%s" % (int(yr) - 1, last[5:]) ):
            x = fy[d]
            band.append([d, r5(x[0]), r5(x[1]), r5(x[2]), r5(x[3])])
    return {"week": last, "value": v, "avg5": avg, "lo5": lo, "hi5": hi, "surplus": v / avg - 1, "band": band[-53:]}


def combine(rows_by_market):
    """several markets' timing rows -> one row a month: the average of each market's result (cash counts as 0) against the
    average of always holding each, months with at least three markets"""
    by = {}
    for mk, rows in rows_by_market.items():
        for m, picks, r, base in rows:
            by.setdefault(m, []).append((mk, picks, r, base))
    out = []
    for m in sorted(by):
        x = by[m]
        if len(x) < 3:
            continue
        held = sorted(mk for mk, p, _, _ in x if p != ["cash"])
        out.append((m, held or ["cash"], sum(v[2] for v in x) / len(x), sum(v[3] for v in x) / len(x)))
    return out

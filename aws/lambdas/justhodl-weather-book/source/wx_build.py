"""wx_build - US heating and cooling demand from NOAA's Climate Prediction Center weighted degree days (Bloomberg WETR for
JustHodl, 2026-12-30, on Khalid's "Keep adding all the features from Bloomberg that my system dont have yet").

Pure functions, no I/O, no clock. Input files (CPC daily_data/<year>/<Weights>.<Kind>.txt, public domain):
  Product / Regions / Weights header lines, then "Region|YYYYMMDD|YYYYMMDD|..." and one row per census division (1-9) and CONUS.
Weights used: UtilityGas.Heating (heating days weighted by homes that heat with gas: what moves natural gas demand),
Population.Heating and Population.Cooling (what moves power demand).
Normal = the same calendar days averaged over the previous ten years (and thirty for the long view), so it moves with the climate
the way gas traders' normals do. A winter runs July 1 to June 30.
"""
from __future__ import annotations

from datetime import date, timedelta

DIVISIONS = {"CONUS": "United States (lower 48)", "1": "New England", "2": "Middle Atlantic", "3": "East North Central",
             "4": "West North Central", "5": "South Atlantic", "6": "East South Central", "7": "West South Central",
             "8": "Mountain", "9": "Pacific"}
ORDER = ["CONUS", "1", "2", "3", "4", "5", "6", "7", "8", "9"]
SERIES = {"gas": "UtilityGas.Heating", "hdd": "Population.Heating", "cdd": "Population.Cooling"}


def parse(text):
    """CPC table -> {region: {YYYY-MM-DD: value}}"""
    out, dates = {}, None
    for line in (text or "").splitlines():
        if "|" not in line:
            continue
        cells = [c.strip() for c in line.split("|")]
        if cells[0].lower() == "region":
            dates = ["%s-%s-%s" % (c[:4], c[4:6], c[6:8]) for c in cells[1:] if len(c) == 8 and c.isdigit()]
            continue
        if dates is None or not cells[0]:
            continue
        row = {}
        for d, v in zip(dates, cells[1:]):
            try:
                x = float(v)
            except ValueError:
                continue
            if x >= -1:            # CPC marks a missing day with -9999 or similar
                row[d] = x
        out[cells[0]] = row
    return out


def merge(years):
    """[{region: {day: v}}] -> {region: {day: v}}"""
    out = {}
    for y in years:
        for reg, row in (y or {}).items():
            out.setdefault(reg, {}).update(row)
    return out


def d_of(s):
    return date.fromisoformat(s)


def normal(series, day, years=10):
    """average of the same calendar day over the `years` years before `day`'s year (Feb 29 uses Feb 28)"""
    vals = []
    for k in range(1, years + 1):
        y = day.year - k
        try:
            dd = day.replace(year=y)
        except ValueError:
            dd = date(y, 2, 28)
        v = series.get(dd.isoformat())
        if v is not None:
            vals.append(v)
    return sum(vals) / len(vals) if len(vals) >= max(3, years // 2) else None


def window(series, start, end, years=10):
    """sum of actual and normal over [start, end] (days with both) and the same days a year before"""
    act = nor = prev = 0.0
    n = 0
    d = start
    while d <= end:
        a, b = series.get(d.isoformat()), normal(series, d, years)
        try:
            p = series.get(d.replace(year=d.year - 1).isoformat())
        except ValueError:
            p = None
        if a is not None and b is not None:
            act += a
            nor += b
            prev += p or 0.0
            n += 1
        d += timedelta(days=1)
    if not n:
        return None
    return {"days": n, "actual": round(act, 1), "normal": round(nor, 1), "last_year": round(prev, 1),
            "vs_normal": round(100.0 * (act / nor - 1), 1) if nor > 0 else None, "vs_last_year": round(100.0 * (act / prev - 1), 1) if prev > 0 else None}


def season_start(day, kind):
    """heating winters run July 1 to June 30; cooling summers run January 1 to December 31"""
    if kind == "cdd":
        return date(day.year, 1, 1)
    return date(day.year if day.month >= 7 else day.year - 1, 7, 1)


def last_day(series):
    ks = [k for k, v in series.items() if v is not None]
    return d_of(max(ks)) if ks else None


def months(series, since=1996, years=10):
    """[[YYYY-MM, actual, normal, vs normal %, vs a year before %]] for whole months since `since`"""
    by = {}
    for k, v in series.items():
        if int(k[:4]) < since - 1:
            continue
        by.setdefault(k[:7], []).append((k, v))
    out = []
    for m in sorted(by):
        if int(m[:4]) < since:
            continue
        days = by[m]
        y, mo = int(m[:4]), int(m[5:7])
        full = (date(y + (mo == 12), mo % 12 + 1, 1) - date(y, mo, 1)).days
        if len(days) < full:
            continue
        act = sum(v for _, v in days)
        nors = [normal(series, d_of(k), years) for k, _ in days]
        nor = sum(x for x in nors if x is not None) if all(x is not None for x in nors) else None
        pm = "%04d-%02d" % (y - 1, mo)
        prev = sum(v for _, v in by.get(pm, [])) if by.get(pm) else None
        out.append([m, round(act, 1), round(nor, 1) if nor else None, round(100.0 * (act / nor - 1), 1) if nor else None,
                    round(100.0 * (act / prev - 1), 1) if prev else None])
    return out


def winters(series, since=1996, years=10):
    """each heating winter (Jul-Jun) total against its normal: [[label, actual, normal, vs normal %]]"""
    out = []
    end = last_day(series)
    if not end:
        return out
    for y in range(since, end.year + 1):
        s, e = date(y, 7, 1), min(date(y + 1, 6, 30), end)
        if s > end:
            break
        w = window(series, s, e, years)
        if w:
            out.append(["%d/%02d" % (y, (y + 1) % 100), w["actual"], w["normal"], w["vs_normal"], e.isoformat() if e < date(y + 1, 6, 30) else None])
    return out


def forecast_window(fc, series, years=10):
    """CPC's next days against normal: fc = {day: value} for one region"""
    if not fc:
        return None
    act = nor = 0.0
    n = 0
    for k in sorted(fc):
        b = normal(series, d_of(k), years)
        if b is None:
            continue
        act += fc[k]
        nor += b
        n += 1
    if not n:
        return None
    return {"days": n, "from": min(fc), "to": max(fc), "forecast": round(act, 1), "normal": round(nor, 1), "vs_normal": round(100.0 * (act / nor - 1), 1) if nor > 0 else None}


def gas_link(gas_months, price_months, start_month=11, end_month=3):
    """winter months (Nov-Mar): how gas-weighted heating days against normal went with the month's change in the Henry Hub price.
    price_months = {YYYY-MM: average price}. Returns the correlation and how often a colder-than-normal month saw prices rise."""
    import math
    pts = []
    for m, act, nor, vsn, _ in gas_months:
        mo = int(m[5:7])
        if vsn is None or not (mo >= start_month or mo <= end_month):
            continue
        y, mm = int(m[:4]), int(m[5:7])
        pm = "%04d-%02d" % (y - (mm == 1), (mm - 2) % 12 + 1)
        a, b = price_months.get(m), price_months.get(pm)
        if a and b:
            pts.append((vsn, 100.0 * (a / b - 1)))
    if len(pts) < 20:
        return None
    n = len(pts)
    mx, my = sum(x for x, _ in pts) / n, sum(y for _, y in pts) / n
    sxx = sum((x - mx) ** 2 for x, _ in pts)
    syy = sum((y - my) ** 2 for _, y in pts)
    sxy = sum((x - mx) * (y - my) for x, y in pts)
    cold = [y for x, y in pts if x >= 10]
    warm = [y for x, y in pts if x <= -10]
    avg = lambda xs: round(sum(xs) / len(xs), 1) if xs else None
    return {"n": n, "corr": round(sxy / math.sqrt(sxx * syy), 3) if sxx > 0 and syy > 0 else None,
            "cold_n": len(cold), "cold_up": round(100.0 * sum(1 for y in cold if y > 0) / len(cold)) if cold else None, "cold_avg": avg(cold),
            "warm_n": len(warm), "warm_up": round(100.0 * sum(1 for y in warm if y > 0) / len(warm)) if warm else None, "warm_avg": avg(warm),
            "all_up": round(100.0 * sum(1 for _, y in pts if y > 0) / n), "all_avg": avg([y for _, y in pts])}


def daily_view(series, end, days=120, years=10):
    """the last `days` days: [[day, actual, normal]] for the chart"""
    out = []
    d = end - timedelta(days=days - 1)
    while d <= end:
        a = series.get(d.isoformat())
        b = normal(series, d, years)
        out.append([d.isoformat(), a, round(b, 1) if b is not None else None])
        d += timedelta(days=1)
    return out


def build(data, fc, prices, today):
    """data = {kind: {region: {day: v}}} for kind in gas/hdd/cdd; fc the same for CPC's forecast days; prices {YYYY-MM: avg}"""
    out = {"regions": [], "kinds": {"gas": "Heating days weighted by gas-heated homes", "hdd": "Heating days weighted by population", "cdd": "Cooling days weighted by population"}}
    for reg in ORDER:
        row = {"r": reg, "n": DIVISIONS[reg]}
        for kind in ("gas", "hdd", "cdd"):
            s = (data.get(kind) or {}).get(reg) or {}
            end = last_day(s)
            if not end:
                continue
            k = {"last": end.isoformat(),
                 "week": window(s, end - timedelta(days=6), end),
                 "month": window(s, end - timedelta(days=29), end),
                 "season": window(s, season_start(end, kind), end),
                 "next": forecast_window(((fc or {}).get(kind) or {}).get(reg), s)}
            if reg == "CONUS":
                k["months"] = months(s)
                k["daily"] = daily_view(s, end)
                if kind != "cdd":
                    k["winters"] = winters(s)
            row[kind] = k
        out["regions"].append(row)
    us = next((r for r in out["regions"] if r["r"] == "CONUS"), {})
    if us.get("gas") and prices:
        out["gas_price_link"] = gas_link(us["gas"].get("months") or [], prices)
    return out

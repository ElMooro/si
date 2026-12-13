"""ar_core - pure arithmetic for the cross-asset returns monitor and the currency matrix (no I/O).

Series are lists of (YYYY-MM-DD, close) sorted by date. A period return is the close on the last day against the close
on the last day at or before the period's start (calendar windows, like Bloomberg's TRAY and Koyfin's returns grids).
Multi-year returns are annualised. A year's return needs a close at or before the last trading day of the year before
and one in the year itself; a partial first year is left blank.
"""
from __future__ import annotations

from bisect import bisect_right
from datetime import date, timedelta
import math

PERIODS = [("1d", "1 day"), ("1w", "1 week"), ("1m", "1 month"), ("3m", "3 months"), ("6m", "6 months"), ("ytd", "Year to date"),
           ("1y", "1 year"), ("3y", "3 years a year"), ("5y", "5 years a year"), ("10y", "10 years a year")]
YEARS_OF = {"3y": 3, "5y": 5, "10y": 10}


def clean(rows):
    out = {}
    for r in rows or []:
        try:
            d, v = r[0], float(r[1])
            date.fromisoformat(str(d)[:10])
        except Exception:  # noqa: BLE001
            continue
        if not math.isfinite(v) or v <= 0:
            continue
        out[str(d)[:10]] = v
    return sorted(out.items())


def _start_for(period, last):
    d = date.fromisoformat(last)
    if period == "1w":
        return d - timedelta(days=7)
    if period == "1m":
        return _months_back(d, 1)
    if period == "3m":
        return _months_back(d, 3)
    if period == "6m":
        return _months_back(d, 6)
    if period == "ytd":
        return date(d.year - 1, 12, 31)
    if period in ("1y", "3y", "5y", "10y"):
        n = 1 if period == "1y" else YEARS_OF[period]
        try:
            return d.replace(year=d.year - n)
        except ValueError:
            return d.replace(year=d.year - n, day=28)
    return None


def _months_back(d, n):
    y, m = d.year, d.month - n
    while m <= 0:
        m += 12
        y -= 1
    last = [31, 29 if (y % 4 == 0 and (y % 100 != 0 or y % 400 == 0)) else 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31][m - 1]
    return date(y, m, min(d.day, last))


def value_at(series, day):
    """close on the last day at or before `day` (None when the series starts later)."""
    dates = [x[0] for x in series]
    i = bisect_right(dates, day.isoformat() if isinstance(day, date) else day) - 1
    return series[i] if i >= 0 else None


def period_returns(series, last=None):
    """{period: percent} from the series' last close (or the close at `last`)."""
    s = series
    if not s:
        return {}
    end = value_at(s, last) if last else s[-1]
    if not end:
        return {}
    out = {}
    if len(s) >= 2:
        i = [x[0] for x in s].index(end[0])
        if i >= 1:
            out["1d"] = round((end[1] / s[i - 1][1] - 1) * 100, 2)
    for p, _ in PERIODS[1:]:
        st = _start_for(p, end[0])
        a = value_at(s, st)
        if not a or a[0] < s[0][0] or (date.fromisoformat(end[0]) - date.fromisoformat(a[0])).days < (date.fromisoformat(end[0]) - st).days - 7:
            continue
        r = end[1] / a[1] - 1
        if p in YEARS_OF:
            r = (1 + r) ** (1.0 / YEARS_OF[p]) - 1
        out[p] = round(r * 100, 2)
    return out


def from_high(series, days=365):
    if not series:
        return None
    end = date.fromisoformat(series[-1][0])
    win = [v for d, v in series if date.fromisoformat(d) >= end - timedelta(days=days)]
    return round((series[-1][1] / max(win) - 1) * 100, 2) if win else None


def vs_average(series, n=200):
    if len(series) < n:
        return None
    avg = sum(v for _, v in series[-n:]) / n
    return round((series[-1][1] / avg - 1) * 100, 2)


def month_ends(series, since="1995-12-01"):
    """[(YYYY-MM, close)] the last close of each month from `since`."""
    out = {}
    for d, v in series:
        if d >= since:
            out[d[:7]] = v
    return sorted(out.items())


def year_returns(series, first=1996, last=None):
    """{year: percent} calendar-year returns; a year needs the close before it starts."""
    me = month_ends(series, since="1900-01-01")
    by = dict(me)
    out = {}
    last = last or (int(series[-1][0][:4]) if series else first)
    for y in range(first, last + 1):
        a = by.get("%d-12" % (y - 1))
        b = by.get("%d-12" % y) if y < last else (series[-1][1] if series and series[-1][0][:4] == str(y) else None)
        if a and b:
            out[y] = round((b / a - 1) * 100, 2)
    return out


def splice(primary, backfill):
    """primary series, extended back in time by the backfill's moves (scaled to meet at the primary's first day)."""
    if not primary:
        return backfill[:], ("backfill" if backfill else None)
    if not backfill or backfill[0][0] >= primary[0][0]:
        return primary[:], None
    a = value_at(backfill, primary[0][0])
    if not a:
        return primary[:], None
    k = primary[0][1] / a[1]
    head = [(d, v * k) for d, v in backfill if d < primary[0][0]]
    return head + primary, head[-1][0] if head else None


def year_change(monthly):
    """[(YYYY-MM, percent)] change from the same month a year before."""
    by = dict(monthly)
    out = []
    for m, v in monthly:
        y, mm = int(m[:4]), m[5:]
        prev = by.get("%d-%s" % (y - 1, mm))
        if prev:
            out.append((m, round((v / prev - 1) * 100, 2)))
    return out


def max_drawdown(monthly):
    peak, worst = None, 0.0
    for _, v in monthly:
        peak = v if peak is None or v > peak else peak
        worst = min(worst, v / peak - 1)
    return round(worst * 100, 1)


def ann_vol(series, days=252):
    s = series[-(days + 1):]
    if len(s) < 40:
        return None
    r = [math.log(s[i][1] / s[i - 1][1]) for i in range(1, len(s))]
    m = sum(r) / len(r)
    sd = math.sqrt(sum((x - m) ** 2 for x in r) / (len(r) - 1))
    return round(sd * math.sqrt(252) * 100, 1)


# ---------------------------------------------------------------- currencies

def usd_value(pair_series, pair):
    """dollars for one unit of the non-dollar currency, from a XXXUSD or USDXXX series."""
    if pair.endswith("USD") and not pair.startswith("USD"):
        return pair_series[:]
    return [(d, 1.0 / v) for d, v in pair_series]


def align(series_by_ccy, day):
    """{ccy: dollar value on `day` (last close at or before)}; None when the series has not started."""
    out = {}
    for c, s in series_by_ccy.items():
        a = value_at(s, day)
        out[c] = a[1] if a else None
    return out


def cross(v_base, v_quote):
    """how many units of the quote currency one unit of the base buys."""
    if not v_base or not v_quote:
        return None
    return v_base / v_quote


def strength(changes_vs_usd, ccys):
    """each currency's average change against every other one in the list (percent), the dollar included."""
    vals = {c: changes_vs_usd.get(c) for c in ccys}
    out = {}
    for c in ccys:
        if vals.get(c) is None:
            continue
        rs = []
        for o in ccys:
            if o == c or vals.get(o) is None:
                continue
            rs.append(((1 + vals[c] / 100) / (1 + vals[o] / 100) - 1) * 100)
        if rs:
            out[c] = round(sum(rs) / len(rs), 2)
    return out

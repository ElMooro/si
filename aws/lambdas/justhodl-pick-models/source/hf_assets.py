"""hf_assets - the picking models funds use across ETFs, countries, commodities and government bonds.

Pure functions, no I/O. Month-end series are {month_end: value}. Every model reads only month ends up to the day it picks.

Models:
  sector rotation   the 11 S&P sector funds ranked by 12-1 momentum; hold the top three (Moskowitz and Grinblatt 1999)
  dual momentum     Antonacci's global equities momentum (2012): hold US or non-US stocks, whichever rose more over 12
                    months, but only while that beat bills; otherwise hold bonds
  country picking   world stock markets in dollars ranked by 12-1 momentum and by value read as the 5-year fall
                    (Asness, Moskowitz and Pedersen 2013, "Value and momentum everywhere")
  commodity picking commodities ranked by 12-1 momentum and by the 5-year fall (same paper); the front-month price
                    is used, so the roll yield of the futures curve is not in it
  bond picking      government 10-year bonds of 18 countries ranked by carry (10-year minus 3-month yield), value
                    (yield above its own 5-year average) and momentum (last 12 months' excess return); returns are
                    rebuilt from yields in local currency over local cash, so currency moves are left out
"""
from __future__ import annotations

from hf_stock import month_end, shift

SECTORS = ["XLK", "XLF", "XLV", "XLY", "XLI", "XLP", "XLE", "XLU", "XLB", "XLRE", "XLC"]
SECTOR_NAMES = {"XLK": "Technology", "XLF": "Financials", "XLV": "Health care", "XLY": "Consumer discretionary",
                "XLI": "Industrials", "XLP": "Consumer staples", "XLE": "Energy", "XLU": "Utilities", "XLB": "Materials",
                "XLRE": "Real estate", "XLC": "Communication"}
# stock market index -> (name, currency pair, how the pair is quoted, yearly dividend added when the index is price-only)
COUNTRIES = {
    "^GSPC": ("United States", None, None, 0.019), "^FTSE": ("United Kingdom", "GBPUSD", "usd_per", 0.035),
    "^GDAXI": ("Germany", "EURUSD", "usd_per", 0.0), "^FCHI": ("France", "EURUSD", "usd_per", 0.028),
    "^N225": ("Japan", "USDJPY", "per_usd", 0.017), "^HSI": ("Hong Kong", None, None, 0.033),
    "^GSPTSE": ("Canada", "USDCAD", "per_usd", 0.027), "^AXJO": ("Australia", "AUDUSD", "usd_per", 0.04),
    "^KS11": ("South Korea", "USDKRW", "per_usd", 0.017), "^SSMI": ("Switzerland", "USDCHF", "per_usd", 0.028),
    "^BVSP": ("Brazil", "USDBRL", "per_usd", 0.0), "^MXX": ("Mexico", "USDMXN", "per_usd", 0.0),
    "^IBEX": ("Spain", "EURUSD", "usd_per", 0.035), "FTSEMIB.MI": ("Italy", "EURUSD", "usd_per", 0.035),
    "000001.SS": ("China", "USDCNY", "per_usd", 0.02), "^NSEI": ("India", "USDINR", "per_usd", 0.013),
    "^TWII": ("Taiwan", "DEXTAUS", "per_usd", 0.03),
}
COMMODITIES = {"GCUSD": "Gold", "SIUSD": "Silver", "PLUSD": "Platinum", "PAUSD": "Palladium", "HGUSD": "Copper",
               "CLUSD": "Crude oil (WTI)", "BZUSD": "Brent", "NGUSD": "Natural gas", "HOUSD": "Heating oil",
               "RBUSD": "Gasoline", "ZCUSX": "Corn", "ZSUSX": "Soybeans", "KEUSX": "Wheat", "KCUSX": "Coffee",
               "SBUSX": "Sugar", "CCUSD": "Cocoa", "CTUSX": "Cotton", "LEUSX": "Live cattle"}
BOND_CC = {"US": "United States", "DE": "Germany", "GB": "United Kingdom", "JP": "Japan", "CA": "Canada", "AU": "Australia",
           "FR": "France", "IT": "Italy", "ES": "Spain", "NL": "Netherlands", "SE": "Sweden", "CH": "Switzerland",
           "NZ": "New Zealand", "NO": "Norway", "DK": "Denmark", "BE": "Belgium", "AT": "Austria", "KR": "South Korea",
           "IE": "Ireland", "PT": "Portugal"}
DURATION = 7.5


def monthly(rows, until):
    """[[date, value]] (daily or month-end) -> {calendar month end: last value}, finished months only."""
    out = {}
    for r in rows or []:
        try:
            d, v = str(r[0])[:10], float(r[1])
        except (TypeError, ValueError, IndexError):
            continue
        if v is None:
            continue
        me = month_end(d)
        if me <= until:
            out[me] = v
    return out


def rets(m):
    out = {}
    for d, v in m.items():
        p = m.get(shift(d, -1))
        if p and p > 0 and v > 0:
            out[d] = v / p - 1
    return out


def back(m, d, k):
    return m.get(shift(d, -k))


def mom12_1(m, d):
    a, b = back(m, d, 12), back(m, d, 1)
    return None if not a or not b else b / a - 1


def mom12(m, d):
    a, b = back(m, d, 12), m.get(d)
    return None if not a or not b else b / a - 1


def rev60(m, d):
    """Value read from prices: minus the change over the five years to a year ago (cheap after a long fall)."""
    a, b = back(m, d, 60), back(m, d, 12)
    return None if not a or not b else -(b / a - 1)


def in_usd(px, fx, quote, div_yield):
    """Local index -> dollar total-return-ish index (dividends added monthly where the index is price-only)."""
    out, level, prev = {}, None, None
    for d in sorted(px):
        v = px[d]
        if fx is not None:
            f = fx.get(d)
            if not f:
                continue
            v = v * f if quote == "usd_per" else v / f
        if prev is None:
            level = 100.0
        else:
            level *= (v / prev) * (1 + div_yield / 12)
        out[d] = level
        prev = v
    return out


def panel_from(series, days, signals, min_hist=13):
    """{day: {key: {"sig": {...}, "f1", "f3", "f12"}}} from {key: month-end levels}."""
    panel = {}
    for d in days:
        month = {}
        for k, m in series.items():
            if d not in m or back(m, d, min_hist - 1) is None:
                continue
            sig = {name: fn(m, d) for name, fn in signals.items()}
            row = {"sig": sig}
            for h, n in (("f1", 1), ("f3", 3), ("f12", 12)):
                e = m.get(shift(d, n))
                row[h] = None if not e else e / m[d] - 1
            month[k] = row
        panel[d] = month
    return panel


def bond_levels(y10, y3m):
    """Excess-return level of a 10-year government bond over local cash, rebuilt from month-end yields (percent):
    a month earns last month's yield, loses duration x the yield rise, and pays last month's cash rate."""
    out, level, prev = {}, 100.0, None
    for d in sorted(y10):
        y = y10[d]
        c = y3m.get(d)
        if prev is not None and prev[1] is not None:
            r = prev[0] / 1200.0 - DURATION * (y - prev[0]) / 100.0 - prev[1] / 1200.0
            level *= 1 + r
        out[d] = level
        prev = (y, c if c is not None else (prev[1] if prev else None))
    return out


def bond_signals(y10, y3m, levels):
    def carry(m, d):
        a = y10.get(d)
        b = None
        for k in range(0, 4):           # a short rate published up to three months late is carried forward; an older one is no reading
            b = y3m.get(shift(d, -k))
            if b is not None:
                break
        return None if a is None or b is None else a - b

    def value(m, d):
        hist = [y10.get(shift(d, -k)) for k in range(0, 60)]
        hist = [x for x in hist if x is not None]
        return None if len(hist) < 48 or y10.get(d) is None else y10[d] - sum(hist) / len(hist)
    return carry, value


def bond_from_yields(yields, maturity):
    """Total-return level of a constant-maturity Treasury rebuilt from month-end yields (percent)."""
    out, idx, prev = [], 100.0, None
    for d, y in yields:
        if y is None:
            continue
        if prev is not None:
            c = prev / 100.0
            n = int(round((maturity - 1 / 12) * 2))
            r = y / 100.0 / 2
            price = 1.0 if n <= 0 or r <= -0.99 else sum((c / 2) / (1 + r) ** k for k in range(1, n + 1)) + 1 / (1 + r) ** n
            idx *= 1 + price - 1 + c / 12
        out.append((d, idx))
        prev = y
    return out


def gem(us, intl, bonds, cash, days, look=12):
    """Global equities momentum, monthly: [(day, holding, return next month)]; the holding is chosen at `day`."""
    out = []
    for d in days:
        n = shift(d, 1)
        a, b = mom12(us, d), mom12(intl, d)
        c = 1.0
        for k in range(look):
            c *= 1 + cash.get(shift(d, -k), 0.0)
        if a is None or b is None or n not in us or n not in intl or n not in bonds:
            continue
        if max(a, b) > c - 1:
            pick = "us" if a >= b else "intl"
        else:
            pick = "bonds"
        src = {"us": us, "intl": intl, "bonds": bonds}[pick]
        out.append((d, pick, src[n] / src[d] - 1))
    return out

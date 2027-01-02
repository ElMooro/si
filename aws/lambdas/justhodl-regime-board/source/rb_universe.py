"""What the regime board ranks, where each price comes from, and how the years before an ETF listed are covered.

Every row is a real, investable price series: an ETF, or before it listed, a long-lived mutual fund holding the
same kind of asset (dividends reinvested; an index fund where FMP still serves one, else the oldest broad fund of
that kind), switched over at the first month the ETF has a whole month's return. No
row is carried back with a fitted stand-in. Rows with no fund before the ETF simply start when the ETF started.
"""
from __future__ import annotations

import math

# sym shown, name, class, chain [(source symbol, first month it may be used)]
ASSET_CLASSES = [
    ("SPY", "S&P 500", "US stocks", [("SPY", "1993-02")]),
    ("QQQ", "Nasdaq 100", "US stocks", [("QQQ", "1999-04")]),
    ("IWM", "US small caps", "US stocks", [("NAESX", "1990-01"), ("IWM", "2000-06")]),
    ("IJH", "US mid caps", "US stocks", [("IJH", "2000-06")]),
    ("EFA", "Developed markets outside the US", "World stocks", [("VTMGX", "1999-09"), ("EFA", "2001-09")]),
    ("VGK", "Europe", "World stocks", [("FIEUX", "1987-01"), ("VEURX", "1990-07"), ("VGK", "2005-04")]),
    ("EWJ", "Japan", "World stocks", [("EWJ", "1996-04")]),
    ("EEM", "Emerging markets", "World stocks", [("FEMKX", "1991-01"), ("VEIEX", "1994-06"), ("EEM", "2003-05")]),
    ("FXI", "China large caps", "World stocks", [("FXI", "2004-11")]),
    ("SHY", "Treasuries 1-3 years", "Bonds", [("VFISX", "1991-11"), ("SHY", "2002-08")]),
    ("IEF", "Treasuries 7-10 years", "Bonds", [("VFITX", "1991-11"), ("IEF", "2002-08")]),
    ("TLT", "Treasuries 20+ years", "Bonds", [("VUSTX", "1990-01"), ("TLT", "2002-08")]),
    ("TIP", "Inflation-protected Treasuries", "Bonds", [("VIPSX", "2000-07"), ("TIP", "2004-01")]),
    ("LQD", "Investment-grade company bonds", "Bonds", [("VFICX", "1993-11"), ("LQD", "2002-08")]),
    ("HYG", "High-yield company bonds", "Bonds", [("VWEHX", "1990-01"), ("HYG", "2007-05")]),
    ("EMB", "Emerging-market dollar bonds", "Bonds", [("EMB", "2008-01")]),
    ("GCUSD", "Gold", "Commodities", [("GCUSD", "1990-01")]),
    ("SIUSD", "Silver", "Commodities", [("SIUSD", "1990-01")]),
    ("HGUSD", "Copper", "Commodities", [("HGUSD", "1990-01")]),
    ("CLUSD", "Crude oil", "Commodities", [("CLUSD", "1990-01")]),
    ("DBC", "Commodity basket", "Commodities", [("PCRIX", "2002-08"), ("DBC", "2006-03")]),
    ("VNQ", "US real estate (REITs)", "Real estate", [("FRESX", "1987-01"), ("VGSIX", "1996-06"), ("VNQ", "2004-10")]),
    ("DX-Y.NYB", "US dollar index", "Currencies", [("DX-Y.NYB", "1990-01")]),
    ("BTCUSD", "Bitcoin", "Crypto", [("BTCUSD", "2014-01")]),
    ("ETHUSD", "Ether", "Crypto", [("ETHUSD", "2017-01")]),
]
# prices (no dividends): futures fronts, spot metals, the dollar index and coins
PRICE_SERIES = {"GCUSD", "SIUSD", "HGUSD", "CLUSD", "DX-Y.NYB", "BTCUSD", "ETHUSD"}
# funds used only to cover the years before an ETF listed (read from this engine's own bank)
FUNDS_BEFORE_ETFS = sorted({s for _, _, _, ch in ASSET_CLASSES for s, _ in ch[:-1]})

SECTORS = [
    ("XLK", "Technology"), ("XLC", "Communication services"), ("XLY", "Consumer discretionary"), ("XLF", "Financials"),
    ("XLV", "Health care"), ("XLI", "Industrials"), ("XLP", "Consumer staples"), ("XLE", "Energy"), ("XLB", "Materials"),
    ("XLU", "Utilities"), ("XLRE", "Real estate"),
]

# Kenneth French's 12 industries (value-weighted US stocks, monthly since 1926) and the fund that holds each
FRENCH = [
    ("NoDur", "Consumer staples (food, tobacco, household goods)", "XLP"),
    ("Durbl", "Durable goods (cars, appliances)", "XLY"),
    ("Manuf", "Manufacturing", "XLI"),
    ("Enrgy", "Energy", "XLE"),
    ("Chems", "Chemicals", "XLB"),
    ("BusEq", "Business equipment (computers, chips, software)", "XLK"),
    ("Telcm", "Telephone and television", "XLC"),
    ("Utils", "Utilities", "XLU"),
    ("Shops", "Retail and services", "XLY"),
    ("Hlth", "Health care", "XLV"),
    ("Money", "Finance", "XLF"),
    ("Other", "Everything else (mines, construction, transport, hotels)", None),
]

BENCH = "SPY"
STOCK_MIN_MONTHS = 36      # a stock needs this many months of real prices to be ranked
ETF_MIN_MONTHS = 36


def splice(chain):
    """chain: [(name, first month allowed, {month: price})] -> {month: index}. Each month's return comes from the
    latest source allowed that month that has both this and the previous month; earlier sources fill otherwise."""
    months = sorted({m for _, _, px in chain for m in px})
    out, level, prev = {}, None, None
    for m in months:
        if level is None:
            for name, frm, px in chain:
                if m >= frm and m in px:
                    level = 100.0
                    out[m] = level
                    break
            prev = m if level is not None else None
            continue
        r = None
        for name, frm, px in reversed(chain):
            if m >= frm and m in px and prev in px and px[prev] > 0:
                r = px[m] / px[prev] - 1.0
                break
        if r is None:
            break
        level *= 1 + r
        out[m] = level
        prev = m
    return out


def splice_used(chain):
    """[(name, first month, last month)] of the source each month's return came from."""
    months = sorted({m for _, _, px in chain for m in px})
    used, prev = [], None
    for m in months:
        if prev is None:
            for name, frm, px in chain:
                if m >= frm and m in px:
                    used.append([name, m, m])
                    prev = m
                    break
            continue
        src = None
        for name, frm, px in reversed(chain):
            if m >= frm and m in px and prev in px:
                src = name
                break
        if src is None:
            break
        if used and used[-1][0] == src:
            used[-1][2] = m
        else:
            used.append([src, m, m])
        prev = m
    return used


def splice_note(chain):
    return ", ".join("%s from %s to %s" % (n, a, b) for n, a, b in splice_used(chain))


def french_index(returns):
    """{month: monthly return in %} -> {month: index} (the month before the first return is 100)."""
    out, level = {}, 100.0
    months = sorted(returns)
    if not months:
        return out
    y, mo = int(months[0][:4]), int(months[0][5:7]) - 1
    if mo == 0:
        y, mo = y - 1, 12
    out["%04d-%02d" % (y, mo)] = level
    prev = None
    for m in months:
        r = returns[m]
        if r is None or not math.isfinite(r) or r <= -99.99:
            break
        if prev is not None:
            py, pm = int(prev[:4]), int(prev[5:7])
            ny, nm = (py, pm + 1) if pm < 12 else (py + 1, 1)
            if m != "%04d-%02d" % (ny, nm):
                break
        level *= 1 + r / 100.0
        out[m] = level
        prev = m
    return out

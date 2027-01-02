"""pk_universe - what the asset picker ranks: S&P 500 members as of each day, and the cross-asset list.

ASSETS rows: (symbol, name, class, backfill) where backfill names a longer series that carries the row back
before the fund existed: "fred:<id>" (a FRED total-return index), "yield:<id>:<years>" (a Treasury line
rebuilt from FRED constant-maturity yields) or another symbol in the cross-asset bank.
"""
from __future__ import annotations

from datetime import date

ASSETS = [
    ("SPY", "S&P 500", "US stocks", "^GSPC"),
    ("QQQ", "Nasdaq 100", "US stocks", "^IXIC"),
    ("DIA", "Dow Jones Industrials", "US stocks", "^DJI"),
    ("IWM", "Russell 2000 (small caps)", "US stocks", "^RUT"),
    ("IJH", "S&P 400 mid caps", "US stocks", None),
    ("RSP", "S&P 500 equal weight", "US stocks", None),
    ("IWF", "Russell 1000 growth", "Style and factors", None),
    ("IWD", "Russell 1000 value", "Style and factors", None),
    ("MTUM", "Momentum factor", "Style and factors", None),
    ("QUAL", "Quality factor", "Style and factors", None),
    ("USMV", "Minimum volatility", "Style and factors", None),
    ("VLUE", "Value factor", "Style and factors", None),
    ("XLK", "Technology", "US sectors", None),
    ("XLC", "Communication services", "US sectors", None),
    ("XLY", "Consumer discretionary", "US sectors", None),
    ("XLF", "Financials", "US sectors", None),
    ("XLV", "Health care", "US sectors", None),
    ("XLI", "Industrials", "US sectors", None),
    ("XLP", "Consumer staples", "US sectors", None),
    ("XLE", "Energy", "US sectors", None),
    ("XLB", "Materials", "US sectors", None),
    ("XLU", "Utilities", "US sectors", None),
    ("XLRE", "Real estate", "US sectors", None),
    ("ACWI", "World stocks (all countries)", "World stocks", None),
    ("EFA", "Developed markets outside the US", "World stocks", None),
    ("VGK", "Europe", "World stocks", None),
    ("EWJ", "Japan", "World stocks", None),
    ("EEM", "Emerging markets", "World stocks", None),
    ("FXI", "China large caps", "World stocks", None),
    ("BIL", "Treasury bills (cash)", "Bonds", None),
    ("SHY", "Treasuries 1-3 years", "Bonds", "yield:DGS2:2"),
    ("IEF", "Treasuries 7-10 years", "Bonds", "yield:DGS10:10"),
    ("TLT", "Treasuries 20+ years", "Bonds", "yield:DGS20:20"),
    ("TIP", "Inflation-protected Treasuries", "Bonds", None),
    ("AGG", "US bond market", "Bonds", None),
    ("LQD", "Investment-grade corporates", "Bonds", "fred:BAMLCC0A0CMTRIV"),
    ("HYG", "High-yield corporates", "Bonds", "fred:BAMLHYH0A0HYM2TRIV"),
    ("EMB", "Emerging-market dollar bonds", "Bonds", "fred:BAMLEMCBPITRIV"),
    ("GLD", "Gold", "Commodities", "GCUSD"),
    ("SLV", "Silver", "Commodities", "SIUSD"),
    ("CPER", "Copper", "Commodities", "HGUSD"),
    ("CLUSD", "Crude oil (front future)", "Commodities", None),
    ("UNG", "Natural gas (fund)", "Commodities", None),
    ("DBC", "Commodity basket", "Commodities", None),
    ("VNQ", "US real estate (REITs)", "Real estate", None),
    ("UUP", "US dollar (fund)", "Currencies", "DX-Y.NYB"),
    ("BTCUSD", "Bitcoin", "Crypto", None),
    ("ETHUSD", "Ether", "Crypto", None),
]
# rows kept out of the cross-asset test: the same exposure twice or a short history that only repeats another row
SECTORS = ["XLK", "XLC", "XLY", "XLF", "XLV", "XLI", "XLP", "XLE", "XLB", "XLU", "XLRE"]
PRICE_ONLY = {"^GSPC", "^IXIC", "^DJI", "^RUT", "GCUSD", "SIUSD", "HGUSD", "CLUSD", "DX-Y.NYB", "BTCUSD", "ETHUSD"}
# a coin's earliest prices come from thin markets
FROM = {"BTCUSD": "2014-01-31", "ETHUSD": "2017-01-31"}

# currencies held against the dollar (price only, no interest): code, FMP pair, name
CURRENCIES = [
    ("EUR", "EURUSD", "Euro"), ("JPY", "USDJPY", "Japanese yen"), ("GBP", "GBPUSD", "British pound"),
    ("CHF", "USDCHF", "Swiss franc"), ("CAD", "USDCAD", "Canadian dollar"), ("AUD", "AUDUSD", "Australian dollar"),
    ("NZD", "NZDUSD", "New Zealand dollar"), ("SEK", "USDSEK", "Swedish krona"), ("NOK", "USDNOK", "Norwegian krone"),
    ("CNY", "USDCNY", "Chinese yuan"), ("SGD", "USDSGD", "Singapore dollar"), ("KRW", "USDKRW", "South Korean won"),
    ("INR", "USDINR", "Indian rupee"), ("MXN", "USDMXN", "Mexican peso"), ("BRL", "USDBRL", "Brazilian real"),
    ("ZAR", "USDZAR", "South African rand"),
]


def norm_ticker(t):
    return (t or "").strip().upper().replace(".", "-")


def fmp_sym(t):
    return t.replace("-", ".") if t in ("BRK-B", "BF-B") else t


def membership(members_now, changes):
    """function(day) -> set of tickers in the S&P 500 on that day, walking the change list back from today."""
    rows = []
    for c in changes or []:
        ds = (c.get("date") or "")[:10]
        if len(ds) == 10:
            rows.append((ds, norm_ticker(c.get("addedTicker")), norm_ticker(c.get("removedTicker"))))
    rows.sort(reverse=True)
    now = set(norm_ticker(t) for t in members_now)
    cache = {}

    def at(day):
        ds = day.isoformat() if isinstance(day, date) else day
        if ds in cache:
            return cache[ds]
        s = set(now)
        for cd, add, rem in rows:
            if cd <= ds:
                break
            if add:
                s.discard(add)
            if rem:
                s.add(rem)
        cache[ds] = s
        return s
    return at


def ever_members(at, days):
    out = set()
    for d in days:
        out |= at(d)
    out.discard("")
    return out

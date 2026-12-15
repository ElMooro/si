"""Pure parts of justhodl-index-breadth: which TradingView breadth ids JustHodl computes, from which member list, and
the percent of members whose close is above their own N-day simple average on each session.

Every id below is one TradingView itself describes as "<index> Stocks Above <N>-Day Average" (TradingView symbol
search, ops 8004). JustHodl counts it from today's member list applied back in time (members that left the index are
not counted on earlier dates) and from the Polygon end-of-day bank, so it tracks the vendor's figure but is not it.
"""
from __future__ import annotations

import math

VERSION = "1.0.0"
WINDOWS = {"FD": 5, "TW": 20, "FI": 50, "OH": 100, "OF": 150, "TH": 200}

# member list name -> (what it is, where today's members come from)
LISTS = {
    "sp500": ("S&P 500", "FMP sp500-constituent"),
    "ndx": ("Nasdaq 100", "FMP nasdaq-constituent"),
    "dow": ("Dow Jones Industrial Average", "FMP dowjones-constituent"),
    "sp100": ("S&P 100", "holdings of iShares S&P 100 ETF (OEF), via FMP"),
    "sp400": ("S&P 400", "holdings of iShares Core S&P Mid-Cap ETF (IJH), via FMP"),
    "sp600": ("S&P 600", "holdings of iShares Core S&P Small-Cap ETF (IJR), via FMP"),
    "sp500value": ("S&P 500 Value", "holdings of iShares S&P 500 Value ETF (IVE), via FMP"),
    "sp500growth": ("S&P 500 Growth", "holdings of iShares S&P 500 Growth ETF (IVW), via FMP"),
    "sp500esg": ("S&P 500 ESG", "holdings of SPDR S&P 500 ESG ETF (EFIV), via FMP"),
    "r1000": ("Russell 1000", "holdings of iShares Russell 1000 ETF (IWB), via FMP"),
    "r2000": ("Russell 2000", "holdings of iShares Russell 2000 ETF (IWM), via FMP"),
    "r3000": ("Russell 3000", "holdings of iShares Russell 3000 ETF (IWV), via FMP"),
}
ETF_LISTS = {"sp100": "OEF", "sp400": "IJH", "sp600": "IJR", "sp500value": "IVE", "sp500growth": "IVW", "sp500esg": "EFIV",
             "r1000": "IWB", "r2000": "IWM", "r3000": "IWV"}

# S&P 500 sector lists: TradingView's sector name -> FMP's sector name on the sp500-constituent row
SECTORS = {
    "materials": ("S&P 500 Materials", "Basic Materials"),
    "energy": ("S&P 500 Energy", "Energy"),
    "financials": ("S&P 500 Financials", "Financial Services"),
    "industrials": ("S&P 500 Industrials", "Industrials"),
    "infotech": ("S&P 500 Information Technology", "Technology"),
    "communication": ("S&P 500 Communication Services (TradingView: Telecom Srvs)", "Communication Services"),
    "staples": ("S&P 500 Consumer Staples", "Consumer Defensive"),
    "realestate": ("S&P 500 Real Estate", "Real Estate"),
    "utilities": ("S&P 500 Utilities", "Utilities"),
    "health": ("S&P 500 Health Care", "Healthcare"),
    "discretionary": ("S&P 500 Consumer Discretionary", "Consumer Cyclical"),
}

# TradingView id -> (member list, window suffix)
IDS = {}
for _code, _lst in (("S5", "sp500"), ("ND", "ndx"), ("DI", "dow"), ("S1", "sp100"), ("S4", "sp400"), ("S6", "sp600"),
                    ("R1", "r1000"), ("R2", "r2000"), ("R3", "r3000")):
    for _suf in WINDOWS:
        IDS["INDEX:%s%s" % (_code, _suf)] = (_lst, _suf)
for _tv, _lst in (("SB", "materials"), ("SE", "energy"), ("SF", "financials"), ("SI", "industrials"), ("SK", "infotech"),
                  ("SL", "communication"), ("SP", "staples"), ("SS", "realestate"), ("SU", "utilities"), ("SV", "health"),
                  ("SY", "discretionary"), ("SW", "sp500value"), ("SZ", "sp500growth"), ("ES", "sp500esg")):
    for _suf in WINDOWS:
        IDS["INDEX:%s%s" % (_tv, _suf)] = (_lst, _suf)


def list_name(lst):
    if lst in LISTS:
        return LISTS[lst][0]
    return SECTORS[lst][0]


def canon(sym):
    """FMP and fund holdings spell share classes BRK-B or BRK/B; the Polygon bank says BRK.B."""
    s = str(sym or "").strip().upper().replace("-", ".").replace("/", ".")
    return s


def is_ticker(sym):
    s = canon(sym)
    return bool(s) and len(s) <= 8 and s[0].isalpha() and all(ch.isalnum() or ch == "." for ch in s)


def percent_above(calendar, closes_by_ticker, members, window, min_share=0.6):
    """[(date, percent)] of `members` whose close is above their own `window`-session simple average on each calendar
    date. A member counts on a date only when it traded that date and has `window` closes through it. A date is kept
    only when at least `min_share` of the members count (thin early history is left out, not padded). Pure."""
    above = [0] * len(calendar)
    eligible = [0] * len(calendar)
    pos = {d: i for i, d in enumerate(calendar)}
    for t in members:
        series = closes_by_ticker.get(t)
        if not series or len(series) < window:
            continue
        pre = [0.0]
        for _, c in series:
            pre.append(pre[-1] + c)
        for k in range(window - 1, len(series)):
            i = pos.get(series[k][0])
            if i is None:
                continue
            eligible[i] += 1
            if series[k][1] * window > pre[k + 1] - pre[k + 1 - window]:
                above[i] += 1
    n = len(members)
    out = []
    for i, d in enumerate(calendar):
        if n and eligible[i] >= max(1, math.ceil(min_share * n)):
            out.append((d, round(100.0 * above[i] / eligible[i], 2)))
    return out


def apply_splits(series, events):
    """Backward split adjustment: every close before a split date is multiplied by the split's price factor
    (2-for-1 -> 0.5). `series` is [(date, close)] oldest first. Pure."""
    ev = sorted((str(d), float(x)) for d, x in events if x and x > 0)
    if not ev:
        return series
    out = []
    for d, c in series:
        k = 1.0
        for sd, x in ev:
            if d < sd:
                k *= x
        out.append((d, c * k))
    return out


def confirm_splits(series, recorded, tol=math.log(1.15), min_ln=math.log(1.25)):
    """Recorded splits (Polygon's reference rows {date, split_from, split_to}) that the bank's closes still carry
    unadjusted: the close-to-close ratio on the execution session (or the next two) lands within 15% of the split's
    price factor. The bank's early history was pulled adjusted, so a split already inside it is not applied twice
    (justhodl-leaders' rule, leaders_tape.confirm_recorded). Returns [(date, factor)]. Pure."""
    out = []
    if not series or not recorded:
        return out
    dates = [d for d, _ in series]
    for e in recorded:
        try:
            factor = float(e["split_from"]) / float(e["split_to"])
            day = str(e["date"])
        except (KeyError, TypeError, ValueError, ZeroDivisionError):
            continue
        if factor <= 0 or abs(math.log(factor)) < min_ln:
            continue
        later = [k for k, d in enumerate(dates) if d >= day]
        if not later or later[0] < 1:
            continue
        i = later[0]
        for j in range(i, min(i + 3, len(series))):
            pc, c = series[j - 1][1], series[j][1]
            if pc > 0 and c > 0 and abs(math.log(c / pc) - math.log(factor)) <= tol:
                out.append((series[j][0], factor))
                break
    return out

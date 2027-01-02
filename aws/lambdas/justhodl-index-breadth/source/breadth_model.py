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


# ---------------------------------------------------------------- v1.1.0: new highs / lows and closes at the day's extremes
# Khalid 2026-12-20 ("fill every single one"; codes named by TradingView's own symbol search, ops 10381): Barchart's
# "YTD Highs / Lows / Hi-Lo S&P 500 <sector>" (MYH* / MYL* / MYD*, value and growth NYH* / NYL* / NYD*), "52-Week Highs
# Russell 2000 / S&P 400" (MAHC / NAHB) and the Dow's at-the-day's-high / low and yearly high / low counts (USI:...DJ).
# Closing prices decide a new high or low (TradingView counts intraday extremes), as in JustHodl's other breadth counts.
VERSION = "1.1.0"
MY_LETTER = {"P": "sp500", "B": "materials", "F": "financials", "I": "industrials", "J": "utilities", "K": "infotech",
             "R": "realestate", "S": "health", "T": "energy", "W": "communication", "Y": "discretionary", "M": "staples"}
NY_LETTER = {"Y": "sp500value", "Z": "sp500growth"}
HL_IDS = {}
for _x, _lst in MY_LETTER.items():
    HL_IDS["INDEX:MYH%s" % _x] = (_lst, "YTDHI")
    HL_IDS["INDEX:MYL%s" % _x] = (_lst, "YTDLO")
    HL_IDS["INDEX:MYD%s" % _x] = (_lst, "YTDHL")
for _x, _lst in NY_LETTER.items():
    HL_IDS["INDEX:NYH%s" % _x] = (_lst, "YTDHI")
    HL_IDS["INDEX:NYL%s" % _x] = (_lst, "YTDLO")
    HL_IDS["INDEX:NYD%s" % _x] = (_lst, "YTDHL")
HL_IDS.update({"INDEX:MAHC": ("r2000", "YRHI"), "INDEX:NAHB": ("sp400", "YRHI"),
               "USI:YRHI.DJ": ("dow", "YRHI"), "USI:YRLO.DJ": ("dow", "YRLO"), "USI:ATHI.DJ": ("dow", "ATHI"),
               "USI:ATLO.DJ": ("dow", "ATLO"), "USI:PCTHI.DJ": ("dow", "PCTHI"), "USI:PCTLO.DJ": ("dow", "PCTLO")})
HL_NAME = {"YTDHI": "stocks at a new year-to-date closing high", "YTDLO": "stocks at a new year-to-date closing low",
           "YTDHL": "new year-to-date closing highs minus new lows", "YRHI": "stocks at a new 52-week closing high",
           "YRLO": "stocks at a new 52-week closing low", "ATHI": "stocks closing at the day's high",
           "ATLO": "stocks closing at the day's low", "PCTHI": "percent of stocks closing at the day's high",
           "PCTLO": "percent of stocks closing at the day's low"}
YEAR = 252


def highs_lows(calendar, closes_by_ticker, members, mode, min_share=0.6):
    """{date: (new highs, new lows, members counted)}.  mode "ytd": today's close above / below every earlier close of the
    same calendar year (a member counts from its second session of the year); "52w": above / below the prior 251 sessions'
    closes (a member counts once it has 252 sessions).  A date is kept only when at least min_share of the members
    count.  Pure."""
    hi = [0] * len(calendar)
    lo = [0] * len(calendar)
    el = [0] * len(calendar)
    pos = {d: i for i, d in enumerate(calendar)}
    from collections import deque
    for t in members:
        series = closes_by_ticker.get(t) or []
        ymax = ymin = None
        year = None
        hq, lq = deque(), deque()          # prior closes, monotonic: hq[0] = max, lq[0] = min of the prior 251
        for k, (d, c) in enumerate(series):
            i = pos.get(d)
            if mode == "ytd":
                if d[:4] != year:
                    year, ymax, ymin = d[:4], None, None
                if ymax is not None and i is not None:
                    el[i] += 1
                    hi[i] += c > ymax
                    lo[i] += c < ymin
                ymax = c if ymax is None else max(ymax, c)
                ymin = c if ymin is None else min(ymin, c)
            else:
                while hq and hq[0][0] < k - YEAR + 1:
                    hq.popleft()
                while lq and lq[0][0] < k - YEAR + 1:
                    lq.popleft()
                if k >= YEAR - 1 and i is not None:
                    el[i] += 1
                    hi[i] += c > hq[0][1]
                    lo[i] += c < lq[0][1]
                while hq and hq[-1][1] <= c:
                    hq.pop()
                hq.append((k, c))
                while lq and lq[-1][1] >= c:
                    lq.pop()
                lq.append((k, c))
    n = len(members)
    return {d: (hi[i], lo[i], el[i]) for i, d in enumerate(calendar) if n and el[i] >= max(1, math.ceil(min_share * n))}


def at_extremes(calendar, hlc_by_ticker, members, min_share=0.6):
    """{date: (closing at the day's high, closing at the day's low, members that traded)}.  hlc_by_ticker:
    {ticker: {date: (high, low, close)}}.  Pure."""
    out = {}
    n = len(members)
    for d in calendar:
        a = b = e = 0
        for t in members:
            x = (hlc_by_ticker.get(t) or {}).get(d)
            if not x:
                continue
            h, low, c = x
            if not c or c <= 0:
                continue
            e += 1
            a += bool(h) and c >= h * (1 - 1e-6)
            b += bool(low) and c <= low * (1 + 1e-6)
        if n and e >= max(1, math.ceil(min_share * n)):
            out[d] = (a, b, e)
    return out


def hl_value(measure, hl, ext):
    """The value an HL id shows on one date from highs_lows / at_extremes tuples."""
    if measure in ("YTDHI", "YRHI"):
        return hl[0]
    if measure in ("YTDLO", "YRLO"):
        return hl[1]
    if measure == "YTDHL":
        return hl[0] - hl[1]
    if measure == "ATHI":
        return ext[0]
    if measure == "ATLO":
        return ext[1]
    if measure == "PCTHI":
        return round(100.0 * ext[0] / ext[2], 2)
    return round(100.0 * ext[1] / ext[2], 2)

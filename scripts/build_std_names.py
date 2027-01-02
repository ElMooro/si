#!/usr/bin/env python3
"""Standard trader names -> ids JustHodl already charts.  ONE source for the server and the site.

Khalid, 2026-12-17: "on every single system in the world us10y is for us 10 year treasury. Fix and map everything so
they can show on my watchlist and they are easily findable" + "extend your map extensively like put every single
possible suggestion".

Writes (never edit the outputs by hand; rerun this script):
  aws/lambdas/justhodl-symdir/source/std-names.json   symdir resolves a typed name through it (std_names.py)
  jh-std-names-data.js                                 window.JH_STD_NAMES for the site's searches (jh-std-names.js)

Each entry: plain name, kind, candidate ids in order of preference (the server takes the first that has fresh
data), and every key a person may type.  Keys are normalised (see norm()).  A key that is a real US listing in the
symbol directory (instruments.json: ES = Eversource, GOLD = Gold.com, BTC = Grayscale mini ETF, DAX = Global X ETF)
is never claimed as a bare key; the futures / index forms (ES1!, ES=F, /ES, ^GDAXI, DE40, XAUUSD) carry those.
"""
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT_JSON = ROOT / "aws/lambdas/justhodl-symdir/source/std-names.json"
OUT_JS = ROOT / "jh-std-names-data.js"
OUT_LIB = ROOT / "aws/lambdas/justhodl-search-library/source/std-names.json"   # Ctrl+K headlines
VERSION = "std-names.v2"

# Real US listings in the symbol directory that collide with a trader nickname (checked against
# data/symdir/instruments.json, 18,073 rows, 2026-12-18).  tests/std-names.test.js re-checks the table with a copy.
LISTED = {"AAA", "IP", "DX", "GOLD", "CORN", "DOW", "IBEX", "STI", "CAC", "MOVE", "DAX", "BTC", "ETH", "LINK", "ATOM", "APT", "ARB",
          "SUI", "LTC", "BCH", "TRX", "VET", "COMP", "DJIA", "WTI", "ES", "CL", "NG", "HG", "SI", "PL", "ZS", "KC", "SB",
          "CC", "LE", "HE", "BZ",
          "BCOM", "BRN", "CNH", "DJT", "FFR", "GILT", "JCI", "SEI", "TRON"}

YELLOW = re.compile(r"\s+(INDEX|GOVT|CURNCY|COMDTY|EQUITY|CORP|MTGE|MUNI|PFD)$")


def norm(q):
    """Typed text -> lookup key: upper case, Bloomberg yellow key dropped, spaces removed, leading $ dropped."""
    s = re.sub(r"\s+", " ", str(q or "").strip().upper())
    s = YELLOW.sub("", s)
    s = s.replace(" ", "")
    if s.startswith("$") and len(s) > 1:
        s = s[1:]
    return s


def keep(q):
    """Typed text with its Bloomberg yellow key kept (MOVE Index -> MOVEINDEX), so a listed stock's ticker typed
    with Index/Govt/Curncy/Comdty still finds the index (MOVE Index = ICE BofA MOVE, MOVE alone = the company)."""
    s = re.sub(r"\s+", " ", str(q or "").strip().upper())
    if not YELLOW.search(s):
        return ""
    s = s.replace(" ", "")
    return s[1:] if s.startswith("$") and len(s) > 1 else s


ENTRIES = []          # [name, kind, [ids], [keys]]
KEYS = {}             # key -> entry index
CLAIMS = []           # (key, entry name) refused because the key is listed


def add(name, kind, ids, keys, force=()):
    """force: keys allowed even when listed (never used for bare tickers that are real listings)."""
    i = len(ENTRIES)
    ENTRIES.append([name, kind, list(dict.fromkeys(ids)), []])
    claim(i, keys, force)
    return i


NO_BARE = {"Z1", "C1", "W1", "S1", "C2", "W2", "S2"}   # one-letter Bloomberg roots: only with the yellow key (Z1 is also the Fed's Z.1)


def claim(i, keys, force=()):
    """Give entry i the keys nobody claimed before it."""
    name = ENTRIES[i][0]
    for raw in keys:
        kk = keep(raw)
        k = norm(raw)
        if k in NO_BARE:
            k = ""
        if k and not (k in LISTED and k not in force) and k not in KEYS:
            KEYS[k] = i                   # first entry that claims a key keeps it (order = priority)
            ENTRIES[i][3].append(k)
        elif k and k in LISTED and k not in force:
            CLAIMS.append((k, name))
        if kk and kk not in KEYS:
            KEYS[kk] = i                  # the yellow-key form is never a listing, so it is never refused
            ENTRIES[i][3].append(kk)


def entry(name):
    return next(i for i, e in enumerate(ENTRIES) if e[0] == name)


# ------------------------------------------------------------------ indexes (S&P 500 first, always)
IDX = [
    ("S&P 500", ["TVC:SPX", "^GSPC", "I:SPX", "fred:SP500"],
     ["SPX", "SP500", "S&P500", "S&P 500", "SP 500", "US500", "SPX500", "SPXUSD", "GSPC", "^GSPC", "^SPX", "INX", "SP:SPX",
      "SPCFD:SPX", "I:SPX", "SPX INDEX", "S&P", "SNP", "SANDP500", "SPXINDEX", "US 500", "SP500INDEX"]),
    ("Nasdaq 100", ["^NDX", "NASDAQ:NDX", "I:NDX"],
     ["NDX", "NAS100", "US100", "NQ100", "NASDAQ100", "NASDAQ 100", "^NDX", "NDX INDEX", "USTEC", "US TECH 100", "NASDAQ100INDEX"]),
    ("Nasdaq Composite", ["^IXIC", "NASDAQ:IXIC", "I:COMP"],
     ["IXIC", "^IXIC", "CCMP", "NASDAQ", "NASDAQ COMPOSITE", "NASDAQCOMPOSITE", "COMPQ", "COMPX", "CCMP INDEX"]),
    ("Dow Jones Industrial Average", ["TVC:DJI", "^DJI", "I:DJI"],
     ["DJI", "^DJI", "US30", "DOW30", "DJ30", "INDU", "DOWJONES", "DOW JONES", "INDU INDEX", "WALLSTREET", "WALL STREET", "US 30"]),
    ("Russell 2000", ["^RUT", "TVC:RUT", "I:RUT"],
     ["RUT", "^RUT", "RTY", "US2000", "RUSSELL2000", "RUSSELL 2000", "R2K", "RTY INDEX", "IWMINDEX", "SMALLCAPS"]),
    ("Russell 1000", ["^RUI", "I:RUI"], ["RUI", "^RUI", "RUSSELL1000", "RUSSELL 1000"]),
    ("Russell 3000", ["^RUA"], ["RUA", "^RUA", "RUSSELL3000", "RUSSELL 3000"]),
    ("S&P 100", ["^OEX", "I:OEX"], ["OEX", "^OEX", "SP100", "S&P100", "S&P 100"]),
    ("S&P 400 midcap", ["^MID", "^SP400"], ["MID", "^MID", "SP400", "S&P400", "S&P 400", "MIDCAP400"]),
    ("S&P 600 smallcap", ["^SP600"], ["SP600", "^SP600", "S&P600", "S&P 600"]),
    ("NYSE Composite", ["^NYA", "I:NYA"], ["NYA", "^NYA", "NYSE", "NYSECOMPOSITE", "NYSE COMPOSITE"]),
    ("Dow Jones Transportation", ["^DJT"], ["DJT", "^DJT", "TRAN", "DOWTRANSPORTS", "DOW TRANSPORTS", "TRANSPORTS"]),
    ("Dow Jones Utilities", ["^DJU"], ["DJU", "^DJU", "DOWUTILITIES"]),
    ("Philadelphia Semiconductor (SOX)", ["^SOX", "I:SOX"], ["SOX", "^SOX", "SOX INDEX", "SEMIS", "SEMICONDUCTORINDEX", "PHLXSEMI"]),
    ("KBW Bank index", ["^BKX"], ["BKX", "^BKX", "KBWBANK", "KBW BANK"]),
    ("KBW Regional Bank index", ["^KRX"], ["KRX", "^KRX", "KBWREGIONAL"]),
    ("Nasdaq Biotech", ["^NBI"], ["NBI", "^NBI", "NASDAQBIOTECH", "NASDAQ BIOTECH"]),
    ("PHLX Gold and Silver (XAU)", ["^XAU", "I:XAU"], ["^XAU", "XAU INDEX", "PHLXGOLD"]),
    ("NYSE Arca Gold Bugs (HUI)", ["^HUI", "I:HUI"], ["HUI", "^HUI", "GOLDBUGS"]),
    ("Cboe Volatility Index (VIX)", ["TVC:VIX", "CBOE:VIX", "^VIX", "fred:VIXCLS"],
     ["VIX", "^VIX", "VIX INDEX", "VIXINDEX", "CBOE:VIX", "VOLATILITY", "FEARINDEX", "FEAR INDEX", "US VIX", "VIXCLS", "UVXYINDEX"]),
    ("Cboe VIX of VIX (VVIX)", ["TVC:VVIX", "CBOE:VVIX", "^VVIX"], ["VVIX", "^VVIX"]),
    ("Cboe 3-month VIX", ["CBOE:VIX3M", "^VIX3M", "fred:VXVCLS"], ["VIX3M", "^VIX3M", "VXV", "^VXV"]),
    ("Cboe 9-day VIX", ["CBOE:VIX9D", "^VIX9D"], ["VIX9D", "^VIX9D"]),
    ("Cboe Nasdaq 100 volatility (VXN)", ["CBOE:VXN", "^VXN", "fred:VXNCLS"], ["VXN", "^VXN"]),
    ("Cboe Russell 2000 volatility (RVX)", ["CBOE:RVX", "^RVX", "fred:RVXCLS"], ["RVX", "^RVX"]),
    ("Cboe SKEW", ["CBOE:SKEW", "^SKEW"], ["SKEW", "^SKEW", "CBOESKEW"]),
    ("Cboe crude oil volatility (OVX)", ["CBOE:OVX", "^OVX", "fred:OVXCLS"], ["OVX", "^OVX", "OILVIX"]),
    ("Cboe gold volatility (GVZ)", ["CBOE:GVZ", "^GVZ", "fred:GVZCLS"], ["GVZ", "^GVZ", "GOLDVIX"]),
    ("ICE BofA MOVE index (bond volatility)", ["TVC:MOVE", "^MOVE"], ["^MOVE", "MOVEINDEX", "MOVE INDEX", "BONDVIX", "BOND VIX", "TVC:MOVE"]),
    ("US Dollar Index (DXY)", ["TVC:DXY", "DX-Y.NYB", "ICEUS:DX1!"],
     ["DXY", "^DXY", "USDX", "DXY INDEX", "DX-Y.NYB", "DOLLARINDEX", "DOLLAR INDEX", "USDOLLAR", "US DOLLAR INDEX", "DOLLAR", "DXY1", "TVC:DXY"]),
    ("Nominal broad US dollar index (Fed)", ["fred:DTWEXBGS"], ["DTWEXBGS", "BROADDOLLAR", "BROAD DOLLAR", "TWEXB", "FED DOLLAR INDEX"]),
    # world
    ("Germany DAX 40", ["TVC:DEU40", "XETR:DAX", "^GDAXI"], ["DE40", "GER40", "GER30", "DE30", "DEU40", "GDAXI", "^GDAXI", "DAX40", "DAX 40", "DAX INDEX", "XETR:DAX", "GERMANY40"]),
    ("UK FTSE 100", ["TVC:UKX", "^FTSE"], ["FTSE", "^FTSE", "UKX", "UK100", "FTSE100", "FTSE 100", "UKX INDEX", "FOOTSIE"]),
    ("France CAC 40", ["^FCHI", "TVC:CAC40", "EURONEXT:PX1"], ["CAC40", "CAC 40", "FR40", "FRA40", "FCHI", "^FCHI", "PX1", "CAC INDEX"]),
    ("Euro Stoxx 50", ["TVC:SX5E", "^STOXX50E"], ["SX5E", "STOXX50", "EU50", "ESTX50", "EUROSTOXX50", "EURO STOXX 50", "^STOXX50E", "SX5E INDEX"]),
    ("Stoxx Europe 600", ["^STOXX"], ["SXXP", "STOXX600", "STOXX 600", "^STOXX", "EUROPE600"]),
    ("Spain IBEX 35", ["^IBEX"], ["IBEX35", "IBEX 35", "ES35", "ESP35", "^IBEX"]),
    ("Italy FTSE MIB", ["FTSEMIB.MI", "TVC:FTSEMIB"], ["FTSEMIB", "FTSE MIB", "IT40", "ITA40", "FTSEMIB INDEX"]),
    ("Netherlands AEX", ["^AEX"], ["AEX", "^AEX", "NL25", "NETH25"]),
    ("Switzerland SMI", ["^SSMI", "SIX:SMI"], ["SMI", "^SSMI", "SSMI", "CH20", "SWI20", "SMI INDEX"]),
    ("Japan Nikkei 225", ["TVC:NI225", "^N225"], ["NIKKEI", "NIKKEI225", "NIKKEI 225", "NI225", "N225", "^N225", "JP225", "JPN225", "NKY", "NKY INDEX"]),
    ("Japan Topix", ["^TOPX", "TSE:TOPIX"], ["TOPIX", "TPX", "^TOPX"]),
    ("Hong Kong Hang Seng", ["TVC:HSI", "^HSI"], ["HSI", "^HSI", "HANGSENG", "HANG SENG", "HK50", "HKG33", "HSI INDEX"]),
    ("Hang Seng China Enterprises", ["^HSCE"], ["HSCEI", "HSCE", "^HSCE", "HSCHINA"]),
    ("Shanghai Composite", ["000001.SS", "SSE:000001"], ["SHCOMP", "SSEC", "SHANGHAI", "SHANGHAICOMPOSITE", "SHANGHAI COMPOSITE", "SHCOMP INDEX", "000001.SS"]),
    ("China CSI 300", ["000300.SS", "SSE:000300"], ["CSI300", "CSI 300", "SHSZ300", "CN50", "CHINA300", "000300.SS"]),
    ("Shenzhen Component", ["399001.SZ"], ["SZCOMP", "SZSE", "SHENZHEN", "399001.SZ"]),
    ("South Korea KOSPI", ["^KS11", "TVC:KOSPI"], ["KOSPI", "^KS11", "KS11", "KOSPI INDEX", "KOREA"]),
    ("Taiwan TAIEX", ["^TWII", "TWSE:TAIEX"], ["TAIEX", "TWII", "^TWII", "TWSE", "TAIWAN"]),
    ("India Nifty 50", ["^NSEI", "NSE:NIFTY"], ["NIFTY", "NIFTY50", "NIFTY 50", "^NSEI", "NSEI", "IN50", "INDIA50"]),
    ("India BSE Sensex", ["^BSESN", "BSE:SENSEX"], ["SENSEX", "^BSESN", "BSESN", "SENSEX INDEX"]),
    ("Australia ASX 200", ["^AXJO", "ASX:XJO"], ["ASX200", "ASX 200", "AU200", "AUS200", "XJO", "^AXJO", "AS51", "AS51 INDEX"]),
    ("Canada S&P/TSX", ["^GSPTSE", "TSX:TSX"], ["TSX", "GSPTSE", "^GSPTSE", "SPTSX", "CA60", "SPTSX INDEX", "TSXCOMPOSITE"]),
    ("Brazil Ibovespa", ["^BVSP", "BMFBOVESPA:IBOV"], ["IBOV", "IBOVESPA", "^BVSP", "BVSP", "IBOV INDEX"]),
    ("Mexico IPC", ["^MXX", "BMV:ME"], ["MEXBOL", "IPC", "^MXX", "MXX", "MEXBOL INDEX"]),
    ("Argentina Merval", ["^MERV"], ["MERVAL", "MERV", "^MERV"]),
    ("Singapore Straits Times", ["^STI"], ["^STI", "STRAITSTIMES", "SG30"]),
    ("Indonesia Jakarta Composite", ["^JKSE"], ["JKSE", "^JKSE", "JCI", "IDX COMPOSITE"]),
    ("South Africa Top 40", ["^J200.JO"], ["JTOPI", "SA40", "TOP40", "J200"]),
    ("Turkey BIST 100", ["XU100.IS"], ["XU100", "BIST100", "BIST 100"]),
    ("MSCI World (URTH fund)", ["URTH"], ["MSCIWORLD", "MSCI WORLD", "MXWO"]),
    ("MSCI Emerging Markets (EEM fund)", ["EEM"], ["MSCIEM", "MSCI EM", "MXEF", "EMERGINGMARKETS"]),
    ("MSCI ACWI (ACWI fund)", ["ACWI"], ["MSCIACWI", "MSCI ACWI", "MXWD"]),
]
for name, ids, keys in IDX:
    add(name, "index", ids, keys)

# ------------------------------------------------------------------ US Treasury yields
UST = [  # tenor, label, ustpar key, FRED id, TradingView, Yahoo
    ("1M", "1-month", "1M", "DGS1MO", "US01MY", None), ("2M", "2-month", "2M", None, "US02MY", None),
    ("3M", "3-month", "3M", "DGS3MO", "US03MY", "^IRX"), ("4M", "4-month", "4M", None, "US04MY", None),
    ("6M", "6-month", "6M", "DGS6MO", "US06MY", None), ("1Y", "1-year", "1Y", "DGS1", "US01Y", None),
    ("2Y", "2-year", "2Y", "DGS2", "US02Y", None), ("3Y", "3-year", "3Y", "DGS3", "US03Y", None),
    ("5Y", "5-year", "5Y", "DGS5", "US05Y", "^FVX"), ("7Y", "7-year", "7Y", "DGS7", "US07Y", None),
    ("10Y", "10-year", "10Y", "DGS10", "US10Y", "^TNX"), ("20Y", "20-year", "20Y", "DGS20", "US20Y", None),
    ("30Y", "30-year", "30Y", "DGS30", "US30Y", "^TYX"),
]
BBG_UST = {"1M": ["USGG1M"], "3M": ["USGG3M", "GB3"], "6M": ["USGG6M", "GB6"], "1Y": ["USGG12M", "GB12"], "2Y": ["USGG2YR", "GT2"],
           "3Y": ["USGG3YR", "GT3"], "5Y": ["USGG5YR", "GT5"], "7Y": ["USGG7YR", "GT7"], "10Y": ["USGG10YR", "GT10", "CT10"],
           "20Y": ["USGG20YR", "GT20"], "30Y": ["USGG30YR", "GT30", "CT30"]}
for tenor, label, par, fred, tv, yh in UST:
    num, unit = int(tenor[:-1]), tenor[-1]
    ids = ["ustpar:" + par] + (["fred:" + fred] if fred else []) + ["TVC:" + tv] + ([yh] if yh else [])
    n2 = "%02d" % num
    if unit == "Y":
        keys = ["US%sY" % n2, "US%dY" % num, "US%s" % n2, "UST%sY" % n2, "UST%dY" % num, "UST%d" % num, "US%dYR" % num, "US%sYR" % n2,
                "US%dYT" % num, "TVC:US%sY" % n2, "%dY" % num, "%sY" % n2, "%dYR" % num, "US %dY" % num, "US %d YEAR" % num, "US%dYEAR" % num,
                "%d YEAR TREASURY" % num, "%dYEARTREASURY" % num, "%d-YEAR TREASURY" % num, "TREASURY %dY" % num, "UST %dY" % num, "T%dY" % num,
                "%d YEAR YIELD" % num, "%dYEARYIELD" % num, "US %d YEAR YIELD" % num, "%dYR TREASURY" % num, "DGS%d" % num, "US%dY=X" % num,
                "US %d YEAR TREASURY" % num, "US %d-YEAR TREASURY" % num, "%d YEAR TREASURY YIELD" % num, "US %d YEAR TREASURY YIELD" % num,
                "%d-YEAR TREASURY YIELD" % num, "US %d-YEAR TREASURY YIELD" % num, "%d-YEAR YIELD" % num, "%d-YEAR" % num, "%d YEAR" % num,
                "%dY TREASURY" % num, "%dY UST" % num, "%d YR" % num, "US TREASURY %d YEAR" % num, "TREASURY %d YEAR" % num,
                "%d YEAR NOTE" % num, "%d YEAR BOND" % num, "%dY YIELD" % num, "US%dY YIELD" % num, "US %dY YIELD" % num,
                "%dYT" % num, "US %d YR" % num, "%s YEAR" % label.split("-")[0].upper()]
        if num == 10:
            keys += ["US10", "TNX", "^TNX", "TENYEAR", "TEN YEAR", "10 YEAR", "10YEAR", "US10YR", "10YRYIELD", "TVC:TNX", "UST10", "US10YTREASURY", "BENCHMARK10Y"]
        if num == 30:
            keys += ["TYX", "^TYX", "LONGBOND", "LONG BOND", "THIRTY YEAR", "30 YEAR"]
        if num == 5:
            keys += ["FVX", "^FVX", "5 YEAR"]
        if num == 2:
            keys += ["TWO YEAR", "2 YEAR", "US2", "UST2"]
    else:
        keys = ["US%sM" % n2, "US%dM" % num, "US%sMY" % n2, "US%dMY" % num, "UST%dM" % num, "US%dMO" % num, "%dM" % num, "%dMO" % num,
                "TVC:%s" % tv, "%d MONTH TREASURY" % num, "%d MONTH BILL" % num, "%dMONTHBILL" % num, "%d-MONTH BILL" % num, "T-BILL %dM" % num,
                "TBILL%dM" % num, "US %d MONTH" % num, "%d MONTH YIELD" % num, "DGS%dMO" % num,
                "US %d MONTH TREASURY" % num, "%d MONTH T-BILL" % num, "%d-MONTH TREASURY" % num, "US %d-MONTH TREASURY" % num,
                "%d MONTH TREASURY YIELD" % num, "%d-MONTH YIELD" % num, "%d MONTH" % num, "%dM TREASURY" % num, "%dM BILL" % num,
                "%d MONTH BILL YIELD" % num, "%dM T-BILL" % num]
        if num == 3:
            keys += ["IRX", "^IRX", "13 WEEK BILL", "13WEEKBILL", "TBILL", "T-BILL", "3 MONTH"]
    keys += BBG_UST.get(tenor, [])
    add("US %s Treasury yield" % label, "yield", ids, keys)

# spreads / curve
RATE = [
    ("US 10Y minus 2Y Treasury spread", ["fred:T10Y2Y"], ["2S10S", "2S10", "T10Y2Y", "US2S10S", "US 2S10S", "10Y2Y", "10Y-2Y", "10S2S", "US10Y-US02Y", "YIELDCURVE", "YIELD CURVE", "CURVE"]),
    ("US 10Y minus 3M Treasury spread", ["fred:T10Y3M"], ["3M10Y", "T10Y3M", "10Y3M", "10Y-3M", "3M10S", "US10Y-US03M"]),
    ("US 10Y breakeven inflation", ["fred:T10YIE"], ["T10YIE", "10Y BREAKEVEN", "10YBREAKEVEN", "BREAKEVEN", "BREAKEVEN10Y", "USGGBE10", "INFLATIONEXPECTATIONS"]),
    ("US 5Y breakeven inflation", ["fred:T5YIE"], ["T5YIE", "5Y BREAKEVEN", "5YBREAKEVEN", "USGGBE05"]),
    ("US 5Y5Y forward inflation", ["fred:T5YIFR"], ["T5YIFR", "5Y5Y", "5Y5YFORWARD", "5Y5Y INFLATION"]),
    ("US 10Y real yield (TIPS)", ["fred:DFII10"], ["DFII10", "REAL10Y", "10Y REAL", "TIPS10Y", "10Y TIPS", "REALYIELD", "REAL YIELD", "USGGT10Y"]),
    ("US 5Y real yield (TIPS)", ["fred:DFII5"], ["DFII5", "REAL5Y", "5Y TIPS", "TIPS5Y"]),
    ("SOFR", ["fred:SOFR"], ["SOFR", "SOFRRATE", "SOFR RATE", "SECURED OVERNIGHT"]),
    ("Effective fed funds rate", ["fred:EFFR", "fred:DFF"], ["EFFR", "FEDFUNDS", "FED FUNDS", "FEDFUNDSRATE", "FFR", "DFF", "FEDRATE", "FED RATE", "FDTR", "FEDFUNDS RATE"]),
    ("Fed funds target upper limit", ["fred:DFEDTARU"], ["DFEDTARU", "FED TARGET", "FEDTARGET", "FED UPPER"]),
    ("Interest on reserve balances", ["fred:IORB"], ["IORB", "IOER", "INTEREST ON RESERVES"]),
    ("30-year mortgage rate (Freddie Mac)", ["fred:MORTGAGE30US"], ["MORTGAGE30US", "MORTGAGE30", "MORTGAGE", "MORTGAGE RATE", "30Y MORTGAGE", "30YR MORTGAGE", "MORTGAGERATES"]),
    ("15-year mortgage rate (Freddie Mac)", ["fred:MORTGAGE15US"], ["MORTGAGE15US", "MORTGAGE15", "15Y MORTGAGE"]),
    ("Prime rate", ["fred:DPRIME"], ["DPRIME", "PRIME", "PRIMERATE", "PRIME RATE"]),
    ("Fed balance sheet (total assets)", ["fred:WALCL"], ["WALCL", "FEDBALANCESHEET", "FED BALANCE SHEET", "FEDBS", "FED ASSETS"]),
    ("Reverse repo (ON RRP)", ["fred:RRPONTSYD"], ["RRPONTSYD", "RRP", "ONRRP", "REVERSEREPO", "REVERSE REPO"]),
    ("Bank reserves", ["fred:WRESBAL"], ["WRESBAL", "RESERVES", "BANK RESERVES"]),
    ("Treasury General Account", ["fred:WTREGEN"], ["WTREGEN", "TGA", "TREASURY GENERAL ACCOUNT"]),
    ("US M2 money supply", ["fred:M2SL"], ["M2SL", "M2", "MONEYSUPPLY", "MONEY SUPPLY", "US M2"]),
    ("Chicago Fed financial conditions (NFCI)", ["fred:NFCI"], ["NFCI", "FINANCIALCONDITIONS", "FINANCIAL CONDITIONS"]),
    ("St. Louis Fed financial stress", ["fred:STLFSI4"], ["STLFSI", "STLFSI4", "FINANCIAL STRESS"]),
    ("Initial jobless claims", ["fred:ICSA"], ["ICSA", "CLAIMS", "JOBLESS CLAIMS", "INITIALCLAIMS", "INITJCL"]),
    ("US unemployment rate", ["fred:UNRATE"], ["UNRATE", "UNEMPLOYMENT", "UNEMPLOYMENT RATE", "USURTOT"]),
    ("US CPI (all items)", ["fred:CPIAUCSL"], ["CPIAUCSL", "CPI", "US CPI", "INFLATION", "CPI YOY"]),
    ("US core CPI", ["fred:CPILFESL"], ["CPILFESL", "CORECPI", "CORE CPI"]),
    ("US core PCE prices", ["fred:PCEPILFE"], ["PCEPILFE", "COREPCE", "CORE PCE", "PCE"]),
    ("US payrolls", ["fred:PAYEMS"], ["PAYEMS", "NFP", "PAYROLLS", "NONFARM PAYROLLS", "NONFARMPAYROLLS"]),
    ("US real GDP", ["fred:GDPC1"], ["GDPC1", "GDP", "US GDP", "REAL GDP"]),
    ("US retail sales", ["fred:RSAFS"], ["RSAFS", "RETAILSALES", "RETAIL SALES"]),
    ("US industrial production", ["fred:INDPRO"], ["INDPRO", "INDUSTRIALPRODUCTION", "INDUSTRIAL PRODUCTION"]),
    ("US housing starts", ["fred:HOUST"], ["HOUST", "HOUSINGSTARTS", "HOUSING STARTS"]),
    ("University of Michigan consumer sentiment", ["fred:UMCSENT"], ["UMCSENT", "CONSUMERSENTIMENT", "CONSUMER SENTIMENT", "MICHIGAN"]),
    ("NBER recession indicator", ["fred:USREC"], ["USREC", "RECESSION", "RECESSIONS"]),
    ("Sahm rule recession indicator", ["fred:SAHMREALTIME"], ["SAHM", "SAHMRULE", "SAHM RULE", "SAHMREALTIME"]),
]
for name, ids, keys in RATE:
    if keys:
        add(name, "rate", ids, keys)

# ICE BofA indexes (FRED).  Khalid: "dxy, ice boa semiworst and other metrics dont pull up".
BOFA = [  # code, plain name, extra keys
    ("BAMLH0A0HYM2", "ICE BofA US High Yield option-adjusted spread", ["HY OAS", "HYOAS", "HIGH YIELD SPREAD", "HY SPREAD", "JUNK SPREAD", "HIGHYIELDSPREAD", "BOFA HY OAS", "BOA HY OAS", "CREDIT SPREAD", "H0A0"]),
    ("BAMLH0A0HYM2EY", "ICE BofA US High Yield effective yield", ["HY YIELD", "HYYIELD", "HY EFFECTIVE YIELD", "HIGH YIELD YIELD", "JUNK YIELD", "HY EY", "BOFA HY YIELD", "BOA HY YIELD"]),
    ("BAMLH0A0HYM2SYTW", "ICE BofA US High Yield semi-annual yield to worst", ["HY YTW", "HYYTW", "HY YIELD TO WORST", "HIGH YIELD YIELD TO WORST", "SEMI WORST", "SEMIWORST", "HY SEMI WORST", "HY SEMIWORST", "ICE BOA SEMIWORST", "ICE BOA SEMI WORST", "ICE BOFA SEMIWORST", "ICE BOFA SEMI WORST", "BOA SEMIWORST", "BOFA SEMIWORST", "ICE HY YTW", "ICE BOFA HY YTW", "ICE BOA HY YTW", "BOFA HY YTW", "BOA HY YTW", "YIELD TO WORST", "YTW", "SYTW", "HY SYTW"]),
    ("BAMLH0A1HYBB", "ICE BofA BB US High Yield option-adjusted spread", ["BB OAS", "BB SPREAD", "BBOAS"]),
    ("BAMLH0A1HYBBEY", "ICE BofA BB US High Yield effective yield", ["BB YIELD", "BB EFFECTIVE YIELD"]),
    ("BAMLH0A1HYBBSYTW", "ICE BofA BB US High Yield semi-annual yield to worst", ["BB YTW", "BB YIELD TO WORST", "BB SEMIWORST"]),
    ("BAMLH0A2HYB", "ICE BofA single-B US High Yield option-adjusted spread", ["B OAS", "SINGLE B SPREAD", "SINGLEB OAS"]),
    ("BAMLH0A2HYBEY", "ICE BofA single-B US High Yield effective yield", ["B YIELD", "SINGLE B YIELD"]),
    ("BAMLH0A2HYBSYTW", "ICE BofA single-B US High Yield semi-annual yield to worst", ["B YTW", "SINGLE B YTW", "B SEMIWORST"]),
    ("BAMLH0A3HYC", "ICE BofA CCC and lower US High Yield option-adjusted spread", ["CCC OAS", "CCC SPREAD", "CCCOAS", "DISTRESSED SPREAD"]),
    ("BAMLH0A3HYCEY", "ICE BofA CCC and lower US High Yield effective yield", ["CCC YIELD", "CCC EFFECTIVE YIELD"]),
    ("BAMLH0A3HYCSYTW", "ICE BofA CCC and lower US High Yield semi-annual yield to worst", ["CCC YTW", "CCC YIELD TO WORST", "CCC SEMIWORST"]),
    ("BAMLC0A0CM", "ICE BofA US Corporate (investment grade) option-adjusted spread", ["IG OAS", "IGOAS", "IG SPREAD", "INVESTMENT GRADE SPREAD", "CORPORATE SPREAD", "CORP OAS", "BOFA IG OAS", "BOA IG OAS"]),
    ("BAMLC0A0CMEY", "ICE BofA US Corporate (investment grade) effective yield", ["IG YIELD", "IGYIELD", "CORPORATE YIELD", "CORP YIELD", "INVESTMENT GRADE YIELD"]),
    ("BAMLC0A0CMSYTW", "ICE BofA US Corporate (investment grade) semi-annual yield to worst", ["IG YTW", "IG YIELD TO WORST", "CORP YTW", "IG SEMIWORST", "CORPORATE YIELD TO WORST"]),
    ("BAMLC0A4CBBB", "ICE BofA BBB US Corporate option-adjusted spread", ["BBB OAS", "BBB SPREAD", "BBBOAS"]),
    ("BAMLC0A4CBBBEY", "ICE BofA BBB US Corporate effective yield", ["BBB YIELD", "BBB EFFECTIVE YIELD"]),
    ("BAMLC0A4CBBBSYTW", "ICE BofA BBB US Corporate semi-annual yield to worst", ["BBB YTW", "BBB YIELD TO WORST", "BBB SEMIWORST"]),
    ("BAMLC0A3CA", "ICE BofA single-A US Corporate option-adjusted spread", ["A OAS", "SINGLE A SPREAD"]),
    ("BAMLC0A2CAA", "ICE BofA AA US Corporate option-adjusted spread", ["AA OAS", "AA SPREAD"]),
    ("BAMLC0A1CAAA", "ICE BofA AAA US Corporate option-adjusted spread", ["AAA OAS", "AAA SPREAD"]),
    ("BAMLHE00EHYIOAS", "ICE BofA Euro High Yield option-adjusted spread", ["EURO HY OAS", "EUR HY SPREAD", "EURO JUNK SPREAD", "EUROHYOAS"]),
    ("BAMLHE00EHYIEY", "ICE BofA Euro High Yield effective yield", ["EURO HY YIELD", "EUR HY YIELD"]),
    ("BAMLHE00EHYISYTW", "ICE BofA Euro High Yield semi-annual yield to worst", ["EURO HY YTW", "EUR HY YTW", "EURO HY SEMIWORST"]),
    ("BAMLEMCBPIOAS", "ICE BofA Emerging Markets Corporate Plus option-adjusted spread", ["EM OAS", "EM CORPORATE SPREAD", "EM SPREAD", "EMERGING MARKETS SPREAD"]),
    ("BAMLEMCBPIEY", "ICE BofA Emerging Markets Corporate Plus effective yield", ["EM YIELD", "EM CORPORATE YIELD"]),
    ("BAMLEMHBHYCRPIOAS", "ICE BofA High Yield Emerging Markets Corporate Plus option-adjusted spread", ["EM HY OAS", "EM HIGH YIELD SPREAD"]),
    ("BAMLCC0A0CMTRIV", "ICE BofA US Corporate total return index", ["IG TOTAL RETURN", "CORP TOTAL RETURN", "IG TR"]),
    ("BAMLHYH0A0HYM2TRIV", "ICE BofA US High Yield total return index", ["HY TOTAL RETURN", "HY TR", "HIGH YIELD TOTAL RETURN"]),
]
for code, name, extra in BOFA:
    add(name, "credit", ["fred:" + code], [code, "FRED:" + code, "fred:" + code] + extra
        + [("ICE BOFA " + k) for k in extra if not k.startswith(("ICE", "BOFA", "BOA"))]
        + [("BOFA " + k) for k in extra if not k.startswith(("ICE", "BOFA", "BOA"))]
        + [("BOA " + k) for k in extra if not k.startswith(("ICE", "BOFA", "BOA"))])

# ------------------------------------------------------------------ world government bond yields
OFFICIAL = {  # official-yields ids found in the search library (daily, each country's own source)
    ("AU", 2): "au-2y-rba", ("AU", 3): "au-3y-rba", ("AU", 5): "au-5y-rba", ("AU", 10): "au-10y-rba",
    ("BR", 10): "br-10y-tv", ("CA", 2): "ca-2y-boc", ("CA", 5): "ca-5y-boc", ("CA", 10): "ca-10y-boc", ("CA", 30): "ca-long-boc",
    ("CH", 10): "ch-10y-tv", ("CN", 10): "cn-10y-tv", ("DE", 2): "de-2y-bbk", ("DE", 10): "de-10y-bbk", ("DE", 30): "de-30y-bbk",
    ("ES", 10): "es-10y-tv", ("FR", 10): "fr-10y-tv", ("GB", 2): "gb-2y-tv", ("GB", 5): "gb-5y-boe", ("GB", 10): "gb-10y-boe",
    ("GB", 20): "gb-20y-boe", ("GR", 10): "gr-10y-tv", ("IN", 10): "in-10y-tv", ("IT", 2): "it-2y-tv", ("IT", 10): "it-10y-tv",
    ("JP", 2): "jp-2y-mof", ("JP", 10): "jp-10y-mof", ("JP", 30): "jp-30y-mof", ("KR", 10): "kr-10y-tv", ("MX", 10): "mx-10y-tv",
    ("NL", 10): "nl-10y-tv", ("PT", 10): "pt-10y-tv",
    ("DE", 5): "de-5y-bbk", ("DE", 7): "de-7y-bbk", ("DE", 15): "de-15y-bbk", ("DE", 20): "de-20y-bbk",   # bond war room 1.4.1
    ("CA", 3): "ca-3y-boc", ("CA", 7): "ca-7y-boc",
}
COUNTRY = {"DE": ("Germany", ["GER", "BUND", "GDBR"]), "GB": ("UK", ["UK", "GILT", "GUKG"]), "JP": ("Japan", ["JPN", "JGB", "GJGB"]),
           "FR": ("France", ["FRA", "OAT", "GFRN"]), "IT": ("Italy", ["ITA", "BTP", "GBTPGR"]), "ES": ("Spain", ["ESP", "BONO", "GSPG"]),
           "CA": ("Canada", ["CAN", "GCAN"]), "AU": ("Australia", ["AUS", "GACGB"]), "CN": ("China", ["CHN", "GCNY"]),
           "IN": ("India", ["IND", "GIND"]), "KR": ("South Korea", ["KOR", "GVSK"]), "BR": ("Brazil", ["BRA", "GEBR"]),
           "MX": ("Mexico", ["MEX", "GMXN"]), "CH": ("Switzerland", ["CHE", "SWI", "GSWISS"]), "NL": ("Netherlands", ["NLD", "GNTH"]),
           "PT": ("Portugal", ["PRT", "GSPT"]), "GR": ("Greece", ["GRC", "GGGB"]), "AT": ("Austria", ["AUT", "GAGB"]),
           "BE": ("Belgium", ["BEL", "GBGB"]), "IE": ("Ireland", ["IRL", "GIGB"]), "SE": ("Sweden", ["SWE", "GSGB"]),
           "NO": ("Norway", ["NOR", "GNOR"]), "DK": ("Denmark", ["DNK", "GDGB"]), "NZ": ("New Zealand", ["NZL", "GNZGB"]),
           "ZA": ("South Africa", ["ZAF", "GSAB"]), "TR": ("Turkey", ["TUR", "GTTRY"]), "ID": ("Indonesia", ["IDN", "GIDN"]),
           "SG": ("Singapore", ["SGP", "MASB"]), "HK": ("Hong Kong", ["HKG", "HKGG"]), "PL": ("Poland", ["POL", "POGB"]),
           "CL": ("Chile", ["CHL"]), "CO": ("Colombia", ["COL"]), "RU": ("Russia", ["RUS"]), "TW": ("Taiwan", ["TWN"]),
           "FI": ("Finland", ["FIN"]), "CZ": ("Czech Republic", ["CZE"]), "HU": ("Hungary", ["HUN"]), "IL": ("Israel", ["ISR"]),
           "TH": ("Thailand", ["THA"]), "MY": ("Malaysia", ["MYS"]), "PH": ("Philippines", ["PHL"]), "VN": ("Vietnam", ["VNM"]),
           "PE": ("Peru", ["PER"]), "IS": ("Iceland", ["ISL"]), "NG": ("Nigeria", ["NGA"]), "EG": ("Egypt", ["EGY"]), "SA": ("Saudi Arabia", ["SAU"])}
TENORS = [2, 3, 5, 7, 10, 15, 20, 30]
OWN_LINES = {("TW", n) for n in (2, 5, 10, 20, 30)} | {("IS", n) for n in (2, 3, 5, 7, 10)}
FRED_10Y = {"DE", "GB", "JP", "FR", "IT", "ES", "CA", "AU", "KR", "MX", "CH", "NL", "PT", "GR", "AT", "BE", "IE", "SE", "NO", "DK", "NZ", "ZA",
            "PL", "CL", "CO", "FI", "CZ", "HU", "IL"}   # refined after ops 10306 reads FRED
# slugs the official-yields lane holds (snapshot of data/warm/official-yields/_state.json after the bond war room's
# 1.4.1 run): a tenor gets a standard name only when some source actually carries it
LANE = set(json.loads((Path(__file__).resolve().parent / "official_yield_slugs.json").read_text()))
for cc, (cname, alts) in COUNTRY.items():
    for n in TENORS:
        off = OFFICIAL.get((cc, n))
        tv = "TVC:%s%02dY" % (cc, n)
        slug = "%s-%dy-tv" % (cc.lower(), n)
        scan = "official-yields:" + slug                     # bond war room scanner bank (1.4.0), daily close
        has_scan = slug in LANE and slug != off
        fred = n == 10 and cc in FRED_10Y
        own = (cc, n) in OWN_LINES                           # Dec 28 2026: the central bank's own numbers, kept by the world yield curves engine
        if not (off or has_scan or fred or own):
            continue                                         # no source carries this tenor: no blank row on a watchlist
        ids = (["lib:worldcurves/%s%02dY" % (cc, n)] if own else []) + (["official-yields:" + off] if off else []) + ([scan] if has_scan else []) + [tv]
        if fred:
            ids.append("fred:IRLTLT01%sM156N" % cc)           # OECD monthly 10-year yield: last resort, a month behind
        keys = ["%s%02dY" % (cc, n), "%s%dY" % (cc, n), tv, "%s %dY" % (cc, n), "%s %d YEAR" % (cname.upper(), n), "%s%dYEAR" % (cname.upper().replace(" ", ""), n),
                "%s %dY" % (cname.upper(), n), "%s %d YEAR YIELD" % (cname.upper(), n), "%s %d YEAR BOND" % (cname.upper(), n)]
        if n == 10:
            keys += ["%s10" % cc, "%s 10 YEAR GOVERNMENT BOND" % cname.upper()]
        for a in alts:
            if a.startswith("G") and len(a) > 3 or a in ("MASB", "POGB", "HKGG"):
                keys += ["%s%d" % (a, n), "%s%dYR" % (a, n)]          # Bloomberg generic tickers: GDBR10, GUKG10, GJGB10
            else:
                keys += ["%s%02dY" % (a, n), "%s%dY" % (a, n), "%s %dY" % (a, n)]
        if cc == "GB":
            keys += ["UK%02dY" % n, "UK%dY" % n, "GILT%d" % n, "%dY GILT" % n, "%d YEAR GILT" % n]
        if cc == "DE":
            keys += ["BUND%d" % n, "%dY BUND" % n, "%d YEAR BUND" % n] + (["BUND"] if n == 10 else [])
        if cc == "JP":
            keys += ["JGB%d" % n, "%dY JGB" % n, "%d YEAR JGB" % n] + (["JGB"] if n == 10 else [])
        if cc == "IT":
            keys += ["BTP%d" % n, "%dY BTP" % n] + (["BTP"] if n == 10 else [])
        if cc == "FR":
            keys += ["OAT%d" % n, "%dY OAT" % n] + (["OAT"] if n == 10 else [])
        if cc == "GB" and n == 10:
            keys += ["GILT"]
        add("%s %d-year government bond yield" % (cname, n), "yield", ids, keys)
for name, ids, keys in [
    ("Italy minus Germany 10Y spread (BTP-Bund)", ["official-yields:spread-btp-bund"], ["BTPBUND", "BTP-BUND", "BTP BUND", "ITALY SPREAD", "SPREAD BTP BUND", "IT10Y-DE10Y", "BTP BUND SPREAD"]),
    # bond war room 1.4.2 banks its spread board (percentage points)
    ("France minus Germany 10Y spread (OAT-Bund)", ["official-yields:spread-oat-bund"], ["OATBUND", "OAT-BUND", "OAT BUND", "FRANCE SPREAD", "FR10Y-DE10Y"]),
    ("Spain minus Germany 10Y spread (Bono-Bund)", ["official-yields:spread-bono-bund"], ["BONOBUND", "BONO-BUND", "SPAIN SPREAD", "ES10Y-DE10Y"]),
    ("Greece minus Germany 10Y spread", ["official-yields:spread-gr-bund"], ["GRBUND", "GR-BUND", "GREECE SPREAD", "GR10Y-DE10Y"]),
    ("Portugal minus Germany 10Y spread", ["official-yields:spread-pt-bund"], ["PTBUND", "PT-BUND", "PORTUGAL SPREAD", "PT10Y-DE10Y"]),
    ("Italy minus Spain 10Y spread", ["official-yields:spread-it-es"], ["ITES", "IT-ES", "IT10Y-ES10Y", "BTP BONO"]),
    ("UK minus Germany 10Y spread (Gilt-Bund)", ["official-yields:spread-gilt-bund"], ["GILTBUND", "GILT-BUND", "GB10Y-DE10Y", "UK10Y-DE10Y"]),
    ("US minus Germany 10Y spread", ["official-yields:spread-us-bund"], ["USBUND", "US-BUND", "UST BUND", "US10Y-DE10Y"]),
    ("US minus Japan 10Y spread", ["official-yields:spread-us-jgb"], ["USJGB", "US-JGB", "UST JGB", "US10Y-JP10Y"]),
    ("Germany 2s10s curve", ["official-yields:spread-de2s10s"], ["DE2S10S", "BUND 2S10S", "GERMANY CURVE", "DE10Y-DE02Y"]),
    ("Italy 2s10s curve", ["official-yields:spread-it2s10s"], ["IT2S10S", "BTP 2S10S", "IT10Y-IT02Y"]),
    ("Japan 2s30s curve", ["official-yields:spread-jp2s30s"], ["JP2S30S", "JGB 2S30S", "JAPAN CURVE", "JP30Y-JP02Y"]),
    ("UK 5s20s curve", ["official-yields:spread-gb5s20s"], ["GB5S20S", "UK5S20S", "GILT 5S20S", "UK CURVE", "GB20Y-GB05Y"]),
    ("Canada 2s10s curve", ["official-yields:spread-ca2s10s"], ["CA2S10S", "CANADA CURVE", "CA10Y-CA02Y"]),
    ("Australia 2s10s curve", ["official-yields:spread-au2s10s"], ["AU2S10S", "AUSTRALIA CURVE", "AU10Y-AU02Y"]),
    ("Euro area AAA 10-year yield (ECB)", ["official-yields:ea-aaa-10y-ecb"], ["EA10Y", "EURO AREA 10Y", "EUROZONE 10Y", "EU10Y", "EA AAA 10Y"]),
    ("Euro area all-issuers 10-year yield (ECB)", ["official-yields:ea-all-10y-ecb"], ["EA ALL 10Y", "EURO AREA ALL 10Y"]),
]:
    add(name, "yield", ids, keys)

# ------------------------------------------------------------------ FX
G10 = ["USD", "EUR", "JPY", "GBP", "CHF", "AUD", "NZD", "CAD", "SEK", "NOK", "DKK"]
EM = ["CNH", "CNY", "HKD", "SGD", "MXN", "BRL", "ZAR", "TRY", "INR", "KRW", "TWD", "PLN", "HUF", "CZK", "ILS", "THB", "IDR", "PHP", "MYR",
      "CLP", "COP", "PEN", "RUB", "SAR", "AED", "ARS", "VND", "NGN", "EGP", "KZT"]
CCYN = {"USD": "US dollar", "EUR": "euro", "JPY": "Japanese yen", "GBP": "British pound", "CHF": "Swiss franc", "AUD": "Australian dollar",
        "NZD": "New Zealand dollar", "CAD": "Canadian dollar", "SEK": "Swedish krona", "NOK": "Norwegian krone", "DKK": "Danish krone",
        "CNH": "offshore yuan", "CNY": "Chinese yuan", "HKD": "Hong Kong dollar", "SGD": "Singapore dollar", "MXN": "Mexican peso",
        "BRL": "Brazilian real", "ZAR": "South African rand", "TRY": "Turkish lira", "INR": "Indian rupee", "KRW": "Korean won",
        "TWD": "Taiwan dollar", "PLN": "Polish zloty", "HUF": "Hungarian forint", "CZK": "Czech koruna", "ILS": "Israeli shekel",
        "THB": "Thai baht", "IDR": "Indonesian rupiah", "PHP": "Philippine peso", "MYR": "Malaysian ringgit", "CLP": "Chilean peso",
        "COP": "Colombian peso", "PEN": "Peruvian sol", "RUB": "Russian ruble", "SAR": "Saudi riyal", "AED": "UAE dirham",
        "ARS": "Argentine peso", "VND": "Vietnamese dong", "NGN": "Nigerian naira", "EGP": "Egyptian pound", "KZT": "Kazakh tenge"}
RANK = {c: i for i, c in enumerate(["EUR", "GBP", "AUD", "NZD", "USD", "CAD", "CHF", "JPY"])}  # market convention: base currency order


def pair_order(a, b):
    ra, rb = RANK.get(a, 99), RANK.get(b, 99)
    return (a, b) if ra <= rb else (b, a)


pairs = set()
for a in G10:
    for b in G10:
        if a != b:
            pairs.add(pair_order(a, b))
for e in EM:
    pairs.add(("USD", e))
    pairs.add(("EUR", e))
for base, quote in sorted(pairs, key=lambda p: (0 if "USD" in p else 1, RANK.get(p[0], 99), RANK.get(p[1], 99), p)):
    p = base + quote
    nm = "%s / %s (%s)" % (CCYN[base][0].upper() + CCYN[base][1:], CCYN[quote], p)
    ids = ["FX:" + p, "FX_IDC:" + p, "C:" + p, p + "=X"]
    keys = [p, base + "/" + quote, base + "-" + quote, base + " " + quote, p + "=X", "FX:" + p, "C:" + p, p + " CURNCY", "OANDA:" + p]
    inv = quote + base                                  # the inverse quote charts the same pair, named for what was typed
    add(nm, "fx", ids, keys)
    add("%s / %s (%s)" % (CCYN[quote][0].upper() + CCYN[quote][1:], CCYN[base], inv), "fx", ["FX_IDC:" + inv, "C:" + inv, inv + "=X"],
        [inv, quote + "/" + base, quote + "-" + base, inv + "=X"])
for name, ids, keys in [
    ("Euro (EURUSD)", ["FX:EURUSD", "C:EURUSD"], ["EURO", "EUR"]), ("Japanese yen per dollar", ["FX_IDC:USDJPY", "C:USDJPY"], ["YEN", "JPY"]),
    ("British pound", ["FX:GBPUSD", "C:GBPUSD"], ["POUND", "CABLE", "STERLING", "GBP"]), ("Swiss franc per dollar", ["FX:USDCHF"], ["SWISSIE", "CHF"]),
    ("Australian dollar", ["FX:AUDUSD"], ["AUSSIE", "AUD"]), ("New Zealand dollar", ["FX:NZDUSD"], ["KIWI", "NZD"]),
    ("Canadian dollar per US dollar", ["FX:USDCAD"], ["LOONIE", "CAD"]), ("Offshore yuan per dollar", ["FX_IDC:USDCNH", "C:USDCNH"], ["YUAN", "RENMINBI", "CNH"]),
]:
    pair = ids[0].split(":", 1)[1]     # a nickname reads every source its pair reads (FX: alone stopped Dec 13)
    for extra in ("FX_IDC:" + pair, "C:" + pair, pair + "=X"):
        if extra not in ids:
            ids = ids + [extra]
    add(name, "fx", ids, keys)

# ------------------------------------------------------------------ metals and energy spot names
SPOT = [
    ("Gold", ["GC=F", "COMEX:GC1!", "TVC:GOLD", "OANDA:XAUUSD"], ["XAUUSD", "XAU", "XAU/USD", "XAUUSD=X", "GOLDSPOT", "GOLD SPOT", "SPOT GOLD", "TVC:GOLD", "OANDA:XAUUSD", "XAU CURNCY", "GOLDPRICE", "GOLD PRICE", "GOLDUSD", "GOLD/USD"]),
    ("Silver", ["SI=F", "COMEX:SI1!", "TVC:SILVER", "OANDA:XAGUSD"], ["XAGUSD", "XAG", "XAG/USD", "SILVER", "SILVERSPOT", "SPOT SILVER", "TVC:SILVER", "XAG CURNCY", "SILVERPRICE", "SILVERUSD"]),
    ("Platinum", ["PL=F", "NYMEX:PL1!", "OANDA:XPTUSD"], ["XPTUSD", "XPT", "PLATINUM", "PLATINUMSPOT"]),
    ("Palladium", ["PA=F", "NYMEX:PA1!", "OANDA:XPDUSD"], ["XPDUSD", "XPD", "PALLADIUM"]),
    ("Copper", ["HG=F", "COMEX:HG1!"], ["COPPER", "XCUUSD", "COPPERSPOT", "DOCTOR COPPER", "TVC:COPPER", "HGCOPPER"]),
    ("WTI crude oil", ["CL=F", "NYMEX:CL1!", "TVC:USOIL", "fred:DCOILWTICO"], ["USOIL", "CRUDE", "CRUDEOIL", "CRUDE OIL", "OIL", "WTICRUDE", "WTI CRUDE", "TVC:USOIL", "XTIUSD", "WTIUSD", "USCRUDE", "DCOILWTICO", "OILPRICE", "OIL PRICE"]),
    ("Brent crude oil", ["BZ=F", "ICEEUR:BRN1!", "TVC:UKOIL", "fred:DCOILBRENTEU"], ["UKOIL", "BRENT", "BRENTCRUDE", "BRENT CRUDE", "BRENTOIL", "TVC:UKOIL", "XBRUSD", "BRN", "BRENTUSD", "DCOILBRENTEU", "CO1", "CO1 COMDTY"]),
    ("Natural gas (Henry Hub)", ["NG=F", "NYMEX:NG1!", "fred:DHHNGSP"], ["NATGAS", "NAT GAS", "NATURALGAS", "NATURAL GAS", "XNGUSD", "NGAS", "HENRYHUB", "HENRY HUB", "GAS", "DHHNGSP"]),
    ("Gasoline (RBOB)", ["RB=F", "NYMEX:RB1!"], ["GASOLINE", "RBOB", "UNLEADED"]),
    ("Heating oil", ["HO=F", "NYMEX:HO1!"], ["HEATINGOIL", "HEATING OIL", "DIESEL", "ULSD"]),
    ("Uranium (UX futures)", ["UX=F", "COMEX:UX1!"], ["URANIUM", "U3O8"]),
    ("Corn", ["ZC=F", "CBOT:ZC1!"], ["CORNFUTURES", "CORN FUTURES", "CORNPRICE"]),
    ("Wheat", ["ZW=F", "CBOT:ZW1!"], ["WHEAT", "WHEATFUTURES"]), ("Soybeans", ["ZS=F", "CBOT:ZS1!"], ["SOYBEANS", "SOYBEAN", "SOY"]),
    ("Coffee", ["KC=F", "ICEUS:KC1!"], ["COFFEE"]), ("Sugar", ["SB=F", "ICEUS:SB1!"], ["SUGAR"]), ("Cocoa", ["CC=F", "ICEUS:CC1!"], ["COCOA"]),
    ("Cotton", ["CT=F", "ICEUS:CT1!"], ["COTTON"]), ("Live cattle", ["LE=F", "CME:LE1!"], ["CATTLE", "LIVECATTLE", "LIVE CATTLE"]),
    ("Lean hogs", ["HE=F", "CME:HE1!"], ["HOGS", "LEANHOGS", "LEAN HOGS"]), ("Lumber", ["LBR=F", "CME:LBR1!"], ["LUMBER"]),
    ("Orange juice", ["OJ=F", "ICEUS:OJ1!"], ["ORANGEJUICE", "ORANGE JUICE", "OJ"]),
    ("Bloomberg commodity index", ["^BCOM"], ["BCOM", "^BCOM", "BCOM INDEX", "COMMODITYINDEX", "COMMODITY INDEX"]),
    ("S&P GSCI commodity index", ["^SPGSCI"], ["GSCI", "SPGSCI", "^SPGSCI"]),
]
for name, ids, keys in SPOT:
    add(name, "commodity", ids, keys)

# ------------------------------------------------------------------ futures (continuous front month)
FUT = [  # root, name, Yahoo, TradingView exchange form
    ("ES", "E-mini S&P 500 futures", "ES=F", "CME_MINI:ES1!"), ("MES", "Micro E-mini S&P 500 futures", "MES=F", "CME_MINI:MES1!"),
    ("NQ", "E-mini Nasdaq 100 futures", "NQ=F", "CME_MINI:NQ1!"), ("MNQ", "Micro E-mini Nasdaq 100 futures", "MNQ=F", "CME_MINI:MNQ1!"),
    ("YM", "E-mini Dow futures", "YM=F", "CBOT_MINI:YM1!"), ("MYM", "Micro E-mini Dow futures", "MYM=F", "CBOT_MINI:MYM1!"),
    ("RTY", "E-mini Russell 2000 futures", "RTY=F", "CME_MINI:RTY1!"), ("M2K", "Micro E-mini Russell 2000 futures", "M2K=F", "CME_MINI:M2K1!"),
    ("VX", "VIX futures", "VX=F", "CBOE:VX1!"), ("CL", "WTI crude oil futures", "CL=F", "NYMEX:CL1!"), ("MCL", "Micro WTI crude futures", "MCL=F", "NYMEX:MCL1!"),
    ("BZ", "Brent crude futures", "BZ=F", "NYMEX:BZ1!"), ("BRN", "Brent crude futures (ICE)", "BZ=F", "ICEEUR:BRN1!"), ("NG", "Natural gas futures", "NG=F", "NYMEX:NG1!"),
    ("RB", "RBOB gasoline futures", "RB=F", "NYMEX:RB1!"), ("HO", "Heating oil futures", "HO=F", "NYMEX:HO1!"),
    ("GC", "Gold futures", "GC=F", "COMEX:GC1!"), ("MGC", "Micro gold futures", "MGC=F", "COMEX:MGC1!"), ("SI", "Silver futures", "SI=F", "COMEX:SI1!"),
    ("HG", "Copper futures", "HG=F", "COMEX:HG1!"), ("PL", "Platinum futures", "PL=F", "NYMEX:PL1!"), ("PA", "Palladium futures", "PA=F", "NYMEX:PA1!"),
    ("ZN", "10-year Treasury note futures", "ZN=F", "CBOT:ZN1!"), ("TN", "Ultra 10-year Treasury futures", "TN=F", "CBOT:TN1!"),
    ("ZB", "30-year Treasury bond futures", "ZB=F", "CBOT:ZB1!"), ("UB", "Ultra Treasury bond futures", "UB=F", "CBOT:UB1!"),
    ("ZF", "5-year Treasury note futures", "ZF=F", "CBOT:ZF1!"), ("ZT", "2-year Treasury note futures", "ZT=F", "CBOT:ZT1!"),
    ("SR3", "3-month SOFR futures", "SR3=F", "CME:SR31!"), ("ZQ", "30-day fed funds futures", "ZQ=F", "CBOT:ZQ1!"),
    ("ZC", "Corn futures", "ZC=F", "CBOT:ZC1!"), ("ZW", "Wheat futures", "ZW=F", "CBOT:ZW1!"), ("ZS", "Soybean futures", "ZS=F", "CBOT:ZS1!"),
    ("ZM", "Soybean meal futures", "ZM=F", "CBOT:ZM1!"), ("ZL", "Soybean oil futures", "ZL=F", "CBOT:ZL1!"), ("KE", "KC wheat futures", "KE=F", "CBOT:KE1!"),
    ("KC", "Coffee futures", "KC=F", "ICEUS:KC1!"), ("SB", "Sugar futures", "SB=F", "ICEUS:SB1!"), ("CC", "Cocoa futures", "CC=F", "ICEUS:CC1!"),
    ("CT", "Cotton futures", "CT=F", "ICEUS:CT1!"), ("LE", "Live cattle futures", "LE=F", "CME:LE1!"), ("HE", "Lean hog futures", "HE=F", "CME:HE1!"),
    ("GF", "Feeder cattle futures", "GF=F", "CME:GF1!"), ("DX", "US dollar index futures", "DX=F", "ICEUS:DX1!"),
    ("6E", "Euro FX futures", "6E=F", "CME:6E1!"), ("6J", "Japanese yen futures", "6J=F", "CME:6J1!"), ("6B", "British pound futures", "6B=F", "CME:6B1!"),
    ("6A", "Australian dollar futures", "6A=F", "CME:6A1!"), ("6C", "Canadian dollar futures", "6C=F", "CME:6C1!"), ("6S", "Swiss franc futures", "6S=F", "CME:6S1!"),
    ("6M", "Mexican peso futures", "6M=F", "CME:6M1!"), ("BTC", "CME Bitcoin futures", "BTC=F", "CME:BTC1!"), ("MBT", "CME Micro Bitcoin futures", "MBT=F", "CME:MBT1!"),
    ("ETH", "CME Ether futures", "ETH=F", "CME:ETH1!"), ("FDAX", "DAX futures (Eurex)", "^GDAXI", "EUREX:FDAX1!"), ("FESX", "Euro Stoxx 50 futures (Eurex)", "^STOXX50E", "EUREX:FESX1!"),
    ("FGBL", "Euro Bund futures (Eurex)", "FGBL=F", "EUREX:FGBL1!"), ("NKD", "Nikkei 225 futures (CME)", "NKD=F", "CME:NKD1!"),
    ("HSI", "Hang Seng futures", "^HSI", "HKEX:HSI1!"), ("Z", "FTSE 100 futures", "^FTSE", "ICEEUR:Z1!"),
]
FUT_AT = {}
MICRO_OF = {"MES": "ES=F", "MNQ": "NQ=F", "MYM": "YM=F", "M2K": "RTY=F", "MCL": "CL=F", "MGC": "GC=F"}  # a micro contract quotes the full one's price
for root, name, yh, tv in FUT:
    ids = [yh, tv] + ([MICRO_OF[root]] if root in MICRO_OF else [])
    keys = [root + "1!", root + "=F", "/" + root, "@" + root, root + "1", root + "!", root + " FUTURES", root + "FUTURES", root + "1 COMDTY", root + "1 INDEX",
            root + "2!", "CONTINUOUS " + root, tv]
    if root in ("ES", "NQ", "YM", "RTY"):
        keys += [root + "MINI", "E-MINI " + root, "EMINI" + root]
    FUT_AT[root] = add(name, "future", ids, keys)
for name, ids, keys in [("E-mini S&P 500 futures", ["ES=F", "CME_MINI:ES1!"], ["SPFUTURES", "S&P FUTURES", "SPX FUTURES", "EMINI", "E-MINI", "SP FUTURES", "SPMINI"]),
                        ("E-mini Nasdaq 100 futures", ["NQ=F", "CME_MINI:NQ1!"], ["NASDAQ FUTURES", "NQ FUTURES", "NDX FUTURES"]),
                        ("E-mini Dow futures", ["YM=F", "CBOT_MINI:YM1!"], ["DOW FUTURES"])]:
    add(name, "future", ids, keys)

# ------------------------------------------------------------------ crypto
COINS = [("BTC", "Bitcoin"), ("ETH", "Ether"), ("SOL", "Solana"), ("XRP", "XRP"), ("BNB", "BNB"), ("ADA", "Cardano"), ("DOGE", "Dogecoin"),
         ("AVAX", "Avalanche"), ("DOT", "Polkadot"), ("LINK", "Chainlink"), ("LTC", "Litecoin"), ("BCH", "Bitcoin Cash"), ("TRX", "Tron"),
         ("TON", "Toncoin"), ("SHIB", "Shiba Inu"), ("XLM", "Stellar"), ("ATOM", "Cosmos"), ("UNI", "Uniswap"), ("NEAR", "Near"), ("APT", "Aptos"),
         ("ARB", "Arbitrum"), ("OP", "Optimism"), ("SUI", "Sui"), ("ETC", "Ethereum Classic"), ("FIL", "Filecoin"), ("ICP", "Internet Computer"),
         ("HBAR", "Hedera"), ("VET", "VeChain"), ("ALGO", "Algorand"), ("AAVE", "Aave"), ("MKR", "Maker"), ("INJ", "Injective"), ("PEPE", "Pepe"),
         ("POL", "Polygon"), ("XMR", "Monero"), ("HYPE", "Hyperliquid"), ("TAO", "Bittensor"), ("RENDER", "Render"),
         ("WIF", "dogwifhat"), ("BONK", "Bonk"), ("SEI", "Sei"), ("TIA", "Celestia"), ("LDO", "Lido"), ("CRV", "Curve"), ("ENA", "Ethena")]
for sym, nm in COINS:
    ids = [sym + "-USD", "X:" + sym + "USD", "COINBASE:" + sym + "USD", "BINANCE:" + sym + "USDT"]
    keys = [sym + "USD", sym + "/USD", sym + "-USD", sym + " USD", sym + "USDT", sym + "/USDT", sym + "-USDT", sym + "USDC", sym + ".X", "X:" + sym + "USD",
            "COINBASE:" + sym + "USD", "BINANCE:" + sym + "USDT", "BITSTAMP:" + sym + "USD", "KRAKEN:" + sym + "USD", "CRYPTO:" + sym + "USD",
            sym + "USD.P", sym + "USDT.P", sym + " CURNCY", nm.upper(), nm.upper().replace(" ", ""), nm.upper() + " PRICE", sym + "SPOT"]
    if sym == "BTC":
        keys += ["XBTUSD", "XBT", "XBT/USD", "BITCOIN", "BTCUSD SPOT", "KRAKEN:XBTUSD", "XBTUSD CURNCY", "INDEX:BTCUSD"]
    if sym == "ETH":
        keys += ["ETHEREUM", "ETHER"]
    if sym == "POL":                      # MATIC was renamed POL in 2024; MATIC-USD stopped trading in October 2025
        keys += ["MATICUSD", "MATIC/USD", "MATIC-USD", "MATIC USD", "MATICUSDT", "MATIC", "MATIC CURNCY", "BINANCE:MATICUSDT", "COINBASE:MATICUSD",
                 "X:MATICUSD", "POLYGON MATIC"]
    add("%s (%s/USD)" % (nm, sym), "crypto", ids, keys)
for name, ids, keys in [
    ("Bitcoin dominance (share of crypto market value)", ["CRYPTOCAP:BTC.D"], ["BTC.D", "BTCD", "BTC DOMINANCE", "BITCOIN DOMINANCE", "DOMINANCE"]),
    ("Ether dominance", ["CRYPTOCAP:ETH.D"], ["ETH.D", "ETH DOMINANCE"]),
    ("Stablecoin dominance (share of crypto market value)", ["CRYPTOCAP:STABLE.C.D"], ["STABLE.C.D", "USDT.D", "USDT DOMINANCE", "STABLECOIN DOMINANCE", "STABLE DOMINANCE"]),
    ("DeFi market value", ["CRYPTOCAP:TOTALDEFI"], ["TOTALDEFI", "DEFI MARKET CAP", "DEFI"]),
    ("DeFi dominance", ["CRYPTOCAP:TOTALDEFI.D"], ["TOTALDEFI.D", "DEFI DOMINANCE"]),
    ("Crypto market value excluding stablecoins", ["CRYPTOCAP:TOTALES"], ["TOTALES"]),
    ("Crypto market value excluding bitcoin and stablecoins", ["CRYPTOCAP:TOTAL2ES"], ["TOTAL2ES"]),
    ("Crypto market value excluding bitcoin, ether and stablecoins", ["CRYPTOCAP:TOTAL3ES"], ["TOTAL3ES"]),
    ("Total crypto market value", ["CRYPTOCAP:TOTAL"], ["TOTAL", "TOTALCAP", "TOTAL CRYPTO", "CRYPTO MARKET CAP", "TOTAL MARKET CAP", "CRYPTOCAP:TOTAL"]),
    ("Crypto market value excluding bitcoin", ["CRYPTOCAP:TOTAL2"], ["TOTAL2", "ALTCOIN MARKET CAP", "ALTS"]),
    ("Crypto market value excluding bitcoin and ether", ["CRYPTOCAP:TOTAL3"], ["TOTAL3"]),
]:
    add(name, "crypto", ids, keys)

# ------------------------------------------------------------------ Bloomberg and institutional names (2026-12-18)
# Khalid: "Use bloomberg and top institutional and hedge fund mapping methods to cover most the data and make finding it easier."
# Bloomberg generic futures: <root>1 <yellow key> is the front month (TY1 Comdty = 10-year note, CO1 Comdty = Brent).
BBG_FUT = {  # our root -> (Bloomberg roots, yellow key)
    "ES": (["ES"], "INDEX"), "NQ": (["NQ"], "INDEX"), "YM": (["DM"], "INDEX"), "RTY": (["RTA"], "INDEX"), "VX": (["UX"], "INDEX"),
    "FDAX": (["GX"], "INDEX"), "FESX": (["VG"], "INDEX"), "NKD": (["NX", "NK", "NH"], "INDEX"), "HSI": (["HI"], "INDEX"), "Z": (["Z "], "INDEX"),
    "ZN": (["TY"], "COMDTY"), "ZB": (["US"], "COMDTY"), "ZF": (["FV"], "COMDTY"), "ZT": (["TU"], "COMDTY"), "UB": (["WN"], "COMDTY"),
    "TN": (["UXY"], "COMDTY"), "SR3": (["SFR"], "COMDTY"), "ZQ": (["FF"], "COMDTY"), "FGBL": (["RX"], "COMDTY"),
    "CL": (["CL"], "COMDTY"), "BZ": (["CO"], "COMDTY"), "NG": (["NG"], "COMDTY"), "RB": (["XB"], "COMDTY"), "HO": (["HO"], "COMDTY"),
    "GC": (["GC"], "COMDTY"), "SI": (["SI"], "COMDTY"), "HG": (["HG"], "COMDTY"), "PL": (["PL"], "COMDTY"), "PA": (["PA"], "COMDTY"),
    "ZC": (["C "], "COMDTY"), "ZW": (["W "], "COMDTY"), "ZS": (["S "], "COMDTY"), "ZM": (["SM"], "COMDTY"), "ZL": (["BO"], "COMDTY"),
    "KE": (["KW"], "COMDTY"), "KC": (["KC"], "COMDTY"), "SB": (["SB"], "COMDTY"), "CC": (["CC"], "COMDTY"), "CT": (["CT"], "COMDTY"),
    "LE": (["LC"], "COMDTY"), "HE": (["LH"], "COMDTY"), "GF": (["FC"], "COMDTY"), "DX": (["DX"], "CURNCY"),
    "6E": (["EC"], "CURNCY"), "6J": (["JY"], "CURNCY"), "6B": (["BP"], "CURNCY"), "6A": (["AD"], "CURNCY"), "6C": (["CD"], "CURNCY"),
    "6S": (["SF"], "CURNCY"), "6M": (["PE"], "CURNCY"), "BTC": (["BTC"], "CURNCY"),
}
for root, (bbg, yk) in BBG_FUT.items():
    keys = []
    for b in bbg:
        keys += [b + "1 " + yk, b.strip() + "1 " + yk]
        if b.strip() == b:
            keys += [b + "1"]                         # TY1, CO1, XB1 (one-letter roots only with the yellow key)
    claim(FUT_AT[root], keys)

# Bloomberg index tickers on entries we already have (yellow key Index)
for name, keys in [
    ("S&P 500", ["SPX INDEX"]), ("Nasdaq 100", ["NDX INDEX"]), ("Russell 1000", ["RIY", "RIY INDEX"]),
    ("Russell 3000", ["RAY", "RAY INDEX"]), ("Russell 2000", ["RTY INDEX"]), ("Dow Jones Industrial Average", ["INDU INDEX"]),
]:
    try:
        claim(entry(name), keys)
    except StopIteration:
        pass
for name, ids, keys in [
    ("S&P 500 total return", ["^SP500TR"], ["SPXT", "SPXT INDEX", "SP500TR", "^SP500TR", "S&P 500 TOTAL RETURN", "SPX TOTAL RETURN", "SPXTR"]),
    ("Euro Stoxx 50 volatility (VSTOXX)", ["STOXX:V2TX", "^V2TX"], ["V2X", "V2X INDEX", "VSTOXX", "^V2TX", "V2TX"]),
]:
    add(name, "index", ids, keys)

# Bloomberg rate and money-market tickers on entries we already have
for name, keys in [
    ("US 10Y minus 2Y Treasury spread", ["USYC2Y10", "USYC2Y10 INDEX", "USGG2YR-USGG10YR"]),
    ("US 10Y minus 3M Treasury spread", ["USYC3M10", "USYC3M10 INDEX"]),
    ("Effective fed funds rate", ["FEDL01", "FEDL01 INDEX", "FDTR INDEX"]),
    ("SOFR", ["SOFRRATE INDEX", "SOFR INDEX"]),
    ("Fed balance sheet (total assets)", ["FARBAST", "FARBAST INDEX"]),
    ("Initial jobless claims", ["INJCJC", "INJCJC INDEX"]),
    ("US unemployment rate", ["USURTOT INDEX"]),
    ("US payrolls", ["NFP TCH", "NFP TCH INDEX", "NFP T"]),
    ("US CPI (all items)", ["CPI YOY INDEX", "CPURNSA", "CPURNSA INDEX", "CPI CHNG", "CPI CHNG INDEX"]),
    ("US core CPI", ["CPI XYOY", "CPI XYOY INDEX", "CPUPXCHG", "CPUPXCHG INDEX"]),
    ("US core PCE prices", ["PCE CYOY", "PCE CYOY INDEX", "PCE CMOM"]),
    ("US retail sales", ["RSTAMOM", "RSTAMOM INDEX", "RSTAXMOM"]),
    ("US industrial production", ["IP CHNG", "IP CHNG INDEX", "IP INDEX"]),
    ("US housing starts", ["NHSPSTOT", "NHSPSTOT INDEX"]),
    ("University of Michigan consumer sentiment", ["CONSSENT", "CONSSENT INDEX"]),
    ("US real GDP", ["GDP CUR$", "GDP CQOQ INDEX"]),
    ("US M2 money supply", ["M2 INDEX", "M2% YOY"]),
    ("Reverse repo (ON RRP)", ["RRPONTTL", "RRPONTTL INDEX"]),
]:
    try:
        claim(entry(name), keys)
    except StopIteration:
        pass

# economic releases under their Bloomberg ticker (FRED series, each release's own record)
for name, ids, keys in [
    ("US real GDP growth (quarter on quarter, annualised)", ["fred:A191RL1Q225SBEA"], ["GDP CQOQ", "GDPCQOQ", "A191RL1Q225SBEA", "GDP GROWTH", "REAL GDP GROWTH"]),
    ("Atlanta Fed GDPNow", ["fred:GDPNOW"], ["GDPNOW", "GDP NOW", "GDPNOW INDEX", "ATLANTA FED GDP"]),
    ("Continuing jobless claims", ["fred:CCSA"], ["CCSA", "INJCSP", "INJCSP INDEX", "CONTINUING CLAIMS", "CONTINUINGCLAIMS"]),
    ("US building permits", ["fred:PERMIT"], ["PERMIT", "NHSPATOT", "NHSPATOT INDEX", "BUILDING PERMITS", "BUILDINGPERMITS"]),
    ("US job openings (JOLTS)", ["fred:JTSJOL"], ["JTSJOL", "JOLTTOTL", "JOLTTOTL INDEX", "JOLTS", "JOB OPENINGS", "JOBOPENINGS"]),
    ("US average hourly earnings", ["fred:CES0500000003"], ["CES0500000003", "AHE", "AHE YOY", "AHE YOY%", "USHETOT", "AVERAGE HOURLY EARNINGS", "WAGES"]),
    ("US PCE prices (headline)", ["fred:PCEPI"], ["PCEPI", "PCE DEFY", "PCE DEFY INDEX", "PCE DEFLATOR", "HEADLINE PCE"]),
    ("US producer prices (final demand)", ["fred:PPIFIS"], ["PPIFIS", "PPI", "US PPI", "FDIDFDMO", "FDIDFDMO INDEX", "PRODUCER PRICES"]),
    ("US durable goods orders", ["fred:DGORDER"], ["DGORDER", "DGNOCHNG", "DGNOCHNG INDEX", "DURABLE GOODS", "DURABLEGOODS"]),
    ("US trade balance", ["fred:BOPGSTB"], ["BOPGSTB", "USTBTOT", "USTBTOT INDEX", "TRADE BALANCE", "TRADEBALANCE"]),
    ("US capacity utilization", ["fred:TCU"], ["TCU", "CPTICHNG", "CPTICHNG INDEX", "CAPACITY UTILIZATION", "CAPACITYUTILIZATION"]),
    ("S&P CoreLogic Case-Shiller 20-city home prices", ["fred:SPCS20RSA"], ["SPCS20RSA", "SPCS20", "SPCS20Y%", "SPCS20Y% INDEX", "CASE SHILLER", "CASESHILLER", "HOME PRICES"]),
    ("Case-Shiller US national home price index", ["fred:CSUSHPINSA"], ["CSUSHPINSA", "CASE SHILLER NATIONAL", "SPCSUSA", "HPI"]),
    ("Moody's Baa corporate bond yield", ["fred:BAA", "fred:DBAA"], ["BAA", "DBAA", "MOODCBAA", "MOODCBAA INDEX", "BAA YIELD"]),
    ("Moody's Aaa corporate bond yield", ["fred:AAA", "fred:DAAA"], ["AAA", "DAAA", "MOODCAAA", "MOODCAAA INDEX", "AAA YIELD"]),
    ("Moody's Baa minus 10Y Treasury spread", ["fred:BAA10Y"], ["BAA10Y", "BAA SPREAD", "BAA10Y SPREAD"]),
    ("US 10Y term premium (Kim-Wright)", ["fred:THREEFYTP10"], ["THREEFYTP10", "TERM PREMIUM", "TERMPREMIUM", "10Y TERM PREMIUM", "ACMTP10"]),
    ("US personal saving rate", ["fred:PSAVERT"], ["PSAVERT", "SAVING RATE", "SAVINGS RATE", "PITLSAVR"]),
    ("US labour force participation rate", ["fred:CIVPART"], ["CIVPART", "PARTICIPATION RATE", "USLFPRT"]),
    ("US new home sales", ["fred:HSN1F"], ["HSN1F", "NHSLTOT", "NHSLTOT INDEX", "NEW HOME SALES"]),
    ("US existing home sales", ["fred:EXHOSLUSM495S"], ["EXHOSLUSM495S", "ETSLTOTL", "ETSLTOTL INDEX", "EXISTING HOME SALES"]),
    ("OECD composite leading indicator, US", ["fred:USALOLITOAASTSAM"], ["USALOLITOAASTSAM", "OECD CLI US", "US CLI", "OECDCLIUS"]),
    ("Chicago Fed national activity index", ["fred:CFNAI"], ["CFNAI", "CFNAI INDEX"]),
    ("Senior loan officer survey (tightening, C&I large firms)", ["fred:DRTSCILM"], ["DRTSCILM", "SLOOS", "LOAN OFFICER SURVEY"]),
    ("Kansas City Fed financial stress", ["fred:KCFSI"], ["KCFSI", "KC FINANCIAL STRESS"]),
]:
    add(name, "rate", ids, keys)



def check():
    bad = [k for k in KEYS if k in LISTED]
    assert not bad, bad
    for name, kind, ids, keys in ENTRIES:
        assert ids, name
        assert all(isinstance(i, str) and i for i in ids), name
    return True


_PLAIN = re.compile(r"^[A-Z0-9][A-Z0-9.!_]*$")
_OWN = re.compile(r"(^\\^)|(=F$)|(=X$)|(-USD[TC]?$)|:")
_YK = re.compile(r"(INDEX|GOVT|CURNCY|COMDTY|EQUITY|CORP|MTGE|MUNI|PFD)$")


def canonical(e):
    """The id a search row and a watchlist line carry: the first plain key the entry owns (US10Y, DXY, SPX, ES1!),
    else its first candidate id."""
    for k in e[3]:
        if _PLAIN.match(k) and not _OWN.search(k) and len(k) <= 14:
            return k
    return e[2][0]


def build():
    check()
    entries = [[e[0], e[1], e[2], canonical(e)] for e in ENTRIES]
    doc = {"version": VERSION, "n_entries": len(entries), "n_keys": len(KEYS), "listed_refused": sorted({k for k, _ in CLAIMS}),
           "entries": entries, "keys": dict(sorted(KEYS.items()))}
    return doc


def main():
    doc = build()
    OUT_JSON.write_text(json.dumps(doc, separators=(",", ":"), ensure_ascii=False) + "\n")
    OUT_LIB.write_text(OUT_JSON.read_text())
    OUT_JS.write_text("/* generated by scripts/build_std_names.py; do not edit by hand */\nwindow.JH_STD_NAMES=" +
                      json.dumps(doc, separators=(",", ":"), ensure_ascii=False) + ";\n")
    print("entries", doc["n_entries"], "keys", doc["n_keys"], "refused (real listings)", len(doc["listed_refused"]),
          "json bytes", OUT_JSON.stat().st_size)
    return 0


if __name__ == "__main__":
    sys.exit(main())

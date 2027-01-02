"""justhodl-strength - relative strength vs the S&P 500 and the long-accumulation / tight-spread detector, computed
daily from the Polygon EOD bank into data/strength.json (Khalid, 2026-11-04: "Strength vs S&P 500 ... most matched
fund flows is missing; also improve the strength and add which one has been in long accumulation with very very tight
price spread").

A READER. Nothing is fetched from a provider: daily bars come from the Polygon EOD bank (data/warm/polygon-full/eod,
justhodl-polygon-eod, 03:10 UTC), fund flows from the native ETF desk (data/etf-desk-research.json, 23:05 UTC) with the
canonical 300-fund packet as the fallback, the smart-money read from the 13F book's per-ticker table
(data/13f-tickers.json, 16:37 UTC), names / sectors from FMP's banked profile bulk, the S&P 500 list from the FMP walker.
Every figure is derived from those dated artifacts and stamped with their dates; a figure that cannot be computed is
null, never guessed.

UNIVERSE  the strength desk (the page's four sleeves: ETF / STOCK / METAL / CRYPTO, 52 names), the configured ETF desk
(116 funds), the S&P 500 constituents, and the 13F cohort's most widely held stocks - deduplicated, each row carrying
the scopes it belongs to. Bars: the last 520 sessions.

STRENGTH  excess return vs SPY (pp) on 1 / 5 / 21 / 63 / 126 / 252 sessions; the composite is 10 / 20 / 30 / 25 / 15 on
1d / 5d / 21d / 63d / 126d (the page's old 35 / 30 / 20 / 15 on 1d / 5d / 21d / 63d was day-heavy); `strength` is the
universe percentile (0-100) of the same weights applied to cross-sectional z-scores, so horizons with different
dispersion count equally; RS trend = annualized OLS slope of the log RS line over 63 sessions; RS consistency = share
of the last 63 sessions whose rolling 21-session excess return was positive; information ratio = 63-session excess
return over its own tracking volatility; Mansfield RS = RS line vs its 252-session mean; 52-week position; SMA 50/200.

COIL  the longest trailing run of sessions whose closes all fit inside 6% / 10% / 15% of the last close (lengths L6,
L10, L15); the chosen base is the (length, range) pair scoring best; score 0-100 = base length (up to 35) + tightness
(up to 30) + Bollinger-width squeeze percentile (up to 10) + volume dry-up (up to 8) + accumulation inside the base
(Chaikin money flow and up-volume / down-volume, up to 12) + relative strength holding through the base (up to 5).
Tiers: VERY TIGHT (closes inside 6% for >= 40 sessions), TIGHT (inside 10% for >= 40), LONG BASE (inside 15% for >= 120),
FORMING (inside 10% for >= 20) - each only when the base is a contraction (at most 60% of the instrument's own
252-session close range), so cash-like funds never coil. Fund flows and 13F stances are shown beside the coil as
corroboration; they never enter the price score.

FLOWS  for a configured fund: the fund's OWN latest 1 / 5 / 21 reporting-observation windows (USD and % of reported
assets) and whether the SPY-aligned windows matched; for a stock: the 13F cohort's holders now / prior, bull / bear
manager votes, net dollars at reported prices and the stance. A reported position is not a trade.

1.0.7 (Khalid 2026-11-05: "Today would be a good day to test strong stocks engine and thesis. The strongest stocks should
have held up and either stayed flat went a little bit up or went down less than sp500 dump today. Test that engine. Also
make sure it covers all asset classes: stocks, etfs, bonds, high yields bonds, gold, silver, metal everything"):
ASSET CLASSES  every row carries asset_class / class_sub (stock; equity_etf broad / sector / factor; country; bond;
high_yield; cash; gold; silver; metals; commodity; currency; crypto; volatility; leveraged) from an explicit map over
the sleeves and the ETF desk, then the fund's name; the sleeves grew to cover every class (SECTOR, COUNTRY, BOND, HIGH
YIELD, METAL, COMMODITY, CURRENCY, CRYPTO, VOLATILITY); leveraged / inverse funds are labelled and kept OUT of the
ranks and boards (a 3x inverse fund would top every dump day); strength_in_class = the percentile inside the row's
class; boards.by_class = each class's breadth, best and worst.
THESIS  the engine tests its own thesis every run, walk-forward: for each of the last 252 sessions the universe is
re-ranked exactly as the live desk does it from the closes through the SESSION BEFORE (same horizons, weights,
cross-sectional z, percentile -> decile), then every name's return on the session itself is measured against SPY. On
every session SPY fell at least 1% ("dump day") the block records, for the whole ranked universe and for stocks alone,
the top decile's mean return / excess / hit rate (beat SPY) / held-up share (flat, up, or down less than SPY), the
bottom decile's, every decile's mean excess, and each asset class's behaviour; the summary over all dump days and over
all days (does the rank order persist the next session) is the base rate; `last_session` is today's test. Written to
data/strength.json and, every run, to data/strength/history/<as_of>.json.gz.

1.0.12 (daily health run 2026-11-09, ops 6765): A THIN DAY IS NOT A SESSION. The Polygon EOD bank folded Saturday
2026-11-07's grouped file (271 straggler symbols market-wide - Polygon answers a non-session with late prints) and its
manifest named that Saturday the last session. The desk took the manifest's word: 834 of 852 rows became "stale" (their
last bar was Friday's), the Sunday and Monday runs ranked 18 names - the stragglers, on a bar that is not a close - and
labelled the desk as of a Saturday. Now the session the desk stands on is read from the bars themselves
(`effective_session`): the newest day that the benchmark AND at least a quarter of the banked universe carry. Bars dated
after it are left out of every series (never deleted from the bank), the desk is as of that session, and the days set
aside are named in `bank.thin_days` next to `bank.manifest_last_session`. On an ordinary day nothing changes.

1.1.0 (Khalid 2026-11-20, the S&P 500 down 2%: "today everything is dumping hard however i cant see which stocks and
etfs are showing strength and dumping less than sp500"): THE WHOLE MARKET. After the desk's own artifact is written the
run measures every listed common stock and plain ETF that trades (wide.py: the factor book's universe, the leaders
engine's history hygiene) and writes data/strength-wide.json - one row per name with the last session's bar, the close
before it, excess return vs SPY on 1 / 5 / 21 / 63 / 126 sessions, the composite's percentile among its kind (now and
one session earlier), the dump-day and rally-day record of the last 63 sessions, and the engine's own read of the last
session (up / flat / down less / down more than SPY by size, sector, asset class and rank carried in). The page lays
today's forming bars (the 5-minute Polygon lane) over that table, so the desk can be read while the index is falling.
The pass is guarded: it cannot delay or damage data/strength.json, and it never publishes a partial table.
"""
from __future__ import annotations

import json
import math
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import gzip

import boto3

import chain_guard          # the fleet-wide trigger cap: every engine start is admitted, counted and stamped
import polygon_bankfirst    # aws/shared: the Polygon EOD bank's layout (ROOT, MANIFEST, FIELDS); rows are read here, thread-safely
import fmp_bank             # aws/shared: the FMP warehouse reader (profiles, walker lists) - S3 only
import universe_flow        # aws/shared: a fund's flow from the issuers' daily figures (the paid history stopped on 2026-12-09)
try:
    import etf_desk_catalog  # aws/shared: the configured ETF desk (116 funds)
except Exception:  # noqa: BLE001
    etf_desk_catalog = None

VERSION = "1.1.1"
CONTRACT = "strength.v1"
ENGINE = "justhodl-strength"
S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
OUT_KEY = os.environ.get("OUT_KEY", "data/strength.json")
HISTORY_PREFIX = os.environ.get("HISTORY_PREFIX", "data/strength/history/")   # 1.0.7: every run keeps the artifact as of its session
WIDE_KEY = os.environ.get("WIDE_KEY", "data/strength-wide.json")               # 1.1.0: every listed stock and ETF against SPY (wide.py)
DESK_KEY = os.environ.get("ETF_DESK_KEY", "data/etf-desk-research.json")
CANON_KEY = os.environ.get("FLOW_CANON_KEY", "data/provider-fund-flow-research.json")
TICKERS_KEY = os.environ.get("TICKERS_13F_KEY", "data/13f-tickers.json")
ACTIONS_INDEX_KEY = "data/corporate-actions-index.json"            # justhodl-corporate-actions: Polygon splits / dividends per ticker
ACTIONS_PREFIX = "data/corporate-actions/"
COMMON_RATIOS = (2.0, 3.0, 4.0, 5.0, 6.0, 8.0, 10.0, 15.0, 20.0, 25.0, 50.0, 1.5, 0.5, 1 / 3, 0.25, 0.2, 0.125, 0.1, 2 / 3, 0.05, 0.04, 0.02)
BENCH = "SPY"
LOOKBACK = int(os.environ.get("LOOKBACK_SESSIONS", "520"))
MAX_UNIVERSE = int(os.environ.get("MAX_UNIVERSE", "1200"))
F13_TOP = int(os.environ.get("F13_TOP", "300"))            # most widely held 13F stocks admitted to the universe
BOARD = int(os.environ.get("BOARD_ROWS", "40"))
SPARK = 60
MIN_SESSIONS = 70                                          # below this a row carries bars but no strength
THREADS = 12
THIN_SHARE = 0.25                                          # 1.0.12: a day fewer than a quarter of the banked universe carries is not a session
RESERVE_S = 45.0                                           # seconds kept for the rows, the boards and the put
DESK_BUDGET_S = 300.0                                      # 1.1.0: the desk's own build keeps the budget it always had; the rest of the run belongs to the whole-market pass
WEIGHTS = (("d", 0.10), ("w", 0.20), ("m", 0.30), ("q", 0.25), ("h", 0.15))
HORIZONS = (("d", 1), ("w", 5), ("m", 21), ("q", 63), ("h", 126), ("y", 252))
BASE_TIERS = ((6.0, 40), (10.0, 40), (15.0, 120))       # (close range %, sessions) -> VERY TIGHT / TIGHT / LONG BASE; FORMING = 10% over 20
BASE_MAX = 260
THESIS_DAYS = int(os.environ.get("THESIS_DAYS", "252"))      # sessions walked forward by the thesis test
DUMP_PCT = float(os.environ.get("DUMP_PCT", "-1.0"))         # an S&P 500 session at or under this is a dump day
FLAT_PCT = 0.25                                              # |move| inside this = flat
THESIS_MIN_ROWS = int(os.environ.get("THESIS_MIN_ROWS", "20"))  # a session needs this many ranked names to count
RALLY_PCT = float(os.environ.get("RALLY_PCT", "1.0"))        # an S&P 500 session at or above this is a rally day
THESIS_WINDOWS = (21, 63, 252)                               # 1.0.8 (Khalid: "a year back might give you stale data ... a month or a quarter back")
ASYM_N = 63                                                  # the asymmetry read: trailing sessions for down-day / up-day excess
BIG_N = 126                                                  # the big-days read: trailing sessions for the dump-day / rally-day excess (>= BIG_MIN of each)
BIG_MIN = 3
PREDICTORS = ("strength", "asymmetry", "bigdays")                 # the thesis test's definitions of "strong" (1.0.9)
FUND_SPLIT_TOL = 1.15                                        # 1.0.9: a fund's fresh split snaps to a common ratio within 15% (its sector moves on the split day too)
BANK_SPLITS_ROOT = "data/warm/polygon-bank/splits/"          # 1.0.11: Polygon's split reference (execution_date, split_from, split_to) in monthly windows, written by justhodl-polygon-bank
RECORDED_MIN_LN = math.log(1.25)                             # a recorded split smaller than 5-for-4 is left alone: its print is inside ordinary daily moves
RECORDED_TOL_LN = math.log(1.15)                             # a recorded split is applied when the bars print it within 15% on the execution session or the next two
ASYM_SHORT = 21
IND_MIN = 3                                                  # an industry read needs this many ranked stocks in the universe
IND_CONFIRM_PCT = 70.0                                       # an industry at or above this percentile confirms its members
LEADERS_KEY = os.environ.get("LEADERS_KEY", "data/leaders.json")   # the leaders desk's industry table (every FMP industry's five largest)

SLEEVES = {
    "ETF": [("QQQ", "Nasdaq 100"), ("IWM", "Russell 2000"), ("DIA", "Dow 30"), ("XLK", "Technology"), ("SMH", "Semis"), ("XLF", "Financials"),
            ("XLE", "Energy"), ("XLU", "Utilities"), ("XLP", "Staples"), ("XLV", "Health Care"), ("XLI", "Industrials"), ("XLY", "Discretionary"),
            ("GLD", "Gold"), ("TLT", "Long Treasury"), ("HYG", "High Yield"), ("EEM", "Emerging Mkts"), ("FXI", "China"), ("EWJ", "Japan"),
            ("KRE", "Regional Banks"), ("XBI", "Biotech")],
    "STOCK": [("AAPL", "Apple"), ("MSFT", "Microsoft"), ("NVDA", "NVIDIA"), ("AMZN", "Amazon"), ("META", "Meta"), ("GOOGL", "Alphabet"),
              ("TSLA", "Tesla"), ("AVGO", "Broadcom"), ("JPM", "JPMorgan"), ("LLY", "Eli Lilly"), ("XOM", "Exxon"), ("UNH", "UnitedHealth"),
              ("V", "Visa"), ("MA", "Mastercard"), ("HD", "Home Depot"), ("COST", "Costco"), ("NFLX", "Netflix"), ("AMD", "AMD"),
              ("ORCL", "Oracle"), ("JNJ", "J&J")],
    "SECTOR": [("XLK", "Technology"), ("SMH", "Semis"), ("SOXX", "Semis (SOXX)"), ("XLF", "Financials"), ("KRE", "Regional Banks"), ("XLE", "Energy"),
               ("XOP", "Oil & Gas E&P"), ("OIH", "Oil Services"), ("XLU", "Utilities"), ("XLP", "Staples"), ("XLV", "Health Care"), ("XBI", "Biotech"),
               ("IBB", "Biotech (IBB)"), ("XLI", "Industrials"), ("ITA", "Aerospace & Defense"), ("PAVE", "Infrastructure"), ("XLY", "Discretionary"),
               ("XRT", "Retail"), ("XHB", "Homebuilders"), ("ITB", "Home Construction"), ("XLB", "Materials"), ("XLRE", "Real Estate"), ("XLC", "Communication"),
               ("IGV", "Software"), ("HACK", "Cyber"), ("ARKK", "ARK Innovation"), ("KWEB", "China Internet"), ("JETS", "Airlines"), ("TAN", "Solar"), ("URA", "Uranium")],
    "COUNTRY": [("EFA", "EAFE"), ("IEFA", "EAFE (IEFA)"), ("VEA", "Developed ex-US"), ("EEM", "Emerging Mkts"), ("VWO", "Emerging (VWO)"), ("FXI", "China"),
                ("MCHI", "China (MCHI)"), ("ASHR", "China A-shares"), ("EWJ", "Japan"), ("EWY", "Korea"), ("EWT", "Taiwan"), ("INDA", "India"), ("EWZ", "Brazil"),
                ("EWW", "Mexico"), ("ARGT", "Argentina"), ("ECH", "Chile"), ("EPU", "Peru"), ("ILF", "Latin America"), ("EWG", "Germany"), ("EWU", "United Kingdom"),
                ("EWQ", "France"), ("EWI", "Italy"), ("EWP", "Spain"), ("EWL", "Switzerland"), ("EWC", "Canada"), ("EWA", "Australia"), ("EWH", "Hong Kong"),
                ("EWS", "Singapore"), ("EZA", "South Africa"), ("TUR", "Turkey"), ("KSA", "Saudi Arabia"), ("EIS", "Israel"), ("VNM", "Vietnam"), ("THD", "Thailand"),
                ("EIDO", "Indonesia"), ("EPOL", "Poland"), ("EFNL", "Finland")],
    "BOND": [("TLT", "20+ yr Treasury"), ("IEF", "7-10 yr Treasury"), ("SHY", "1-3 yr Treasury"), ("GOVT", "US Treasuries"), ("TIP", "TIPS"), ("AGG", "US Aggregate"),
             ("BND", "Total Bond"), ("LQD", "IG Corporate"), ("VCIT", "IG Intermediate"), ("VCSH", "IG Short"), ("MBB", "Mortgages"), ("BNDX", "Intl Bonds (hedged)"),
             ("EMB", "EM USD Sovereign"), ("MUB", "Munis"), ("BIL", "T-bills 1-3m"), ("SGOV", "T-bills 0-3m")],
    "HIGH YIELD": [("HYG", "High Yield"), ("JNK", "High Yield (JNK)"), ("USHY", "Broad High Yield"), ("SJNK", "Short High Yield"), ("HYLB", "High Yield (HYLB)"),
                   ("ANGL", "Fallen Angels"), ("FALN", "Fallen Angels (FALN)"), ("BKLN", "Senior Loans"), ("SRLN", "Senior Loans (SRLN)"), ("HYD", "HY Munis"), ("EMHY", "EM High Yield")],
    "METAL": [("GLD", "Gold"), ("IAU", "Gold (IAU)"), ("SLV", "Silver"), ("SIVR", "Silver (SIVR)"), ("PPLT", "Platinum"), ("PALL", "Palladium"), ("CPER", "Copper"),
              ("DBB", "Base Metals"), ("GLTR", "Precious Basket"), ("GDX", "Gold Miners"), ("GDXJ", "Jr Gold Miners"), ("SIL", "Silver Miners"), ("SILJ", "Jr Silver Miners"),
              ("XME", "Metals & Mining"), ("PICK", "Global Miners"), ("REMX", "Rare Earths"), ("LIT", "Lithium")],
    "COMMODITY": [("USO", "Crude Oil"), ("BNO", "Brent"), ("UNG", "Natural Gas"), ("DBC", "Broad Commodities"), ("PDBC", "Broad (PDBC)"), ("GSG", "GSCI"),
                  ("DBA", "Agriculture"), ("CORN", "Corn"), ("WEAT", "Wheat"), ("SOYB", "Soybeans")],
    "CURRENCY": [("UUP", "US Dollar"), ("UDN", "Dollar Short"), ("FXE", "Euro"), ("FXY", "Yen"), ("FXB", "Pound"), ("FXF", "Swiss Franc"), ("FXA", "Aussie"),
                 ("FXC", "Loonie"), ("CEW", "EM Currencies")],
    "CRYPTO": [("IBIT", "Bitcoin ETF"), ("ETHA", "Ether ETF"), ("FBTC", "Bitcoin (Fidel.)"), ("BITO", "BTC Futures"), ("GBTC", "Grayscale BTC"), ("ETHE", "Grayscale ETH"),
               ("BITB", "Bitwise BTC"), ("ARKB", "ARK 21Shares BTC")],
    "VOLATILITY": [("VXX", "VIX Short-term"), ("VIXY", "VIX (VIXY)")],
}
# 1.0.7: explicit asset class (class, sub) per wrapper - the sleeves first, then the ETF desk's other funds; a fund outside
# this map is classed by its name (CLASS_RX), a stock is a stock. Leveraged / inverse funds are labelled and kept out of
# the ranks: a 3x inverse fund would top every dump day and say nothing about strength.
CLASS_ORDER = ["stock", "equity_etf", "country", "bond", "high_yield", "cash", "gold", "silver", "metals", "commodity", "currency", "crypto", "volatility", "leveraged"]
CLASS_LABEL = {"stock": "Stocks", "equity_etf": "Equity ETFs", "country": "Countries", "bond": "Bonds", "high_yield": "High yield", "cash": "Cash / T-bills",
               "gold": "Gold", "silver": "Silver", "metals": "Metals & miners", "commodity": "Commodities", "currency": "Currencies", "crypto": "Crypto",
               "volatility": "Volatility", "leveraged": "Leveraged / inverse"}
ASSET_CLASS = {}
for _t in ("SPY", "VOO", "IVV", "QQQ", "QQQM", "IWM", "DIA", "VTI", "RSP", "MDY", "IJH", "IJR"):
    ASSET_CLASS[_t] = ("equity_etf", "broad")
for _t, _n in SLEEVES["SECTOR"]:
    ASSET_CLASS[_t] = ("equity_etf", "sector")
for _t in ("XLB", "XLRE", "XLC", "SOXX", "ARKK", "XHB", "ITA", "PAVE", "BOTZ", "HACK", "KWEB", "IGV", "JETS", "TAN", "URA"):
    ASSET_CLASS[_t] = ("equity_etf", "sector")
for _t in ("MTUM", "QUAL", "USMV", "MOAT", "VLUE", "IWF", "IWD", "VUG", "VTV"):
    ASSET_CLASS[_t] = ("equity_etf", "factor")
for _t, _n in SLEEVES["COUNTRY"]:
    ASSET_CLASS[_t] = ("country", None)
for _t, _sub in (("TLT", "treasury"), ("IEF", "treasury"), ("SHY", "treasury"), ("GOVT", "treasury"), ("TIP", "tips"), ("AGG", "aggregate"), ("BND", "aggregate"),
                 ("LQD", "ig_corporate"), ("VCIT", "ig_corporate"), ("VCSH", "ig_corporate"), ("MBB", "mortgage"), ("BNDX", "international"), ("EMB", "em_debt"), ("MUB", "muni")):
    ASSET_CLASS[_t] = ("bond", _sub)
for _t in ("BIL", "SGOV", "SHV", "USFR", "TFLO"):
    ASSET_CLASS[_t] = ("cash", "t_bill")
for _t, _sub in (("HYG", "corporate"), ("JNK", "corporate"), ("USHY", "corporate"), ("SJNK", "corporate"), ("HYLB", "corporate"), ("ANGL", "fallen_angels"), ("FALN", "fallen_angels"),
                 ("BKLN", "loans"), ("SRLN", "loans"), ("HYD", "muni"), ("EMHY", "em")):
    ASSET_CLASS[_t] = ("high_yield", _sub)
for _t in ("GLD", "IAU", "GLDM", "SGOL", "OUNZ", "AAAU", "BAR"):
    ASSET_CLASS[_t] = ("gold", "bullion")
for _t in ("SLV", "SIVR"):
    ASSET_CLASS[_t] = ("silver", "bullion")
for _t, _sub in (("PPLT", "pgm"), ("PALL", "pgm"), ("CPER", "copper"), ("DBB", "base_metals"), ("GLTR", "precious_basket"), ("GDX", "gold_miners"), ("GDXJ", "gold_miners"),
                 ("SIL", "silver_miners"), ("SILJ", "silver_miners"), ("XME", "miners"), ("PICK", "miners"), ("REMX", "miners"), ("LIT", "miners")):
    ASSET_CLASS[_t] = ("metals", _sub)
for _t, _sub in (("USO", "energy"), ("BNO", "energy"), ("UNG", "energy"), ("DBC", "broad"), ("PDBC", "broad"), ("GSG", "broad"), ("DBA", "agriculture"), ("CORN", "agriculture"),
                 ("WEAT", "agriculture"), ("SOYB", "agriculture")):
    ASSET_CLASS[_t] = ("commodity", _sub)
for _t, _n in SLEEVES["CURRENCY"]:
    ASSET_CLASS[_t] = ("currency", None)
for _t, _n in SLEEVES["CRYPTO"]:
    ASSET_CLASS[_t] = ("crypto", None)
for _t in ("VXX", "VIXY", "VIXM"):
    ASSET_CLASS[_t] = ("volatility", None)
for _t in ("TQQQ", "UPRO", "SOXL", "TNA", "UDOW", "SPXL", "QLD", "SSO", "TECL", "FAS", "SQQQ", "SPXU", "SOXS", "TZA", "SDOW", "SPXS", "QID", "SDS", "TECS", "FAZ", "SH", "PSQ",
           "UVXY", "SVXY", "TBT", "TMF", "TMV", "NUGT", "DUST", "JNUG", "JDST", "LABU", "LABD", "BOIL", "KOLD", "UCO", "SCO", "GUSH", "DRIP", "TSLL", "NVDL", "CONL", "BITX", "BITI"):
    ASSET_CLASS[_t] = ("leveraged", None)
CLASS_RX = (
    (re.compile(r"\b(2x|3x|ultra|ultrapro|ultrashort|leveraged|inverse|bull\b|bear\b|daily short|short s&p|short qqq|proshares short)", re.I), ("leveraged", None)),
    (re.compile(r"\b(bitcoin|ether(eum)?|crypto|solana|digital assets?)\b", re.I), ("crypto", None)),
    (re.compile(r"\b(vix|volatility)\b", re.I), ("volatility", None)),
    (re.compile(r"\b(miners?|mining)\b", re.I), ("metals", "miners")),
    (re.compile(r"\bgold\b", re.I), ("gold", "bullion")),
    (re.compile(r"\bsilver\b", re.I), ("silver", "bullion")),
    (re.compile(r"\b(platinum|palladium|copper|base metals?|industrial metals?|precious metals?|lithium|rare earth|uranium)\b", re.I), ("metals", None)),
    (re.compile(r"\b(high yield|high-yield|junk|fallen angel|senior loan|leveraged loan|bank loan)\b", re.I), ("high_yield", None)),
    (re.compile(r"\b(t-bill|treasury bill|ultra short|ultra-short|0-3 month|1-3 month|floating rate|money market)\b", re.I), ("cash", "t_bill")),
    (re.compile(r"\b(treasur\w*|bonds?|fixed income|aggregate|municipal|muni|tips|inflation-protected|credit|corporate debt|mortgage-backed|mbs)\b", re.I), ("bond", None)),
    (re.compile(r"\b(crude|oil fund|brent|natural gas|gasoline|commodit\w*|agricultur\w*|corn|wheat|soybeans?|sugar|coffee|cocoa|livestock)\b", re.I), ("commodity", None)),
    (re.compile(r"\b(currency|dollar index|dollar bullish|dollar bearish|yen|euro trust|pound sterling|swiss franc|renminbi|yuan)\b", re.I), ("currency", None)),
    (re.compile(r"\b(msci|emerging|eafe|international|all country|all-world|ex-us|ex us|developed markets|frontier|china|japan|brazil|india|korea|taiwan|germany|mexico|hong kong|"
                r"singapore|australia|canada|united kingdom|europe|pacific|latin america|africa|israel|turkey|saudi|vietnam|thailand|indonesia|poland|argentina|chile|peru|spain|italy|france|switzerland)\b", re.I), ("country", None)),
)


def asset_class_of(t, kind, name):
    """(asset_class, sub) for a ticker: the explicit map, then the fund's name, then stock / fund. Pure."""
    t = str(t or "").upper()
    if t in ASSET_CLASS:
        return ASSET_CLASS[t]
    if kind == "fund":
        n = str(name or "")
        for rx, cls in CLASS_RX:
            if rx.search(n):
                return cls
        return ("equity_etf", None)
    return ("stock", None) if kind == "stock" else (None, None)


F13_COLUMNS = ["n_holders", "n_prior_holders", "holder_delta", "value_usd", "value_prior_usd", "inflow_usd", "outflow_usd", "net_usd",
               "bull", "bear", "stance", "kind", "bucket", "sector", "industry", "n_identities", "conc_n_holders", "conc_holder_delta"]
SOURCES = [
    {"engine": "justhodl-polygon-eod", "key": "data/warm/polygon-full/eod/manifest.json", "role": "daily bars (grouped daily folded per ticker)", "schedule": "daily 03:10 UTC", "expected_h": 24},
    {"engine": "justhodl-etf-global-desk", "key": DESK_KEY, "role": "native ETF desk: reported fund flows, profiles, holdings", "schedule": "daily 23:05 UTC", "expected_h": 24},
    {"engine": "justhodl-etf-universe", "key": "data/etf-universe.json", "role": "fund flows from the issuers' daily share counts, one file per fund", "schedule": "daily 12:12 UTC", "expected_h": 24},
    {"engine": "justhodl-13f-book", "key": TICKERS_KEY, "role": "13F cohort read per ticker", "schedule": "daily 16:37 UTC + hand-off", "expected_h": 24},
    {"engine": "justhodl-leaders", "key": LEADERS_KEY, "role": "industry table: every FMP industry's five largest vs the S&P 500 (industry confirmation)", "schedule": "daily 03:50 UTC", "expected_h": 30},
    {"engine": "justhodl-polygon-bank", "key": "data/warm/polygon-bank/manifest.json", "role": "Polygon's split reference file (monthly windows: execution date, split_from / split_to)", "schedule": "daily 22:41 UTC", "expected_h": 30},
]


# ----------------------------------------------------------------------------------------------------------------- math
def f(v, d=2):
    try:
        if v is None or (isinstance(v, float) and (math.isnan(v) or math.isinf(v))):
            return None
        return round(float(v), d)
    except (TypeError, ValueError):
        return None


def pct_change(a, b):
    return None if a in (None, 0) or b is None else (b / a - 1.0) * 100.0


def ret_n(c, n):
    return pct_change(c[-1 - n], c[-1]) if len(c) > n else None


def horizons(c):
    return {k: f(ret_n(c, n)) for k, n in HORIZONS}


def sma(c, n):
    return sum(c[-n:]) / n if len(c) >= n else None


def stdev(xs):
    n = len(xs)
    if n < 2:
        return None
    m = sum(xs) / n
    return math.sqrt(sum((x - m) ** 2 for x in xs) / (n - 1))


def slope(ys):
    """OLS slope per step of ys against 0..n-1."""
    n = len(ys)
    if n < 3:
        return None
    xm = (n - 1) / 2.0
    ym = sum(ys) / n
    sxx = sum((i - xm) ** 2 for i in range(n))
    return sum((i - xm) * (y - ym) for i, y in enumerate(ys)) / sxx if sxx else None


def percentile_of(value, population):
    """Share of the population strictly below value, 0-100."""
    if value is None or not population:
        return None
    below = sum(1 for p in population if p < value)
    ties = sum(1 for p in population if p == value)
    return 100.0 * (below + 0.5 * ties) / len(population)


def align(bars, bench):
    """Closes of a ticker and the benchmark on their common sessions, oldest first."""
    bd = {b["date"]: b for b in bench}
    dates, c, s = [], [], []
    for b in bars:
        x = bd.get(b["date"])
        if x is None:
            continue
        dates.append(b["date"])
        c.append(float(b["c"]))
        s.append(float(x["c"]))
    return dates, c, s


def rs_metrics(c, s):
    """RS line metrics on aligned closes: trend (annualized % per year of the log RS line over 63 sessions), consistency
    (share of the last 63 sessions whose 21-session excess return was positive), Mansfield RS (RS line vs its 252-session
    mean, %), the RS line's 52-week position and whether it sits at a 52-week high, information ratio over 63."""
    n = len(c)
    out = {"rs_trend_63": None, "rs_consistency_63": None, "rs_vs_52w": None, "rs_52w_pos": None, "rs_new_high": None, "ir_63": None, "vol_63": None, "excess_vol_63": None}
    if n < 22 or any(x <= 0 for x in c[-260:]) or any(x <= 0 for x in s[-260:]):
        return out
    rs = [c[i] / s[i] for i in range(n)]
    if n >= 63:
        sl = slope([math.log(x) for x in rs[-63:]])
        out["rs_trend_63"] = f(sl * 252 * 100) if sl is not None else None
        pos = 0
        for i in range(n - 63, n):
            if i - 21 >= 0 and rs[i] > rs[i - 21]:
                pos += 1
        out["rs_consistency_63"] = f(100.0 * pos / 63, 1)
        e = [math.log(c[i] / c[i - 1]) - math.log(s[i] / s[i - 1]) for i in range(n - 63, n) if i >= 1]
        sd = stdev(e)
        r = [math.log(c[i] / c[i - 1]) for i in range(n - 63, n) if i >= 1]
        rsd = stdev(r)
        out["vol_63"] = f(rsd * math.sqrt(252) * 100, 1) if rsd else None
        out["excess_vol_63"] = f(sd * math.sqrt(252) * 100, 1) if sd else None
        if sd and sd > 1e-9:
            out["ir_63"] = f(sum(e) / (sd * math.sqrt(len(e))), 2)
    if n >= 252:
        win = rs[-252:]
        mean = sum(win) / 252
        hi, lo = max(win), min(win)
        out["rs_vs_52w"] = f((rs[-1] / mean - 1) * 100) if mean else None
        out["rs_52w_pos"] = f(100.0 * (rs[-1] - lo) / (hi - lo), 1) if hi > lo else None
        out["rs_new_high"] = bool(rs[-1] >= hi * 0.995)
    return out


def capture(c, s_, n):
    """1.0.8 - the asymmetry read on the last n aligned sessions: how the name moved on SPY's down days and on SPY's up
    days. down_excess_pp / up_excess_pp = mean (name - SPY) on those days; down_capture / up_capture = the name's mean
    move over SPY's; dump / rally = SPY sessions at or beyond DUMP_PCT / RALLY_PCT with the share the name held up on
    (flat, up, or down less than SPY) / beat SPY on; asym_pp = down_excess + up_excess; both_pp (1.0.9) = the WEAKER side,
    min(down_excess, up_excess): a name must dump less AND rally more - the sum let one-sided beta in (the 1.0.8 asymmetry
    top tenth ran -0.88 pp on the quarter's dump days); bigday_pp = min(mean excess on SPY's dump days, on its rally days)
    when the window holds >= BIG_MIN of each - Khalid's "dumps less than the S&P 500 dump, rallies more than its rally",
    measured on the big days themselves. Pure."""
    m = len(c)
    if m < n + 1:
        return None
    dn, up, dump_h, dump_n, rally_b, rally_n, dump_x, rally_x = [], [], 0, 0, 0, 0, [], []
    for i in range(m - n, m):
        if c[i - 1] <= 0 or s_[i - 1] <= 0:
            continue
        r = (c[i] / c[i - 1] - 1.0) * 100.0
        sp = (s_[i] / s_[i - 1] - 1.0) * 100.0
        if sp < 0:
            dn.append((r, sp))
        elif sp > 0:
            up.append((r, sp))
        if sp <= DUMP_PCT:
            dump_n += 1
            dump_h += 1 if (r >= -FLAT_PCT or r > sp) else 0
            dump_x.append(r - sp)
        if sp >= RALLY_PCT:
            rally_n += 1
            rally_b += 1 if r > sp else 0
            rally_x.append(r - sp)
    out = {"n": n, "n_down": len(dn), "n_up": len(up), "down_excess_pp": None, "up_excess_pp": None, "down_capture": None, "up_capture": None, "asym_pp": None, "both_pp": None,
           "dump_days": dump_n, "dump_held_pct": f(100.0 * dump_h / dump_n, 0) if dump_n else None, "rally_days": rally_n, "rally_beat_pct": f(100.0 * rally_b / rally_n, 0) if rally_n else None,
           "dump_excess_pp": f(_mean(dump_x)) if dump_x else None, "rally_excess_pp": f(_mean(rally_x)) if rally_x else None,
           "bigday_pp": f(min(_mean(dump_x), _mean(rally_x))) if len(dump_x) >= BIG_MIN and len(rally_x) >= BIG_MIN else None}
    if dn:
        md, ms = sum(r for r, _ in dn) / len(dn), sum(sp for _, sp in dn) / len(dn)
        out["down_excess_pp"] = f(md - ms)
        out["down_capture"] = f(md / ms, 2) if ms else None
    if up:
        mu, ms = sum(r for r, _ in up) / len(up), sum(sp for _, sp in up) / len(up)
        out["up_excess_pp"] = f(mu - ms)
        out["up_capture"] = f(mu / ms, 2) if ms else None
    if dn and up:
        out["asym_pp"] = f(out["down_excess_pp"] + out["up_excess_pp"])
        out["both_pp"] = f(min(out["down_excess_pp"], out["up_excess_pp"]))
    return out


def context_52w(bars):
    c = [float(b["c"]) for b in bars]
    out = {"hi_252": None, "lo_252": None, "pos_52w": None, "off_high_pct": None, "sma50": None, "sma200": None, "above_50": None, "above_200": None, "sma50_over_200": None}
    if not c:
        return out
    n = min(252, len(c))
    win = bars[-n:]
    hi = max(float(b.get("h", b["c"])) for b in win)
    lo = min(float(b.get("l", b["c"])) for b in win)
    if len(c) >= 130:
        out.update(hi_252=f(hi), lo_252=f(lo), pos_52w=f(100.0 * (c[-1] - lo) / (hi - lo), 1) if hi > lo else None, off_high_pct=f((c[-1] / hi - 1) * 100) if hi else None)
    s50, s200 = sma(c, 50), sma(c, 200)
    out.update(sma50=f(s50), sma200=f(s200), above_50=(c[-1] > s50) if s50 else None, above_200=(c[-1] > s200) if s200 else None,
               sma50_over_200=(s50 > s200) if (s50 and s200) else None)
    return out


def atr_pct(bars, n=14):
    if len(bars) < n + 1:
        return None
    trs = []
    for i in range(len(bars) - n, len(bars)):
        h, l, pc = float(bars[i].get("h", bars[i]["c"])), float(bars[i].get("l", bars[i]["c"])), float(bars[i - 1]["c"])
        trs.append(max(h - l, abs(h - pc), abs(l - pc)))
    c = float(bars[-1]["c"])
    return f(100.0 * (sum(trs) / n) / c) if c else None


def bb_width(c, n=20, k=2.0, end=None):
    """Bollinger bandwidth (%) of the n closes ending at `end` (exclusive; the last close by default)."""
    end = len(c) if end is None else end
    if end < n:
        return None
    win = c[end - n:end]
    m = sum(win) / n
    sd = math.sqrt(sum((x - m) ** 2 for x in win) / n)
    return 100.0 * (2 * k * sd) / m if m else None


def bb_width_series(c, n=20, k=2.0, back=252):
    out = []
    for end in range(max(n, len(c) - back + 1), len(c) + 1):
        w = bb_width(c, n, k, end)
        if w is not None:
            out.append(w)
    return out


def cmf(bars):
    num = den = 0.0
    for b in bars:
        h, l, c, v = float(b.get("h", b["c"])), float(b.get("l", b["c"])), float(b["c"]), float(b.get("v") or 0)
        if h == l or v <= 0:
            continue
        num += (((c - l) - (h - c)) / (h - l)) * v
        den += v
    return (num / den) if den else None


def updown_volume(bars):
    up = dn = 0.0
    for i in range(1, len(bars)):
        v = float(bars[i].get("v") or 0)
        if bars[i]["c"] > bars[i - 1]["c"]:
            up += v
        elif bars[i]["c"] < bars[i - 1]["c"]:
            dn += v
    return (up / dn) if dn > 0 else (None if up == 0 else 9.99)


def obv_slope(bars):
    """OBV change over the window as a fraction of the window's total volume (-1..1)."""
    obv, tot = 0.0, 0.0
    for i in range(1, len(bars)):
        v = float(bars[i].get("v") or 0)
        tot += v
        if bars[i]["c"] > bars[i - 1]["c"]:
            obv += v
        elif bars[i]["c"] < bars[i - 1]["c"]:
            obv -= v
    return (obv / tot) if tot > 0 else None


def base_lengths(c, tiers=BASE_TIERS, n_max=BASE_MAX):
    """For each tier threshold, the longest trailing run of sessions whose closes all sit within that % of the last close.
    The close range is non-decreasing in the length, so one outward scan answers every tier."""
    last = c[-1]
    if not last or last <= 0:
        return {t: 0 for t, _ in tiers}, {}
    found = {t: 0 for t, _ in tiers}
    ranges = {}
    mx = mn = last
    limit = min(n_max, len(c))
    open_t = [t for t, _ in tiers]
    for L in range(1, limit + 1):
        x = c[-L]
        if x > mx:
            mx = x
        if x < mn:
            mn = x
        rng = 100.0 * (mx - mn) / last
        still = []
        for t in open_t:
            if rng <= t:
                found[t] = L
                ranges[t] = rng
            else:
                continue
            still.append(t)
        open_t = still
        if not open_t:
            break
    return found, ranges


CONTRACTION_MAX = 0.6                                      # a base must be at most 60% of the instrument's own 252-session close range
DEAL_ATR_PCT, DEAL_RANGE_PCT = 0.6, 3.5                    # a stock this still inside this thin a base is pinned by a pending deal, not accumulating


def tier_of(found, ranges=None, range_252=None):
    """The base's label from the three trailing lengths, tightest first: VERY TIGHT (closes inside 6% for >= 40 sessions),
    TIGHT (inside 10% for >= 40), LONG BASE (inside 15% for >= 120), FORMING (inside 10% for >= 20); else none. A tier
    counts only when the base is a CONTRACTION of the instrument's own movement - its range at most 60% of the
    252-session close range - so a T-bill or ultra-short bond fund that never moves is not a coil. Returns
    (label, threshold) - the base reported and scored is the labelled threshold's own run. Pure."""
    def contracted(t):
        if range_252 is None or ranges is None or t not in ranges:
            return True
        return range_252 > 0 and ranges[t] / range_252 <= CONTRACTION_MAX
    if found.get(6.0, 0) >= 40 and contracted(6.0):
        return "VERY TIGHT", 6.0
    if found.get(10.0, 0) >= 40 and contracted(10.0):
        return "TIGHT", 10.0
    if found.get(15.0, 0) >= 120 and contracted(15.0):
        return "LONG BASE", 15.0
    if found.get(10.0, 0) >= 20 and contracted(10.0):
        return "FORMING", 10.0
    return None, None


def length_points(L):
    return 0.0 if L < 20 else min(35.0, 10.0 + 25.0 * math.log(L / 20.0) / math.log(12.5))


def tight_points(rng):
    for lim, pts in ((4.0, 30), (6.0, 25), (8.0, 19), (10.0, 14), (15.0, 7)):
        if rng <= lim:
            return float(pts)
    return 0.0


def coil(bars, c_al, s_al, rs_trend):
    """The long-accumulation / tight-spread read for one ticker. Pure."""
    c = [float(b["c"]) for b in bars]
    out = {"tier": None, "base_len": 0, "base_range_pct": None, "wick_range_pct": None, "len_6": 0, "len_10": 0, "len_15": 0, "atr14_pct": None, "range_252_pct": None, "contraction": None,
           "bb_width_pct": None, "bb_width_pctile_252": None, "vol_dry": None, "cmf_base": None, "updown_vol": None, "obv_slope_base": None,
           "rs_hold_base": None, "pos_in_base": None, "score": None, "points": None}
    if len(c) < 20:
        return out
    found, ranges = base_lengths(c)
    year = c[-252:]
    range_252 = 100.0 * (max(year) - min(year)) / c[-1] if len(year) >= 120 and c[-1] else None
    out.update(len_6=found[6.0], len_10=found[10.0], len_15=found[15.0], atr14_pct=atr_pct(bars), range_252_pct=f(range_252))
    bw = bb_width(c)
    out["bb_width_pct"] = f(bw)
    series = bb_width_series(c)
    if bw is not None and len(series) >= 60:
        out["bb_width_pctile_252"] = f(percentile_of(bw, series), 1)
    if len(c) >= 140:
        recent = [float(b.get("v") or 0) for b in bars[-20:]]
        prior = [float(b.get("v") or 0) for b in bars[-140:-20]]
        pa = sum(prior) / len(prior)
        out["vol_dry"] = f((sum(recent) / 20) / pa, 2) if pa > 0 else None
    tier, thr = tier_of(found, ranges, range_252)
    if tier is None:
        return out
    L, rng = found[thr], ranges[thr]
    win = bars[-L:]
    out.update(tier=tier, base_len=L, base_range_pct=f(rng), contraction=f(rng / range_252, 2) if range_252 else None)
    hi = max(float(b.get("h", b["c"])) for b in win)
    lo = min(float(b.get("l", b["c"])) for b in win)
    out["wick_range_pct"] = f(100.0 * (hi - lo) / c[-1])
    cmx, cmn = max(c[-L:]), min(c[-L:])
    out["pos_in_base"] = f(100.0 * (c[-1] - cmn) / (cmx - cmn), 1) if cmx > cmn else None
    m = cmf(win)
    ud = updown_volume(win)
    ob = obv_slope(win)
    out.update(cmf_base=f(m, 3), updown_vol=f(ud), obv_slope_base=f(ob, 3))
    if len(c_al) > L and len(s_al) > L:
        out["rs_hold_base"] = f(pct_change(c_al[-1 - L], c_al[-1]) - pct_change(s_al[-1 - L], s_al[-1]))
    squeeze = out["bb_width_pctile_252"]
    sq = 10.0 if squeeze is not None and squeeze <= 10 else 6.0 if squeeze is not None and squeeze <= 25 else 2.0 if squeeze is not None and squeeze <= 50 else 0.0
    vd = out["vol_dry"]
    dry = 8.0 if vd is not None and vd <= 0.6 else 5.0 if vd is not None and vd <= 0.8 else 2.0 if vd is not None and vd <= 0.95 else 0.0
    acc = (7.0 if m is not None and m > 0.10 else 4.0 if m is not None and m > 0.03 else 0.0) + (5.0 if ud is not None and ud >= 1.25 else 2.0 if ud is not None and ud >= 1.05 else 0.0)
    held = out["rs_hold_base"] is not None and out["rs_hold_base"] >= 0
    trend = rs_trend is not None and rs_trend >= 0
    rs_pts = 5.0 if (held and trend) else 2.0 if (held or trend) else 0.0
    out["points"] = {"length": f(length_points(L), 1), "tightness": tight_points(rng), "squeeze": sq, "dry_up": dry, "accumulation": acc, "rs_hold": rs_pts}
    out["score"] = f(min(100.0, length_points(L) + tight_points(rng) + sq + dry + acc + rs_pts), 1)
    return out


def posture(d, sd):
    """The page's day posture codes, from close-to-close moves (the page overlays the live quote). Pure."""
    if d is None or sd is None:
        return {"code": "NA", "label": "-", "rs": None}
    rs = d - sd
    if sd <= -0.8 and d > 0:
        return {"code": "BID", "label": "UP WHILE SPX DUMPS", "rs": f(rs)}
    if sd <= -0.8 and abs(d) < 0.25:
        return {"code": "FLAT", "label": "FLAT WHILE SPX DUMPS", "rs": f(rs)}
    if sd <= -0.8 and d < 0 and d > sd * 0.45:
        return {"code": "HOLD", "label": "DUMPING LESS THAN SPX", "rs": f(rs)}
    if sd < 0 and d > 0:
        return {"code": "BID", "label": "BID VS SPX", "rs": f(rs)}
    if sd < 0 and d > sd:
        return {"code": "HOLD", "label": "HOLDING UP", "rs": f(rs)}
    if rs >= 0.4:
        return {"code": "LEAD", "label": "LEADING", "rs": f(rs)}
    if rs <= -0.4:
        return {"code": "LAG", "label": "LAGGING", "rs": f(rs)}
    return {"code": "INLINE", "label": "IN LINE", "rs": f(rs)}


def pattern(bars):
    """The desk's 40-session pattern read (COIL / GOLDEN CROSS / BREAKOUT / BREAKDOWN / DOUBLE BOTTOM / UPTREND / DOWNTREND / RANGE);
    a double bottom needs its two lows at least five sessions apart (the legacy read called every steady uptrend one). Pure."""
    if len(bars) < 40:
        return None
    c = [float(b["c"]) for b in bars]
    last = c[-1]
    win = bars[-40:]
    hi20 = max(float(b.get("h", b["c"])) for b in win[-20:])
    lo20 = min(float(b.get("l", b["c"])) for b in win[-20:])
    lows_i = sorted(((float(b.get("l", b["c"])), i) for i, b in enumerate(win)), key=lambda x: x[0])
    lows = [x[0] for x in lows_i]
    ma10, ma40 = sma(c, 10), sma(c, 40)
    rng = (hi20 - lo20) / last if last else 0
    bounce = (last - lows[0]) / lows[0] if lows and lows[0] > 0 else 0
    two_swings = len(lows_i) >= 2 and abs(lows_i[0][1] - lows_i[1][1]) >= 5     # the desk's legacy test matched consecutive sessions in any uptrend
    if rng < 0.035:
        return "COIL"
    if ma10 > ma40 and c[-15] <= ma40:
        return "GOLDEN CROSS"
    if last >= hi20 * 0.999 and last >= c[-6]:
        return "BREAKOUT"
    if last <= lo20 * 1.001 and last <= c[-6]:
        return "BREAKDOWN"
    if bounce >= 0.04 and two_swings and (lows[1] - lows[0]) / last < 0.015:
        return "DOUBLE BOTTOM"
    if ma10 > ma40:
        return "UPTREND"
    if ma10 < ma40:
        return "DOWNTREND"
    return "RANGE"


def composite(vs):
    """Weighted excess return in pp (10 / 20 / 30 / 25 / 15 on 1d / 5d / 21d / 63d / 126d). Pure."""
    s = w = 0.0
    for k, wt in WEIGHTS:
        if vs.get(k) is not None:
            s += vs[k] * wt
            w += wt
    return f(s / w) if w else None


def rank_rows(rows):
    """Cross-sectional z-scores per horizon (winsorized at +-3) -> weighted z composite -> universe percentile 0-100.
    1.0.7: leveraged / inverse funds are outside the population (strength None, excluded "leveraged"); every ranked row
    also gets strength_in_class, its percentile inside its own asset class (classes with >= 5 ranked members). Pure."""
    stats = {}
    pop = [r for r in rows if r.get("asset_class") != "leveraged"]
    for k, _ in WEIGHTS:
        xs = [r["vs"][k] for r in pop if r.get("vs") and r["vs"].get(k) is not None]
        sd = stdev(xs)
        stats[k] = (sum(xs) / len(xs), sd) if xs and sd else None
    zs = []
    for r in rows:
        r["excluded"] = "leveraged" if r.get("asset_class") == "leveraged" else None
        if not r.get("vs") or r["excluded"]:
            r["z"] = None
            continue
        s = w = 0.0
        for k, wt in WEIGHTS:
            st = stats.get(k)
            v = r["vs"].get(k)
            if st and v is not None:
                z = max(-3.0, min(3.0, (v - st[0]) / st[1]))
                s += z * wt
                w += wt
        r["z"] = f(s / w, 3) if w else None
        if r["z"] is not None:
            zs.append(r["z"])
    for r in rows:
        r["strength"] = f(percentile_of(r["z"], zs), 1) if r.get("z") is not None else None
    by_class = {}
    for r in rows:
        if r.get("z") is not None:
            by_class.setdefault(r.get("asset_class"), []).append(r["z"])
    for r in rows:
        zc = by_class.get(r.get("asset_class")) or []
        r["strength_in_class"] = f(percentile_of(r["z"], zc), 1) if r.get("z") is not None and len(zc) >= 5 else None
    # 1.0.9: the asymmetry rank - universe percentile of both_pp (the weaker of down-day excess / up-day excess over the last 63 sessions)
    asyms = [r["both_pp"] for r in rows if r.get("both_pp") is not None and not r.get("excluded")]
    for r in rows:
        r["asym_rank"] = f(percentile_of(r["both_pp"], asyms), 1) if r.get("both_pp") is not None and not r.get("excluded") else None
    return {k: {"mean": f(v[0]), "sd": f(v[1])} if v else None for k, v in stats.items()}


def industry_reads(rows, leaders_doc):
    """1.0.8 - industry confirmation ("entire industry seeing strength is even better"): for every stock, its industry's
    read from this universe (members ranked here, median strength / asymmetry, share ahead of SPY on the month) and from
    the leaders desk's industry table (every FMP industry's five largest vs the S&P 500: strength percentile, excess
    1M / 3M, accumulation word). confirmed = the industry sits at or above IND_CONFIRM_PCT by either read. Mutates rows;
    returns the industry table. Pure given the inputs."""
    by = {}
    for r in rows:
        if r.get("asset_class") == "stock" and r.get("strength") is not None and r.get("industry"):
            by.setdefault(r["industry"], []).append(r)
    lead = {}
    for x in ((leaders_doc or {}).get("industries") or []):
        if x.get("industry"):
            lead[x["industry"]] = x
    table = {}
    meds = {}
    for ind, members in by.items():
        if len(members) < IND_MIN:
            continue
        st = sorted(r["strength"] for r in members)
        asy = sorted(r["asym_pp"] for r in members if r.get("asym_pp") is not None)
        vm = [r["vs"]["m"] for r in members if r.get("vs") and r["vs"].get("m") is not None]
        meds[ind] = st[len(st) // 2]
        table[ind] = {"industry": ind, "sector": members[0].get("sector"), "n": len(members), "median_strength": f(st[len(st) // 2], 1),
                      "median_asym_pp": f(asy[len(asy) // 2]) if asy else None, "pct_above_spy_m": f(100.0 * sum(1 for v in vm if v > 0) / len(vm), 0) if vm else None,
                      "members": [r["ticker"] for r in sorted(members, key=lambda r: -r["strength"])][:12]}
    pop = list(meds.values())
    for ind, t in table.items():
        t["rank"] = f(percentile_of(meds[ind], pop), 1) if len(pop) >= 5 else None
        lx = lead.get(ind) or {}
        t["leaders"] = {"strength": lx.get("strength"), "vs_m": ((lx.get("vs") or {}).get("m")), "vs_q": ((lx.get("vs") or {}).get("q")), "ew_vs_m": ((lx.get("ew_vs") or {}).get("m")),
                        "pct_above_200": ((lx.get("breadth") or {}).get("pct_above_200")), "label": ((lx.get("ad") or {}).get("label")), "n_leaders": lx.get("n_leaders")} if lx else None
        t["confirmed"] = bool((t["rank"] is not None and t["rank"] >= IND_CONFIRM_PCT) or (lx.get("strength") is not None and lx["strength"] >= IND_CONFIRM_PCT))
    for r in rows:
        ind = r.get("industry")
        t = table.get(ind) if ind else None
        lx = lead.get(ind) if ind else None
        if r.get("asset_class") != "stock" or not ind or (not t and not lx):
            continue
        r["industry_read"] = {"industry": ind, "n_universe": len(by.get(ind) or []), "rank": t["rank"] if t else None, "median_strength": t["median_strength"] if t else None,
                              "median_asym_pp": t["median_asym_pp"] if t else None, "pct_above_spy_m": t["pct_above_spy_m"] if t else None,
                              "leaders_strength": (lx or {}).get("strength"), "leaders_vs_m": (((lx or {}).get("vs") or {}).get("m")), "leaders_vs_q": (((lx or {}).get("vs") or {}).get("q")),
                              "confirmed": bool(t["confirmed"] if t else ((lx or {}).get("strength") is not None and lx["strength"] >= IND_CONFIRM_PCT))}
    return table


# -------------------------------------------------------------------------------------------------------------- flows
def window_of(w):
    if not w or w.get("status") != "matched_reporting_window" or w.get("flow_usd_decimal") is None:
        return None
    try:
        usd = float(w["flow_usd_decimal"])
    except (TypeError, ValueError):
        return None
    pct = w.get("flow_to_end_assets_pct_decimal")
    return {"usd": f(usd, 0), "pct_aum": f(float(pct), 3) if pct not in (None, "") else None, "start": w.get("start_date"), "end": w.get("end_date")}


def fund_flow(fl, eligible, now_iso, source, reference_end):
    """One fund's flow read from a flow measurement block (desk: funds[t].flows; canonical: funds[t]). Pure."""
    valid = str(fl.get("source_valid_until") or "")
    current = bool(eligible) and valid > now_iso
    own = fl.get("latest_windows") or {}
    al = fl.get("aligned_windows") or {}
    latest = fl.get("latest_observation") or {}
    try:
        aum = float(latest.get("reported_assets_usd_decimal")) if latest.get("reported_assets_usd_decimal") not in (None, "") else None
    except (TypeError, ValueError):
        aum = None
    return {"source": source, "current": current, "valid_until": valid or None, "effective": fl.get("latest_effective_date"), "processed": fl.get("latest_processed_date"),
            "reference_end": reference_end, "aum_usd": f(aum, 0),
            "w1": window_of(own.get("1")) if current else None, "w5": window_of(own.get("5")) if current else None, "w21": window_of(own.get("21")) if current else None,
            "aligned": {k: bool((al.get(k) or {}).get("status") == "matched_reporting_window") for k in ("1", "5", "21")},
            "status": (fl.get("quality") or {}).get("status")}


def flows_from_desk(desk, now_iso):
    funds = (desk or {}).get("funds") or {}
    ref = ((desk or {}).get("reference") or {}).get("end_date")
    out, names = {}, {}
    for t, fd in funds.items():
        fl = fd.get("flows") or {}
        out[t] = fund_flow(fl, (fd.get("quality") or {}).get("flow_current_eligible"), now_iso, "etf-desk", ref)
        try:
            names[t] = ((fd.get("profiles") or {}).get("current") or {}).get("summary", {}).get("text", {}).get("description", {}).get("value")
        except Exception:  # noqa: BLE001
            pass
    return out, names


def flows_from_canonical(canon, now_iso):
    funds = (canon or {}).get("funds") or {}
    ref = ((canon or {}).get("reference") or {}).get("end_date")
    return {t: fund_flow(fl, (fl.get("quality") or {}).get("status") == "complete_acquired_history", now_iso, "provider-flow-research", ref) for t, fl in funds.items()}


def f13_rows(tbl):
    cols = (tbl or {}).get("columns") or F13_COLUMNS
    out = {}
    for t, row in ((tbl or {}).get("by_ticker") or {}).items():
        d = dict(zip(cols, row))
        out[t] = {k: d.get(k) for k in ("n_holders", "n_prior_holders", "holder_delta", "value_usd", "net_usd", "bull", "bear", "stance", "kind", "bucket", "sector", "industry", "conc_n_holders", "conc_holder_delta")}
    return out


# ------------------------------------------------------------------------------------------------------------ universe
def universe(etf_desk, sp500, f13, desk_names):
    """Ticker -> {name, sleeve, scopes}. The strength desk first (its names and sleeves win), then the ETF desk, the
    S&P 500 and the 13F most-held stocks, capped. Pure."""
    u = {}

    def add(t, name, scope, sleeve=None):
        t = str(t or "").upper().strip()
        if not t or "/" in t or " " in t or len(t) > 10:
            return
        if len(u) >= MAX_UNIVERSE and t not in u:
            return
        r = u.setdefault(t, {"name": name, "sleeve": sleeve, "scopes": []})
        if scope not in r["scopes"]:
            r["scopes"].append(scope)
        if not r["name"] and name:
            r["name"] = name
        if not r["sleeve"] and sleeve:
            r["sleeve"] = sleeve
    for sl, items in SLEEVES.items():
        for t, n in items:
            add(t, n, "desk", sl)
    for t in etf_desk or []:
        add(t, desk_names.get(t), "etf-desk", "ETF")
    for row in sp500 or []:
        add(str(row.get("symbol") or "").replace("-", "."), row.get("name"), "sp500", "STOCK")   # FMP spells share classes BRK-B; the bank and the 13F master say BRK.B
    top = sorted(((t, v) for t, v in (f13 or {}).items() if v.get("kind") == "stock" and (v.get("n_holders") or 0) >= 2), key=lambda kv: -(kv[1]["n_holders"] or 0))[:F13_TOP]
    for t, v in top:
        add(t, None, "13f", "STOCK")
    return u


def profile_lookup(symbols):
    """Name / sector / industry / isEtf for the universe from FMP's banked profile bulk (one dated copy); {} on a miss."""
    try:
        rows = fmp_bank.snapshot("profile")
    except Exception:  # noqa: BLE001
        rows = None
    out = {}
    want = set(symbols)
    for r in rows or []:
        s = str(r.get("symbol") or "").upper()
        if s in want and s not in out:
            out[s] = {"name": r.get("companyName"), "sector": r.get("sector") or None, "industry": r.get("industry") or None,
                      "is_etf": str(r.get("isEtf")).lower() in ("true", "1"), "exchange": r.get("exchangeShortName") or r.get("exchange")}
    return out


# -------------------------------------------------------------------------------------------------------------- build
def _s3():
    return boto3.client("s3", region_name="us-east-1")


def bank_key(ticker):
    return polygon_bankfirst.ROOT + "".join(ch if (ch.isalnum() or ch in "._-^") else "_" for ch in str(ticker).upper())[:80] + ".json.gz"


def read_bars(s3, ticker, sessions=LOOKBACK):
    """The last `sessions` daily bars of one ticker from the Polygon EOD bank, oldest first:
    {date, o, h, l, c, v}; [] when unbanked. Thread-safe (no shared cache)."""
    try:
        raw = s3.get_object(Bucket=S3_BUCKET, Key=bank_key(ticker))["Body"].read()
        doc = json.loads(gzip.decompress(raw))
    except Exception as exc:  # noqa: BLE001
        code = str(((getattr(exc, "response", None) or {}).get("Error") or {}).get("Code") or "")
        if type(exc).__name__ == "NoSuchKey" or code in ("NoSuchKey", "404", "NotFound") or "NoSuchKey" in str(exc):
            return []                                        # unbanked: a row without bars, never a guess
        raise                                                # throttling, access, network: the caller records it
    rows = [r for r in (doc or {}).get("rows") or [] if isinstance(r, list) and len(r) >= 5 and r[0] is not None]
    out = []
    for r in rows[-sessions:]:
        d = {k: v for k, v in zip(polygon_bankfirst.FIELDS, r) if v is not None}
        if d.get("c") is None:
            continue
        d["date"] = polygon_bankfirst._row_date(r[0]).isoformat()
        out.append(d)
    return out


def get_json(s3, key):
    obj = s3.get_object(Bucket=S3_BUCKET, Key=key)
    raw = obj["Body"].read()
    if key.endswith(".gz") or raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return json.loads(raw), obj["LastModified"]


def optional(s3, key):
    try:
        doc, mod = get_json(s3, key)
        return doc, mod.isoformat(timespec="seconds"), None
    except Exception as exc:  # noqa: BLE001
        return None, None, "%s: %s" % (type(exc).__name__, str(exc)[:120])


def head(s3, key, now, expected_h):
    try:
        h = s3.head_object(Bucket=S3_BUCKET, Key=key)
        age = (now - h["LastModified"]).total_seconds() / 3600
        return {"key": key, "bytes": h["ContentLength"], "last_modified": h["LastModified"].isoformat(timespec="seconds"), "age_h": round(age, 1),
                "tier": "fresh" if age <= max(30, expected_h * 1.25) else "stale" if age <= expected_h * 7 else "dead"}
    except Exception as exc:  # noqa: BLE001
        return {"key": key, "bytes": None, "last_modified": None, "age_h": None, "tier": "missing", "error": type(exc).__name__}


def apply_splits(bars, events):
    """Backward split adjustment of unadjusted bank bars: every bar BEFORE a split date is multiplied by the split's
    price factor (to / from: a 2-for-1 split -> 0.5, a 1-for-3 reverse split -> 3.0) and its volume divided by it;
    the bar on the split date itself already trades post-split. Returns new bars; the input is never mutated. Pure."""
    ev = sorted([(str(e["date"]), float(e["factor"])) for e in events or [] if e.get("date") and e.get("factor")], key=lambda x: x[0])
    if not ev:
        return bars
    out = []
    for b in bars:
        f = 1.0
        for d, x in ev:
            if b["date"] < d:
                f *= x
        if f == 1.0:
            out.append(b)
            continue
        nb = dict(b)
        for k in ("o", "h", "l", "c", "vw"):
            if nb.get(k) is not None:
                nb[k] = float(nb[k]) * f
        if nb.get("v") is not None:
            nb["v"] = float(nb["v"]) / f
        out.append(nb)
    return out


SPLIT_GAP_SHARE = 0.5                  # 1.0.13: an inferred split must be in force at the open. 0 switches the test off


def at_open(pc, o, r):
    """True when a session whose close-to-close ratio is r opened at the new price: the gap from the prior close (pc)
    to the open (o) is on the move's side and carries at least SPLIT_GAP_SHARE of it, in logs. A split is in force
    from the first trade; a fall or a spike that builds inside the session is not one (ops 6855: JDZG opened
    2026-10-28 at 6.30 against a prior close of 6.10 and closed at 1.50 on four times the shares - the tape of a
    4-for-1 by its closes and volume). A bar with no open cannot be tested and passes. Same rule as
    leaders_tape.at_open. Pure."""
    if not SPLIT_GAP_SHARE or o is None:
        return True
    try:
        gap, move = math.log(float(o) / float(pc)), math.log(float(r))
    except (TypeError, ValueError, ZeroDivisionError):
        return False
    return move != 0 and gap * move > 0 and abs(gap) >= SPLIT_GAP_SHARE * abs(move)


def _turn_down(refused, event, bar, pc):
    if refused is not None:
        try:
            gap = round(float(bar.get("o")) / float(pc), 4)
        except (TypeError, ValueError, ZeroDivisionError):
            gap = None
        refused.append(dict(event, open_gap=gap))


def infer_splits(bars, fund=False, refused=None):
    """Unrecorded splits in unadjusted bars: a close-to-close ratio >= 1.8 or <= 0.56 is a split when the shares traded
    (5 sessions each side) moved inversely by about the same amount (within x1.6) - a reverse split prints a 3x price
    with ~1/3 the shares - OR when the ratio lands within 2% of a common split ratio and volume at least moved in the
    split's direction (ETHA 2026-10-06: x2.98 on volume 0.64x - a 1-for-3 reverse split) by no more than x2.5 away
    from the split's own ratio (1.0.6: a 2-for-1 doubles the shares traded; a 50% crash on ten times the volume also
    "moves in the split's direction" and must stay a crash). A squeeze moves volume the other way. The ratio snaps to
    the nearest common split ratio within 4%, else it is kept as measured.
    1.0.9 - a FRESH split (the jump sits in the last two sessions, so there is no 5-session window after it; the five
    iShares splits of 2026-11-05 - MTUM / QUAL 4:1, ITA / SOXX / EFG 3:1 - printed as -68% to -77% days and ranked those
    funds at the bottom of the desk): the same three tests run on the split day's own shares traded against the median
    of the 20 sessions before it; for a fund (not leveraged) the ratio snaps to a common split ratio within 15% because
    its sector moves on the split day too (SOXX printed x0.293 against 1/3 with semis -11% that day); a stock keeps the
    2% snap, so a crash stays a crash. Evidence 'fresh-volume' / 'fresh-ratio'.
    1.0.13 - every inferred split must also OPEN at the new price (at_open): 53 one-session crashes and spikes passed
    the volume tests in the listed universe (BMNR 2025-07, LUNR 2023-02, AKBA 2022-03) because a move that heavy
    multiplies the shares traded about as much as the split it imitates. Such an event goes to `refused` when a list
    is given, and the bars keep the move.
    Returns [{date, factor, ratio, source: 'inferred', evidence}] oldest first. Pure."""
    found = []
    n = len(bars)
    tol = FUND_SPLIT_TOL
    for i in range(1, n):
        pc, c = float(bars[i - 1]["c"]), float(bars[i]["c"])
        if pc <= 0 or c <= 0:
            continue
        r = c / pc
        if 0.56 < r < 1.8:
            continue
        before = [float(b.get("v") or 0) for b in bars[max(0, i - 5):i]]
        after = [float(b.get("v") or 0) for b in bars[i:i + 5]]
        fresh = len(after) < 3
        if len(before) < 3 or not sum(before):
            continue
        if fresh:
            med = [float(b.get("v") or 0) for b in bars[max(0, i - 20):i]]
            med = sorted(med)[len(med) // 2] if med else 0.0
            v_day = float(bars[i].get("v") or 0)
            if not med or not v_day:
                continue
            vr = med / v_day                                                    # the split day's own shares traded against the sessions before it
        else:
            if not sum(after):
                continue
            vr = (sum(before) / len(before)) / (sum(after) / len(after))
        snap = min(COMMON_RATIOS, key=lambda x: abs(math.log(x) - math.log(r)))
        exact = abs(math.log(snap) - math.log(r)) <= math.log(1.02)            # within 2% of a common split ratio
        volume_matches = abs(math.log(vr) - math.log(r)) <= math.log(1.6)       # shares traded moved inversely by about the same amount
        volume_direction = (vr > 1.0) if r > 1 else (vr < 1.0)                # ... or at least in the split's direction (a reverse split thins volume, a split thickens it)
        volume_bounded = abs(math.log(vr) - math.log(r)) <= math.log(2.5)      # ... and not many times past it: a crash on 8x the volume is a crash
        if fresh:
            # one session of evidence only: the ratio must sit near a common split ratio (a fund 15%, a stock 6% - its own move
            # on the split day) AND the day's shares must move the split's way; a stock's shares by no more than x2.5 past the
            # split's own ratio (a crash on 9x the shares is a crash) - a fund is not bounded (1.0.10: QUAL 4:1 printed 22.6x
            # the shares on its split day; a fund that is not leveraged cannot lose 76% in a session)
            near = abs(math.log(snap) - math.log(r)) <= math.log(tol if fund else 1.06)
            if not (near and volume_direction and (fund or volume_bounded)):
                continue
            event = {"date": bars[i]["date"], "factor": f(snap, 6), "ratio": f(r, 4), "source": "inferred", "evidence": "fresh-volume" if volume_matches else "fresh-ratio"}
            if at_open(pc, bars[i].get("o"), r):
                found.append(event)
            else:
                _turn_down(refused, event, bars[i], pc)
            continue
        if not (volume_matches or (exact and volume_direction and volume_bounded)):
            continue                                                            # a crash or a squeeze: volume explodes the other way
        ratio = snap if abs(math.log(snap) - math.log(r)) <= math.log(1.04) else r
        event = {"date": bars[i]["date"], "factor": f(ratio, 6), "ratio": f(r, 4), "source": "inferred", "evidence": "volume" if volume_matches else "ratio"}
        if at_open(pc, bars[i].get("o"), r):
            found.append(event)
        else:
            _turn_down(refused, event, bars[i], pc)
    return found


def months_between(first_iso, last_iso):
    y, m = int(first_iso[:4]), int(first_iso[5:7])
    ly, lm = int(last_iso[:4]), int(last_iso[5:7])
    out = []
    while (y, m) <= (ly, lm):
        out.append("%04d-%02d" % (y, m))
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out


def polygon_splits(s3, first_iso, last_iso, want):
    """1.0.11 - Polygon's split reference rows (the bank's monthly windows under BANK_SPLITS_ROOT) for the tickers in
    `want` between two dates: {ticker: [{date, split_from, split_to}]}, plus how many windows were read. The leaders
    desk reads the same file; the corporate-actions index (200 names a day, stocks only) misses fund splits."""
    out, n = {}, 0

    def one(month):
        try:
            doc, _ = get_json(s3, BANK_SPLITS_ROOT + month + ".json.gz")
        except Exception:  # noqa: BLE001
            return None
        return doc if isinstance(doc, list) else (doc.get("results") if isinstance(doc, dict) else None)
    with ThreadPoolExecutor(max_workers=8) as pool:
        for rows in pool.map(one, months_between(first_iso, last_iso)):
            if rows is None:
                continue
            n += 1
            for r in rows:
                t = str((r.get("ticker") if isinstance(r, dict) else "") or "").upper().strip().replace("-", ".")
                d = str(r.get("execution_date") or "") if isinstance(r, dict) else ""
                if t in want and first_iso <= d <= last_iso and r.get("split_from") and r.get("split_to"):
                    out.setdefault(t, []).append({"date": d, "split_from": r["split_from"], "split_to": r["split_to"]})
    return out, n


def confirm_recorded(bars, recorded):
    """1.0.11 (the leaders desk's rule) - recorded splits the bank's bars still carry UNADJUSTED: the bank's history was
    pulled adjusted, so a split that executed before the pull is already inside the bars and must not be applied twice;
    only sessions appended after the pull are raw. A recorded split is applied when the bars print it: the close-to-close
    ratio on the execution session (or the next two) lands within 15% of the split's price factor (split_from /
    split_to). Returns the events to apply ({date, factor, ratio, source: 'polygon-splits', split_from, split_to}). Pure."""
    out = []
    if not bars or not recorded:
        return out
    idx = {b["date"]: i for i, b in enumerate(bars)}
    dates = [b["date"] for b in bars]
    for e in recorded:
        try:
            factor = float(e["split_from"]) / float(e["split_to"])
            day = str(e["date"])
        except (KeyError, TypeError, ValueError, ZeroDivisionError):
            continue
        if factor <= 0 or abs(math.log(factor)) < RECORDED_MIN_LN:
            continue
        i = idx.get(day)
        if i is None:
            later = [k for k, d in enumerate(dates) if d > day]
            i = later[0] if later else None
        if i is None or i < 1:
            continue
        for j in range(i, min(i + 3, len(bars))):
            pc, c = float(bars[j - 1]["c"]), float(bars[j]["c"])
            if pc > 0 and c > 0 and abs(math.log(c / pc) - math.log(factor)) <= RECORDED_TOL_LN:
                out.append({"date": bars[j]["date"], "factor": f(factor, 6), "ratio": f(c / pc, 4), "source": "polygon-splits", "split_from": e.get("split_from"), "split_to": e.get("split_to")})
                break
    return out


def recorded_splits(s3, index, tickers):
    """Split events for the tickers the corporate-actions producer covers with at least one split: {ticker: [events]}."""
    out = {}
    tk = (index or {}).get("tickers") or {}
    for t in tickers:
        ent = tk.get(t)
        if not isinstance(ent, dict) or not ent.get("n_splits"):
            continue
        doc, _, _ = optional(s3, ACTIONS_PREFIX + t + ".json")
        ev = [{"date": e.get("date"), "factor": e.get("factor"), "ratio_from": e.get("ratio_from"), "ratio_to": e.get("ratio_to"), "source": "corporate-actions"}
              for e in ((doc or {}).get("events") or []) if isinstance(e, dict) and e.get("type") == "split" and e.get("date") and e.get("factor")]
        if ev:
            out[t] = ev
    return out


def effective_session(manifest_last, bench, bars_by, share=THIN_SHARE):
    """1.0.12 - (session, thin_days): the newest day carried by the benchmark and by at least `share` of the banked
    universe's series. `thin_days` names every newer day that was set aside: [{"day", "tickers", "of", "benchmark"}].
    The manifest's last session is only a candidate - a grouped file of weekend stragglers moves it without a session
    behind it - and the desk never runs ahead of it (a fold in progress is not a session either). With no banked
    series at all (the time budget ran out before the bars) the manifest's word stands."""
    last = {t: b[-1]["date"] for t, b in bars_by.items() if b}
    n = len(last)
    if not n:
        return manifest_last, []
    bench_last = bench[-1]["date"] if bench else None
    days = sorted({d for d in list(last.values()) + [bench_last, manifest_last] if d and (not manifest_last or d <= manifest_last)}, reverse=True)
    thin = []
    for d in days:
        have = sum(1 for x in last.values() if x >= d)
        bench_has = bool(bench_last) and bench_last >= d
        if bench_has and have >= share * n:
            return d, thin
        thin.append({"day": d, "tickers": have, "of": n, "benchmark": bench_has})
    return manifest_last, []            # no day qualifies (a bank in pieces): say nothing new, the stale flags speak


def through(bars, session):
    """The series up to and including `session` (bars after it are left out of the run, never out of the bank)."""
    if not bars or not session or bars[-1]["date"] <= session:
        return bars
    return [b for b in bars if b["date"] <= session]


def row_for(t, meta, bars, bench, bank_last):
    c = [float(b["c"]) for b in bars]
    h = horizons(c) if len(c) >= 2 else {k: None for k, _ in HORIZONS}
    row = {"ticker": t, "name": meta.get("name"), "sleeve": meta.get("sleeve"), "scopes": meta.get("scopes") or [], "kind": meta.get("kind"),
           "asset_class": meta.get("asset_class"), "class_sub": meta.get("class_sub"),
           "sector": meta.get("sector"), "industry": meta.get("industry"), "px": f(c[-1]) if c else None, "as_of": bars[-1]["date"] if bars else None,
           "sessions": len(bars), "stale": bool(bars and bank_last and bars[-1]["date"] < bank_last), "h": h, "vs": None, "composite_pp": None, "z": None,
           "strength": None, "posture": None, "pattern": pattern(bars), "coil": None, "flow": None, "f13": None, "capture": None, "asym_pp": None, "both_pp": None, "bigday_pp": None, "asym_rank": None, "industry_read": None}
    row.update({k: None for k in ("rs_trend_63", "rs_consistency_63", "rs_vs_52w", "rs_52w_pos", "rs_new_high", "ir_63", "vol_63", "excess_vol_63")})
    row.update(context_52w(bars))
    if len(bars) < MIN_SESSIONS or not bench:
        return row
    _, c_al, s_al = align(bars, bench)
    if len(c_al) < MIN_SESSIONS:
        return row
    sh = horizons(s_al)
    hh = horizons(c_al)
    row["vs"] = {k: f(hh[k] - sh[k]) if (hh.get(k) is not None and sh.get(k) is not None) else None for k, _ in HORIZONS}
    row["composite_pp"] = composite(row["vs"])
    row.update(rs_metrics(c_al, s_al))
    row["capture"] = {str(ASYM_SHORT): capture(c_al, s_al, ASYM_SHORT), str(ASYM_N): capture(c_al, s_al, ASYM_N), str(BIG_N): capture(c_al, s_al, BIG_N)}
    row["asym_pp"] = (row["capture"][str(ASYM_N)] or {}).get("asym_pp")
    row["both_pp"] = (row["capture"][str(ASYM_N)] or {}).get("both_pp")
    row["bigday_pp"] = (row["capture"][str(BIG_N)] or {}).get("bigday_pp")
    row["posture"] = posture(hh["d"], sh["d"])
    row["coil"] = coil(bars, c_al, s_al, row["rs_trend_63"])
    cl = row["coil"]
    if cl.get("tier") and row.get("kind") != "fund" and cl.get("atr14_pct") is not None and cl["atr14_pct"] <= DEAL_ATR_PCT and (cl.get("base_range_pct") or 99) <= DEAL_RANGE_PCT:
        cl["flag"] = "PINNED"            # a stock printing almost no daily range inside a sliver of a base trades like a pending deal, not an accumulation
        cl["flag_note"] = "deal-like: ATR %.2f%% <= %.1f%% and base range %.2f%% <= %.1f%%; kept off the coil board" % (cl["atr14_pct"], DEAL_ATR_PCT, cl["base_range_pct"], DEAL_RANGE_PCT)
    return row


# ------------------------------------------------------------------------------------------------------------- thesis
def _mean(xs):
    return sum(xs) / len(xs) if xs else None


def _median(xs):
    xs = sorted(xs)
    n = len(xs)
    return None if not n else (xs[n // 2] if n % 2 else 0.5 * (xs[n // 2 - 1] + xs[n // 2]))


def bucket_stats(items, spy):
    """items: [(ret_pct, cls)] for one group on one session; spy: SPY's return that session. Pure."""
    n = len(items)
    if not n:
        return {"n": 0}
    rets = [x[0] for x in items]
    up = sum(1 for r in rets if r > FLAT_PCT)
    flat = sum(1 for r in rets if -FLAT_PCT <= r <= FLAT_PCT)
    down_less = sum(1 for r in rets if r < -FLAT_PCT and r > spy)
    down_more = sum(1 for r in rets if r < -FLAT_PCT and r <= spy)
    hit = sum(1 for r in rets if r > spy)
    held = sum(1 for r in rets if r >= -FLAT_PCT or r > spy)
    return {"n": n, "mean_ret_pct": f(_mean(rets)), "median_ret_pct": f(_median(rets)), "mean_excess_pp": f(_mean(rets) - spy), "hit_pct": f(100.0 * hit / n, 1),
            "up_pct": f(100.0 * up / n, 1), "flat_pct": f(100.0 * flat / n, 1), "down_less_pct": f(100.0 * down_less / n, 1), "down_more_pct": f(100.0 * down_more / n, 1),
            "held_up_pct": f(100.0 * held / n, 1)}


def day_tables(entries, spy, with_names=False):
    """entries: [(ticker, decile, ret_pct, cls, strength_pct)]. Decile 9 = the strongest tenth. Pure."""
    dec = {d: [] for d in range(10)}
    for t, d, r, cls, st in entries:
        dec[d].append((r, cls))
    out = {"n": len(entries), "deciles": [bucket_stats(dec[d], spy) for d in range(10)], "top": bucket_stats(dec[9], spy), "bottom": bucket_stats(dec[0], spy)}
    out["top_minus_bottom_pp"] = f((out["top"].get("mean_ret_pct") or 0) - (out["bottom"].get("mean_ret_pct") or 0)) if out["top"].get("n") and out["bottom"].get("n") else None
    if with_names:
        top = sorted([e for e in entries if e[1] == 9], key=lambda e: -e[2])
        out["top_names"] = [{"ticker": t, "ret_pct": f(r), "strength": f(st, 1), "asset_class": cls} for t, d, r, cls, st in top][:120]
        bot = sorted([e for e in entries if e[1] == 0], key=lambda e: -e[2])
        out["bottom_names"] = [{"ticker": t, "ret_pct": f(r), "strength": f(st, 1), "asset_class": cls} for t, d, r, cls, st in bot][:60]
    return out


def class_tables(entries, spy, with_names=False):
    by = {}
    for t, d, r, cls, st in entries:
        by.setdefault(cls or "unknown", []).append((t, d, r, cls, st))
    out = {}
    for cls, items in by.items():
        st = bucket_stats([(x[2], cls) for x in items], spy)
        if with_names:
            srt = sorted(items, key=lambda e: -e[2])
            st["best"] = [{"ticker": x[0], "ret_pct": f(x[2]), "strength": f(x[4], 1)} for x in srt[:5]]
            st["worst"] = [{"ticker": x[0], "ret_pct": f(x[2]), "strength": f(x[4], 1)} for x in srt[-5:][::-1]]
            st["median_strength"] = f(_median([x[4] for x in items]), 1)
        out[cls] = st
    return out


def _deciles(scored):
    """scored: [(key, score, payload)] -> {key: (decile 0-9, percentile)} by ascending score. Pure."""
    srt = sorted(scored, key=lambda x: x[1])
    m = len(srt)
    return {k: (min(9, int(10 * idx / m)), 100.0 * idx / m) for idx, (k, _, _) in enumerate(srt)}


def thesis_block(rows, bench, bars_by, log=print):
    """Walk-forward test of the desk's thesis - 1.0.9: three definitions of "strong" compared on the same sessions, over
    the last 21 / 63 / 252 sessions (the year is the reference; "a year back might give you stale data"):
      strength  - the live momentum rank (excess return vs SPY on 1d/5d/21d/63d/126d, cross-sectional z, percentile);
      asymmetry - the trailing-63-session both_pp: the WEAKER of mean excess on SPY's down days / on its up days
                  ("dump less than the S&P 500 dump, rally more than the S&P 500 rally" - a name needs both; the 1.0.8
                  sum let one-sided beta in and ran -0.88 pp on the quarter's dump days);
      bigdays   - the trailing-126-session min(mean excess on SPY's dump days, on its rally days), >= 3 of each
                  (the same words measured on the big days themselves);
    all ranked from the closes through the SESSION BEFORE, all measured on the session itself, on every dump day
    (SPY <= DUMP_PCT), every rally day (SPY >= RALLY_PCT) and every session; plus industry confirmation: the top decile
    whose industry (its ranked members in this universe) also sits in the top 30% that session ("entire industry seeing
    strength is even better"). Pure given the bars."""
    t0 = time.time()
    bdates = [b["date"] for b in bench]
    bidx = {d: i for i, d in enumerate(bdates)}
    sp = [float(b["c"]) for b in bench]
    n = len(bdates)
    lags = [(k, lag) for k, lag in HORIZONS if k in dict(WEIGHTS)]
    max_lag = max(max(lag for _, lag in lags), ASYM_N, BIG_N)
    pop = []
    for r in rows:
        if r.get("strength") is None or r.get("excluded"):
            continue
        cb = [None] * n
        for b in bars_by.get(r["ticker"]) or []:
            j = bidx.get(b["date"])
            if j is not None:
                c = float(b["c"])
                if c > 0:
                    cb[j] = c
        # prefix sums of the daily excess on SPY's down days / up days and on its dump days / rally days (any session in O(1))
        dn_s, up_s, dn_n, up_n = [0.0] * n, [0.0] * n, [0] * n, [0] * n
        bd_s, br_s, bd_n, br_n = [0.0] * n, [0.0] * n, [0] * n, [0] * n
        for i in range(1, n):
            dn_s[i], up_s[i], dn_n[i], up_n[i] = dn_s[i - 1], up_s[i - 1], dn_n[i - 1], up_n[i - 1]
            bd_s[i], br_s[i], bd_n[i], br_n[i] = bd_s[i - 1], br_s[i - 1], bd_n[i - 1], br_n[i - 1]
            if cb[i] and cb[i - 1] and sp[i - 1] > 0:
                spr = (sp[i] / sp[i - 1] - 1.0) * 100.0
                ex = (cb[i] / cb[i - 1] - 1.0) * 100.0 - spr
                if spr < 0:
                    dn_s[i] += ex; dn_n[i] += 1
                elif spr > 0:
                    up_s[i] += ex; up_n[i] += 1
                if spr <= DUMP_PCT:
                    bd_s[i] += ex; bd_n[i] += 1
                elif spr >= RALLY_PCT:
                    br_s[i] += ex; br_n[i] += 1
        pop.append((r["ticker"], r.get("asset_class"), r.get("industry") if r.get("asset_class") == "stock" else None, cb, dn_s, up_s, dn_n, up_n, bd_s, br_s, bd_n, br_n))
    first = max(max_lag + 2, n - THESIS_DAYS)
    if n < max_lag + 3 or not pop:
        return {"error": "not enough sessions or no ranked rows", "sessions": n, "n_rows": len(pop)}
    days, deep_days, last = [], [], None
    for j in range(first, n):
        i = j - 1
        if sp[i] <= 0 or sp[j] <= 0:
            continue
        spy_ret = (sp[j] / sp[i] - 1.0) * 100.0
        ex, asym, big, rets = {}, {}, {}, {}
        for t, cls, ind, cb, dn_s, up_s, dn_n, up_n, bd_s, br_s, bd_n, br_n in pop:
            ci, cj = cb[i], cb[j]
            if not ci or not cj:
                continue
            vs = {}
            for k, lag in lags:
                a = cb[i - lag]
                if a and sp[i - lag] > 0:
                    vs[k] = (ci / a - 1.0) * 100.0 - (sp[i] / sp[i - lag] - 1.0) * 100.0
            if vs:
                ex[t] = vs
                rets[t] = ((cj / ci - 1.0) * 100.0, cls, ind)
            nd, nu = dn_n[i] - dn_n[i - ASYM_N], up_n[i] - up_n[i - ASYM_N]
            if nd >= 5 and nu >= 5:
                asym[t] = min((dn_s[i] - dn_s[i - ASYM_N]) / nd, (up_s[i] - up_s[i - ASYM_N]) / nu)
            kd, kr = bd_n[i] - bd_n[i - BIG_N], br_n[i] - br_n[i - BIG_N]
            if kd >= BIG_MIN and kr >= BIG_MIN:
                big[t] = min((bd_s[i] - bd_s[i - BIG_N]) / kd, (br_s[i] - br_s[i - BIG_N]) / kr)
        if len(ex) < THESIS_MIN_ROWS:
            continue
        stats = {}
        for k, _ in WEIGHTS:
            xs = [v[k] for v in ex.values() if k in v]
            sd = stdev(xs)
            stats[k] = (sum(xs) / len(xs), sd) if xs and sd else None
        zrows = []
        for t, vs in ex.items():
            z = w = 0.0
            for k, wt in WEIGHTS:
                st = stats.get(k)
                if st and k in vs:
                    z += max(-3.0, min(3.0, (vs[k] - st[0]) / st[1])) * wt
                    w += wt
            if w:
                zrows.append((t, z / w, None))
        zmap = {t: z for t, z, _ in zrows}
        d_str = _deciles(zrows)
        d_asy = _deciles([(t, a, None) for t, a in asym.items() if t in rets])
        d_big = _deciles([(t, a, None) for t, a in big.items() if t in rets]) if len([t for t in big if t in rets]) >= THESIS_MIN_ROWS else {}
        # industry percentile that session: median momentum z of the industry's ranked stocks here
        ind_z = {}
        for t, (ret, cls, ind) in rets.items():
            if ind and t in zmap:
                ind_z.setdefault(ind, []).append(zmap[t])
        ind_med = {ind: sorted(v)[len(v) // 2] for ind, v in ind_z.items() if len(v) >= IND_MIN}
        ind_pct = {}
        if len(ind_med) >= 5:
            vals = list(ind_med.values())
            ind_pct = {ind: percentile_of(m, vals) for ind, m in ind_med.items()}
        preds = {}
        for name, dmap in (("strength", d_str), ("asymmetry", d_asy), ("bigdays", d_big)):
            entries = [(t, dmap[t][0], rets[t][0], rets[t][1], dmap[t][1]) for t in dmap if t in rets]
            stocks = [e for e in entries if e[3] == "stock"]
            if stocks:
                stocks.sort(key=lambda e: e[4])
                ms = len(stocks)
                stocks = [(t, min(9, int(10 * idx / ms)), ret, cls, 100.0 * idx / ms) for idx, (t, d, ret, cls, st) in enumerate(stocks)]
            preds[name] = {"entries": entries, "stocks": stocks}
        is_dump, is_rally, is_last = spy_ret <= DUMP_PCT, spy_ret >= RALLY_PCT, j == n - 1
        names = is_last or (is_dump or is_rally) and j >= n - 63
        rec = {"date": bdates[j], "ranked_as_of": bdates[i], "spy_ret_pct": f(spy_ret), "dump": is_dump, "rally": is_rally, "n": len(rets), "by_class": class_tables(preds["strength"]["entries"], spy_ret, with_names=is_last)}
        for name, pr in preds.items():
            rec[name] = {"all": day_tables(pr["entries"], spy_ret, with_names=names), "stocks": day_tables(pr["stocks"], spy_ret, with_names=names) if pr["stocks"] else None} if pr["entries"] else None
        # industry-confirmed: the strength top decile whose industry sits in the top 30% that session, against the rest of the top decile
        top = [e for e in preds["strength"]["stocks"] if e[1] == 9]
        conf = [e for e in top if ind_pct.get(rets[e[0]][2]) is not None and ind_pct[rets[e[0]][2]] >= IND_CONFIRM_PCT]
        unconf = [e for e in top if e not in conf]
        rec["confirmed"] = {"n_industries_ranked": len(ind_pct), "top": bucket_stats([(e[2], e[3]) for e in top], spy_ret), "confirmed": bucket_stats([(e[2], e[3]) for e in conf], spy_ret),
                            "unconfirmed": bucket_stats([(e[2], e[3]) for e in unconf], spy_ret)}
        if names:
            rec["confirmed"]["confirmed_names"] = [{"ticker": e[0], "ret_pct": f(e[2]), "industry": rets[e[0]][2], "industry_pct": f(ind_pct.get(rets[e[0]][2]), 0)} for e in sorted(conf, key=lambda e: -e[2])]
        deep_days.append(rec)
        def _tbl(pred, which="top"):
            return ((rec.get(pred) or {}).get("all") or {}).get(which) or {}
        days.append({"date": bdates[j], "spy_ret_pct": rec["spy_ret_pct"], "dump": is_dump, "rally": is_rally,
                     "strength_top_excess_pp": _tbl("strength").get("mean_excess_pp"), "strength_top_held_up_pct": _tbl("strength").get("held_up_pct"),
                     "asymmetry_top_excess_pp": _tbl("asymmetry").get("mean_excess_pp"), "asymmetry_top_held_up_pct": _tbl("asymmetry").get("held_up_pct"),
                     "bigdays_top_excess_pp": _tbl("bigdays").get("mean_excess_pp"), "bigdays_top_held_up_pct": _tbl("bigdays").get("held_up_pct"),
                     "confirmed_excess_pp": rec["confirmed"]["confirmed"].get("mean_excess_pp"), "strength_bottom_excess_pp": _tbl("strength", "bottom").get("mean_excess_pp"),
                     "strength_decile_excess_pp": [d.get("mean_excess_pp") for d in _tbl("strength", "deciles")] if _tbl("strength", "deciles") else [],
                     "asymmetry_decile_excess_pp": [d.get("mean_excess_pp") for d in _tbl("asymmetry", "deciles")] if _tbl("asymmetry", "deciles") else []})
        if is_last:
            last = rec

    def agg(recs, pred, group):
        tops = [r[pred][group]["top"] for r in recs if r.get(pred) and r[pred].get(group) and r[pred][group]["top"].get("n")]
        bots = [r[pred][group]["bottom"] for r in recs if r.get(pred) and r[pred].get(group) and r[pred][group]["bottom"].get("n")]
        if not tops:
            return {"n_days": 0}
        dec = []
        for d in range(10):
            xs = [r[pred][group]["deciles"][d].get("mean_excess_pp") for r in recs if r.get(pred) and r[pred].get(group) and r[pred][group]["deciles"][d].get("n")]
            dec.append(f(_mean([x for x in xs if x is not None])))
        beat = sum(1 for x in tops if (x["mean_excess_pp"] or 0) > 0)
        return {"n_days": len(tops),
                "top_decile": {"mean_excess_pp": f(_mean([x["mean_excess_pp"] for x in tops])), "mean_ret_pct": f(_mean([x["mean_ret_pct"] for x in tops])), "hit_pct": f(_mean([x["hit_pct"] for x in tops]), 1),
                               "held_up_pct": f(_mean([x["held_up_pct"] for x in tops]), 1), "days_beat_spy": beat, "days_beat_spy_pct": f(100.0 * beat / len(tops), 1)},
                "bottom_decile": {"mean_excess_pp": f(_mean([x["mean_excess_pp"] for x in bots])), "mean_ret_pct": f(_mean([x["mean_ret_pct"] for x in bots])), "hit_pct": f(_mean([x["hit_pct"] for x in bots]), 1),
                                  "held_up_pct": f(_mean([x["held_up_pct"] for x in bots]), 1)} if bots else None,
                "by_decile_mean_excess_pp": dec, "top_minus_bottom_pp": f((dec[9] or 0) - (dec[0] or 0)) if dec[9] is not None and dec[0] is not None else None,
                "monotonic": all(dec[d] is not None and dec[d + 1] is not None and dec[d + 1] >= dec[d] for d in range(9))}

    def agg_conf(recs):
        c = [r["confirmed"]["confirmed"] for r in recs if r.get("confirmed") and r["confirmed"]["confirmed"].get("n")]
        u = [r["confirmed"]["unconfirmed"] for r in recs if r.get("confirmed") and r["confirmed"]["unconfirmed"].get("n")]
        t = [r["confirmed"]["top"] for r in recs if r.get("confirmed") and r["confirmed"]["top"].get("n")]
        def one(xs):
            return {"n_days": len(xs), "avg_n": f(_mean([x["n"] for x in xs]), 0), "mean_excess_pp": f(_mean([x["mean_excess_pp"] for x in xs])), "held_up_pct": f(_mean([x["held_up_pct"] for x in xs]), 1),
                    "hit_pct": f(_mean([x["hit_pct"] for x in xs]), 1), "days_beat_spy_pct": f(100.0 * sum(1 for x in xs if (x["mean_excess_pp"] or 0) > 0) / len(xs), 1)} if xs else {"n_days": 0}
        return {"top_decile_stocks": one(t), "industry_confirmed": one(c), "not_confirmed": one(u)}

    def agg_class(recs):
        out = {}
        for cls in CLASS_ORDER:
            xs = [r["by_class"][cls] for r in recs if cls in r.get("by_class", {}) and r["by_class"][cls].get("n")]
            if xs:
                out[cls] = {"n_days": len(xs), "mean_ret_pct": f(_mean([x["mean_ret_pct"] for x in xs])), "mean_excess_pp": f(_mean([x["mean_excess_pp"] for x in xs])),
                            "held_up_pct": f(_mean([x["held_up_pct"] for x in xs]), 1), "hit_pct": f(_mean([x["hit_pct"] for x in xs]), 1), "avg_n": f(_mean([x["n"] for x in xs]), 0)}
        return out

    def window_summary(k):
        recs = deep_days[-k:]
        dumps = [r for r in recs if r["dump"]]
        rallies = [r for r in recs if r["rally"]]
        dd = [r for r in dumps if r["spy_ret_pct"] is not None and r["spy_ret_pct"] <= 2.0 * DUMP_PCT]
        ws = {"sessions": len(recs), "from": recs[0]["date"] if recs else None, "to": recs[-1]["date"] if recs else None, "n_dump_days": len(dumps), "n_deep_dump_days": len(dd), "n_rally_days": len(rallies),
              "dump": {pred: {"all": agg(dumps, pred, "all"), "stocks": agg(dumps, pred, "stocks")} for pred in PREDICTORS},
              "rally": {pred: {"all": agg(rallies, pred, "all"), "stocks": agg(rallies, pred, "stocks")} for pred in PREDICTORS},
              "all_days": {pred: {"all": agg(recs, pred, "all"), "stocks": agg(recs, pred, "stocks")} for pred in PREDICTORS},
              "industry": {"dump": agg_conf(dumps), "rally": agg_conf(rallies), "all_days": agg_conf(recs)},
              "by_class_on_dumps": agg_class(dumps), "by_class_on_rallies": agg_class(rallies)}
        # both sides: for each predictor the top decile's excess on dump days and on rally days, and whether both are positive
        both = {}
        for pred in PREDICTORS:
            dn = ws["dump"][pred]["stocks"].get("top_decile") or {}
            up = ws["rally"][pred]["stocks"].get("top_decile") or {}
            both[pred] = {"dump_excess_pp": dn.get("mean_excess_pp"), "dump_held_up_pct": dn.get("held_up_pct"), "rally_excess_pp": up.get("mean_excess_pp"), "rally_hit_pct": up.get("hit_pct"),
                          "both_sides": bool((dn.get("mean_excess_pp") or 0) > 0 and (up.get("mean_excess_pp") or 0) > 0) if dn.get("n_days") is None or up else None}
        ws["both_sides"] = both
        return ws
    windows = {str(k): window_summary(k) for k in THESIS_WINDOWS}

    def words(k):
        w = windows[str(k)]
        out = []
        for pred, label in (("strength", "momentum rank"), ("asymmetry", "both-sides rank"), ("bigdays", "big-days rank")):
            d = w["dump"][pred]["stocks"]
            if not d.get("n_days") and not w["rally"][pred]["stocks"].get("n_days"):
                out.append("%s: no ranked session in the window" % label)
                continue
            r_ = w["rally"][pred]["stocks"]
            td, tr = d.get("top_decile") or {}, r_.get("top_decile") or {}
            out.append("%s: on %d dump days the top tenth of stocks ran %+.2f pp vs SPY (held up %s%%, beat SPY on %s of %d days); on %d rally days %+.2f pp (beat SPY %s%% of names)" % (
                label, d.get("n_days", 0), td.get("mean_excess_pp") or 0.0, td.get("held_up_pct"), td.get("days_beat_spy"), d.get("n_days", 0), r_.get("n_days", 0), tr.get("mean_excess_pp") or 0.0, tr.get("hit_pct")))
        ic = w["industry"]["dump"]
        if ic["industry_confirmed"].get("n_days"):
            out.append("industry-confirmed leaders on dump days: %+.2f pp, held up %s%%%s" % (
                ic["industry_confirmed"]["mean_excess_pp"] or 0.0, ic["industry_confirmed"]["held_up_pct"],
                (" (the rest of the top tenth %+.2f pp, %s%%)" % (ic["not_confirmed"].get("mean_excess_pp") or 0.0, ic["not_confirmed"].get("held_up_pct"))) if ic["not_confirmed"].get("n_days") else " (every top-tenth name was confirmed)"))
        return "Last %d sessions (%s -> %s): " % (w["sessions"], w["from"], w["to"]) + "; ".join(out) + "."
    verdict = " ".join(words(k) for k in (21, 63)) + (" Year (reference): " + words(252).split(": ", 1)[1] if "252" in windows else "")
    if last:
        def top_of(pred):
            g = last.get(pred) or {}
            return ((g.get("stocks") or g.get("all")) or {}).get("top") or {}
        lt, la, lb = top_of("strength"), top_of("asymmetry"), top_of("bigdays")
        lc = last["confirmed"]["confirmed"]
        verdict += " Last session %s (SPY %+.2f%%%s): momentum top tenth of stocks %+.2f%% (excess %+.2f pp, held up %s%%), both-sides top tenth %+.2f%% (excess %+.2f pp, held up %s%%)%s%s." % (
            last["date"], last["spy_ret_pct"], ", a dump day" if last["dump"] else ", a rally day" if last["rally"] else "", lt.get("mean_ret_pct") or 0.0, lt.get("mean_excess_pp") or 0.0, lt.get("held_up_pct"),
            la.get("mean_ret_pct") or 0.0, la.get("mean_excess_pp") or 0.0, la.get("held_up_pct"),
            (", big-days top tenth %+.2f%% (excess %+.2f pp, held up %s%%)" % (lb.get("mean_ret_pct") or 0.0, lb.get("mean_excess_pp") or 0.0, lb.get("held_up_pct"))) if lb.get("n") else "",
            (", industry-confirmed leaders %+.2f%% (excess %+.2f pp, held up %s%%, %d names)" % (lc.get("mean_ret_pct") or 0.0, lc.get("mean_excess_pp") or 0.0, lc.get("held_up_pct"), lc.get("n"))) if lc.get("n") else "")
    def compact(rec):
        """The per-day records carried in the artifact keep the decile strips short (the summaries hold the full tables)."""
        out = dict(rec)
        for pred in PREDICTORS:
            if not rec.get(pred):
                out[pred] = None
                continue
            g = {}
            for grp in ("all", "stocks"):
                x = rec[pred].get(grp)
                if x:
                    g[grp] = dict(x)
                    g[grp]["deciles"] = [{"n": d.get("n"), "mean_excess_pp": d.get("mean_excess_pp"), "held_up_pct": d.get("held_up_pct")} for d in x["deciles"]]
                else:
                    g[grp] = None
            out[pred] = g
        out["by_class"] = {c: {k: v for k, v in x.items() if k in ("n", "mean_ret_pct", "mean_excess_pp", "held_up_pct", "hit_pct", "best", "worst")} for c, x in rec["by_class"].items()}
        return out
    dump_days = [compact(r) for r in deep_days if r["dump"]]
    rally_days = [compact(r) for r in deep_days if r["rally"]]
    log("strength: thesis %d sessions, %d dump days, %d rally days, %.1fs" % (len(days), len(dump_days), len(rally_days), time.time() - t0))
    return {"window": {"sessions": len(days), "from": days[0]["date"] if days else None, "to": days[-1]["date"] if days else None, "n_rows": len(pop)},
            "dump_threshold_pct": DUMP_PCT, "rally_threshold_pct": RALLY_PCT, "flat_pct": FLAT_PCT, "asym_sessions": ASYM_N, "industry_confirm_pct": IND_CONFIRM_PCT,
            "predictors": {"strength": "the live momentum rank: excess return vs SPY on 1d/5d/21d/63d/126d, cross-sectional z, percentile",
                           "asymmetry": "both sides: trailing %d-session both_pp = the weaker of mean excess on SPY's down days / on its up days (dumps less AND rallies more)" % ASYM_N,
                           "bigdays": "big days: trailing %d-session min(mean excess on SPY's dump days <= %.0f%%, on its rally days >= +%.0f%%), at least %d of each" % (BIG_N, DUMP_PCT, RALLY_PCT, BIG_MIN)},
            "predictor_order": list(PREDICTORS),
            "last_session": last, "dump_days": list(reversed(dump_days))[:30], "rally_days": list(reversed(rally_days))[:30], "days": days,
            "windows": windows, "summary": windows.get("252") or {}, "verdict": verdict, "seconds": round(time.time() - t0, 1)}


def slim_row(r):
    cap = (r.get("capture") or {}).get(str(ASYM_N)) or {}
    ir = r.get("industry_read") or {}
    return {"ticker": r["ticker"], "name": r["name"], "sleeve": r["sleeve"], "scopes": r["scopes"], "asset_class": r.get("asset_class"), "class_sub": r.get("class_sub"),
            "strength": r["strength"], "strength_in_class": r.get("strength_in_class"), "composite_pp": r["composite_pp"],
            "vs": r["vs"], "rs_trend_63": r["rs_trend_63"], "rs_consistency_63": r["rs_consistency_63"], "ir_63": r["ir_63"], "pos_52w": r["pos_52w"],
            "coil": {k: (r["coil"] or {}).get(k) for k in ("tier", "base_len", "base_range_pct", "score", "flag")} if r.get("coil") else None,
            "f13_stance": (r.get("f13") or {}).get("stance"), "flow_w21_pct": ((r.get("flow") or {}).get("w21") or {}).get("pct_aum"),
            "asym_pp": r.get("asym_pp"), "both_pp": r.get("both_pp"), "bigday_pp": r.get("bigday_pp"), "asym_rank": r.get("asym_rank"), "down_excess_pp": cap.get("down_excess_pp"), "up_excess_pp": cap.get("up_excess_pp"),
            "dump_held_pct": cap.get("dump_held_pct"), "rally_beat_pct": cap.get("rally_beat_pct"), "industry": r.get("industry"),
            "industry_rank": ir.get("rank"), "industry_leaders_strength": ir.get("leaders_strength"), "industry_confirmed": ir.get("confirmed")}


def boards_from(rows):
    live = [r for r in rows if r.get("strength") is not None and not r.get("stale")]
    by_strength = sorted(live, key=lambda r: -r["strength"])
    coiled = sorted([r for r in live if (r.get("coil") or {}).get("tier") and not (r["coil"] or {}).get("flag")], key=lambda r: (-(r["coil"]["score"] or 0), -(r["coil"]["base_len"] or 0)))
    desk = [r for r in live if "desk" in r["scopes"]]
    slim = slim_row

    def breadth(group):
        out = {"n": len(group)}
        for k in ("w", "m", "q"):
            n = sum(1 for r in group if r["vs"] and r["vs"].get(k) is not None and r["vs"][k] > 0)
            d = sum(1 for r in group if r["vs"] and r["vs"].get(k) is not None)
            out["above_spy_" + k] = n
            out["pct_" + k] = f(100.0 * n / d, 1) if d else None
        out["rs_new_highs"] = sum(1 for r in group if r.get("rs_new_high"))
        out["coiled"] = sum(1 for r in group if (r.get("coil") or {}).get("tier") and not (r.get("coil") or {}).get("flag"))
        out["pinned"] = sum(1 for r in group if (r.get("coil") or {}).get("flag"))
        return out
    # 1.0.7: every asset class - breadth, the median rank, today's and the month's median move vs SPY, best and worst
    by_class = {}
    for cls in CLASS_ORDER:
        grp = sorted([r for r in live if r.get("asset_class") == cls], key=lambda r: -r["strength"])
        if not grp:
            continue
        def med(key):
            xs = sorted(r["vs"][key] for r in grp if r.get("vs") and r["vs"].get(key) is not None)
            return f(xs[len(xs) // 2], 2) if xs else None
        by_class[cls] = {"label": CLASS_LABEL.get(cls, cls), "n": len(grp), "median_strength": f(sorted(r["strength"] for r in grp)[len(grp) // 2], 1),
                         "median_vs_d": med("d"), "median_vs_w": med("w"), "median_vs_m": med("m"), "median_vs_q": med("q"),
                         "pct_above_spy_m": breadth(grp)["pct_m"], "pct_above_spy_q": breadth(grp)["pct_q"], "rs_new_highs": breadth(grp)["rs_new_highs"], "coiled": breadth(grp)["coiled"],
                         "best": [slim(r) for r in grp[:5]], "worst": [slim(r) for r in grp[-5:][::-1]]}
    excluded = sorted([r for r in rows if r.get("excluded")], key=lambda r: -((r.get("vs") or {}).get("d") or -999))
    return {"leaders": [slim(r) for r in by_strength[:BOARD]], "laggards": [slim(r) for r in by_strength[-BOARD:][::-1]],
            "coil": [slim(r) for r in coiled[:BOARD * 2]], "rs_new_highs": [slim(r) for r in by_strength if r.get("rs_new_high")][:BOARD],
            "breadth": {"universe": breadth(live), "desk": breadth(desk)}, "by_class": by_class, "class_order": [c for c in CLASS_ORDER if c in by_class],
            "excluded": {"leveraged": [{"ticker": r["ticker"], "name": r["name"], "vs_d": (r.get("vs") or {}).get("d"), "h_d": (r.get("h") or {}).get("d")} for r in excluded]},
            "n_ranked": len(live)}


def build(s3, now, log=print, remaining_s=300.0):
    started = time.time()
    now_iso = now.isoformat()
    errors = []
    # 1. inputs
    man, _, man_err = optional(s3, polygon_bankfirst.MANIFEST)
    man = man or {}
    bank_last = man.get("last_session")
    desk, desk_mod, desk_err = optional(s3, DESK_KEY)
    flows, desk_names = flows_from_desk(desk, now_iso) if desk else ({}, {})
    canon, canon_mod, canon_err = optional(s3, CANON_KEY)
    if canon:
        for t, v in flows_from_canonical(canon, now_iso).items():
            flows.setdefault(t, v)
    # the paid history stopped on 2026-12-09: a fund with nothing current gets the issuer's own daily figures
    with ThreadPoolExecutor(max_workers=12) as pool:
        def universe_one(t):
            try:
                return t, universe_flow.read(s3, S3_BUCKET, t, bank_last), None
            except Exception as exc:  # noqa: BLE001
                return t, None, type(exc).__name__
        for t, v, why in pool.map(universe_one, sorted(t for t, v in flows.items() if not v["current"])):
            if v and v["current"]:
                flows[t] = dict(v, processed=v["effective"], reference_end=v["effective"], aligned={"1": True, "5": True, "21": True}, status="issuer_daily_figures")
            elif why:
                errors.append({"input": "etf-universe-flow", "ticker": t, "error": why})
    tbl, tbl_mod, tbl_err = optional(s3, TICKERS_KEY)
    f13 = f13_rows(tbl) if tbl else {}
    leaders_doc, leaders_mod, leaders_err = optional(s3, LEADERS_KEY)
    if leaders_err:
        errors.append({"input": "leaders", "error": leaders_err})
    for k, e in (("polygon-eod-manifest", man_err), ("etf-desk", desk_err), ("canonical-flows", canon_err), ("13f-tickers", tbl_err)):
        if e:
            errors.append({"input": k, "error": e})
    try:
        sp500 = fmp_bank.walker("sp500-constituent") or []
        if not isinstance(sp500, list):
            sp500 = []
    except Exception as exc:  # noqa: BLE001
        sp500, _ = [], errors.append({"input": "sp500-constituent", "error": "%s: %s" % (type(exc).__name__, str(exc)[:120])})
    etf_desk = list(etf_desk_catalog.DESK) if etf_desk_catalog else []
    u = universe(etf_desk, sp500, f13, desk_names)
    log("strength: universe %d (desk %d, etf-desk %d, sp500 %d, 13f %d), bank last session %s" % (
        len(u), sum(1 for v in u.values() if "desk" in v["scopes"]), sum(1 for v in u.values() if "etf-desk" in v["scopes"]),
        sum(1 for v in u.values() if "sp500" in v["scopes"]), sum(1 for v in u.values() if "13f" in v["scopes"]), bank_last))
    prof = profile_lookup(list(u.keys()))
    for t, meta in u.items():
        p = prof.get(t) or {}
        f13r = f13.get(t) or {}
        meta["name"] = meta.get("name") or p.get("name") or t
        meta["sector"] = p.get("sector") or f13r.get("sector")
        meta["industry"] = p.get("industry") or f13r.get("industry")
        scopes = meta.get("scopes") or []
        meta["kind"] = ("fund" if (t in flows or p.get("is_etf") or f13r.get("kind") == "fund" or t in ASSET_CLASS or "etf-desk" in scopes)
                        else "stock" if (p or f13r or "sp500" in scopes or "13f" in scopes or meta.get("sleeve") == "STOCK") else None)
        meta["asset_class"], meta["class_sub"] = asset_class_of(t, meta["kind"], meta["name"])
    # 2. bars (bank only)
    bench = read_bars(s3, BENCH)
    if not bench:
        raise RuntimeError("the Polygon EOD bank has no %s bars" % BENCH)
    deadline = started + max(0.0, remaining_s - RESERVE_S)   # bars stop at the deadline; rows, boards and the put need the reserve
    tickers = [t for t in u if t != BENCH]
    bars_by = {}

    def fetch(t):
        if time.time() > deadline:
            return t, None
        try:
            return t, read_bars(s3, t)
        except Exception as exc:  # noqa: BLE001
            errors.append({"ticker": t, "error": "%s: %s" % (type(exc).__name__, str(exc)[:80])})
            return t, []
    with ThreadPoolExecutor(max_workers=THREADS) as pool:
        for t, b in pool.map(fetch, tickers):
            bars_by[t] = b
    unbanked = sorted(t for t, b in bars_by.items() if b is not None and not b)
    skipped = sorted(t for t, b in bars_by.items() if b is None)
    # 2a. 1.0.12: the session is read from the bars - a thin day (weekend stragglers) is set aside, not ranked on
    manifest_last = bank_last
    bank_last, thin_days = effective_session(manifest_last, bench, bars_by)
    if thin_days:
        bench = through(bench, bank_last)
        bars_by = {t: (through(b, bank_last) if b else b) for t, b in bars_by.items()}
        log("strength: the bank's manifest says last session %s; the bars say %s - set aside as thin: %s" % (
            manifest_last, bank_last, json.dumps(thin_days)))
    # 2b. splits: the bank's grouped-daily rows are unadjusted; recorded splits first, then volume-confirmed inferred ones
    actions_index, actions_mod, actions_err = optional(s3, ACTIONS_INDEX_KEY)
    if actions_err:
        errors.append({"input": "corporate-actions-index", "error": actions_err})
    recorded = recorded_splits(s3, actions_index, [t for t, b in bars_by.items() if b] + [BENCH])
    banked = {t for t, b in bars_by.items() if b} | {BENCH}
    first_day = min([b[0]["date"] for b in bars_by.values() if b] + [bench[0]["date"] if bench else bank_last or "2026-01-01"])
    poly, n_windows = polygon_splits(s3, first_day, bank_last or (bench[-1]["date"] if bench else first_day), banked)
    splits_by, split_refused = {}, {}
    for t in list(bars_by.keys()) + [BENCH]:
        b = bench if t == BENCH else bars_by.get(t)
        if not b:
            continue
        ev = confirm_recorded(b, poly.get(t))                                   # Polygon's reference first, only where the bars print the split
        # the corporate-actions record too only where the bars print it: Booking's April 25-for-1 was already inside them, and applied
        # again (from the wrong side) it read -97% on a year for -28%
        acts = [dict(x, source="corporate-actions") for x in confirm_recorded(b, [{"date": x["date"], "split_from": x.get("ratio_from"), "split_to": x.get("ratio_to")} for x in recorded.get(t) or []])]
        ev += [x for x in acts if not any(abs((datetime.fromisoformat(x["date"]) - datetime.fromisoformat(r["date"])).days) <= 3 for r in ev)]
        adjusted = apply_splits(b, ev) if ev else b
        m_ = u.get(t) or {}
        is_fund = t == BENCH or (m_.get("kind") == "fund" and m_.get("asset_class") != "leveraged")
        near = lambda x, ev=ev: any(abs((datetime.fromisoformat(x["date"]) - datetime.fromisoformat(r["date"])).days) <= 3 for r in ev)   # noqa: E731
        turned_down = []
        inferred = [x for x in infer_splits(adjusted, fund=is_fund, refused=turned_down) if not near(x)]
        turned_down = [x for x in turned_down if not near(x)]
        if turned_down:
            split_refused[t] = turned_down
        if inferred:
            adjusted = apply_splits(adjusted, inferred)
            ev = ev + inferred
        if ev:
            splits_by[t] = ev
        if t == BENCH:
            bench = adjusted
        else:
            bars_by[t] = adjusted
    # 3. rows
    rows = []
    for t in tickers:
        b = bars_by.get(t)
        if not b:
            continue
        r = row_for(t, u[t], b, bench, bank_last)
        r["splits"] = splits_by.get(t)
        r["flow"] = flows.get(t)
        r["f13"] = f13.get(t)
        rows.append(r)
    stats = rank_rows(rows)
    industries = industry_reads(rows, leaders_doc)
    rows.sort(key=lambda r: (-(r["strength"] if r["strength"] is not None else -1), r["ticker"]))
    boards = boards_from(rows)
    inds = sorted(industries.values(), key=lambda t: -(t["median_strength"] or 0))
    boards["industries"] = {"strongest": inds[:20], "weakest": inds[-20:][::-1], "n": len(inds), "n_confirmed": sum(1 for t in inds if t["confirmed"]),
                            "leaders_generated_at": (leaders_doc or {}).get("generated_at"), "leaders_industries": len((leaders_doc or {}).get("industries") or [])}
    boards["asymmetry"] = {"leaders": [slim_row(r) for r in sorted([r for r in rows if r.get("asym_rank") is not None and not r.get("stale")], key=lambda r: -r["asym_rank"])[:BOARD]],
                           "laggards": [slim_row(r) for r in sorted([r for r in rows if r.get("asym_rank") is not None and not r.get("stale")], key=lambda r: r["asym_rank"])[:BOARD]],
                           "confirmed_leaders": [slim_row(r) for r in rows if r.get("strength") is not None and r["strength"] >= 90 and (r.get("industry_read") or {}).get("confirmed") and not r.get("stale")][:BOARD]}
    on_board = {x["ticker"] for key in ("leaders", "laggards", "coil", "rs_new_highs") for x in boards[key]}
    for r in rows:
        if "desk" in r["scopes"] or r["ticker"] in on_board:
            r["spark"] = [f(float(b["c"]), 4) for b in bars_by[r["ticker"]][-SPARK:]]
    bench_h = horizons([float(b["c"]) for b in bench])
    bench_ctx = context_52w(bench)
    try:
        thesis = thesis_block(rows, bench, bars_by, log=log)
    except Exception as exc:  # noqa: BLE001
        thesis = {"error": "%s: %s" % (type(exc).__name__, str(exc)[:200])}
        errors.append({"input": "thesis", "error": thesis["error"]})
    flows_summary = {"desk_generated_at": (desk or {}).get("generated_at"), "desk_last_modified": desk_mod, "reference_end": ((desk or {}).get("reference") or {}).get("end_date"),
                     "n_configured": len(((desk or {}).get("funds") or {})), "n_current_now": sum(1 for v in flows.values() if v["current"]),
                     "n_in_universe": sum(1 for r in rows if r["flow"]), "n_universe_current": sum(1 for r in rows if r["flow"] and r["flow"]["current"]),
                     "n_universe_w5": sum(1 for r in rows if r["flow"] and r["flow"].get("w5")), "canonical_generated_at": (canon or {}).get("generated_at"),
                     "canonical_funds": len(((canon or {}).get("funds") or {}))}
    f13_summary = {"period": (tbl or {}).get("period"), "generated_at": (tbl or {}).get("generated_at"), "n_tickers": (tbl or {}).get("n_tickers"), "last_modified": tbl_mod,
                   "n_in_universe": sum(1 for r in rows if r["f13"])}
    sources = [{**s, **head(s3, s["key"], now, s["expected_h"])} for s in SOURCES]
    out = {
        "engine": ENGINE, "version": VERSION, "contract": CONTRACT, "generated_at": now.isoformat(timespec="seconds"),
        "as_of": bank_last, "bank": {"last_session": bank_last, "updated_at": man.get("updated_at"), "tickers": man.get("tickers"), "first_session": man.get("first_session"),
                                     "lookback_sessions": LOOKBACK, "manifest_last_session": manifest_last, "thin_days": thin_days},
        "benchmark": {"ticker": BENCH, "px": f(float(bench[-1]["c"])), "as_of": bench[-1]["date"], "h": bench_h, "sessions": len(bench), **bench_ctx},
        "splits": {"index_generated_at": (actions_index or {}).get("generated_at"), "index_covered": (actions_index or {}).get("covered"), "index_last_modified": actions_mod,
                   "polygon_windows_read": n_windows, "polygon_reference_rows": sum(len(v) for v in poly.values()),
                   "n_rows_adjusted": sum(1 for r in rows if r.get("splits")), "recorded": sum(1 for r in rows for e in (r.get("splits") or []) if e.get("source") == "corporate-actions"),
                   "polygon": sum(1 for r in rows for e in (r.get("splits") or []) if e.get("source") == "polygon-splits"),
                   "inferred": sum(1 for r in rows for e in (r.get("splits") or []) if e.get("source") == "inferred"),
                   "n_refused": len(split_refused), "refused": {t: ev for t, ev in sorted(split_refused.items())},
                   "note": "bank bars are unadjusted grouped-daily rows; bars before a split are rebased by the split factor (Polygon's split reference where the bars print it, the justhodl-corporate-actions record, or inferred from a volume-confirmed price jump - a fund's fresh split from the split day alone)"},
        "universe": {"n": len(u), "n_rows": len(rows), "n_ranked": boards["n_ranked"], "scopes": {s: sum(1 for v in u.values() if s in v["scopes"]) for s in ("desk", "etf-desk", "sp500", "13f")},
                     "unbanked": unbanked, "skipped_for_time": skipped, "sp500_rows": len(sp500), "etf_desk_rows": len(etf_desk), "f13_rows": len(f13), "max": MAX_UNIVERSE},
        "sleeves": {sl: [{"ticker": t, "name": n} for t, n in items] for sl, items in SLEEVES.items()},
        "classes": {"order": CLASS_ORDER, "labels": CLASS_LABEL, "counts": {c: sum(1 for r in rows if r.get("asset_class") == c) for c in CLASS_ORDER},
                    "ranked": {c: sum(1 for r in rows if r.get("asset_class") == c and r.get("strength") is not None) for c in CLASS_ORDER}},
        "weights": dict(WEIGHTS), "z_stats": stats, "thesis": thesis,
        "rows": rows, "boards": boards, "flows": flows_summary, "f13": f13_summary, "sources": sources, "errors": errors[:50], "n_errors": len(errors),
        "definitions": {
            "strength": "universe percentile (0-100) of the weighted cross-sectional z-score of excess return vs SPY on 1d / 5d / 21d / 63d / 126d (10 / 20 / 30 / 25 / 15)",
            "composite_pp": "the same weights on raw excess returns, in percentage points",
            "rs_trend_63": "annualized slope (% per year) of the log RS line (close / SPY) over 63 sessions",
            "rs_consistency_63": "share of the last 63 sessions whose rolling 21-session excess return vs SPY was positive",
            "ir_63": "63-session excess log return over its tracking volatility (information ratio, per quarter)",
            "rs_vs_52w": "RS line vs its 252-session mean, % (Mansfield relative strength)",
            "coil": "longest trailing run of closes inside 6 / 10 / 15% of the last close; score = length (35) + tightness (30) + Bollinger-width squeeze (10) + volume dry-up (8) + accumulation inside the base: CMF and up/down volume (12) + RS holding (5)",
            "tiers": "VERY TIGHT: closes inside 6% for >= 40 sessions; TIGHT: inside 10% for >= 40; LONG BASE: inside 15% for >= 120; FORMING: inside 10% for >= 20 - and the base must be a contraction: at most 60% of the instrument's own 252-session close range (a T-bill fund that never moves is not a coil)",
            "flow": "a configured fund's own latest 1 / 5 / 21 reporting-observation windows from the native ETF desk (USD, % of reported assets) while its source is current; aligned = the SPY-grid windows matched",
            "f13": "the 13F cohort's read of the ticker across two dated disclosures: holders, bull / bear manager votes, net dollars at reported prices. Newly disclosed is not bought; absent is not sold.",
            "posture": "day posture from close-to-close moves; the page overlays the live quote",
            "pinned": "a stock whose 14-session ATR is <= 0.6% of price inside a base of <= 3.5% trades like a pending deal (merger arbitrage), not an accumulation: flagged PINNED and kept off the coil board",
            "splits": "bank bars are unadjusted; bars before a recorded split (corporate-actions) or an inferred one (close ratio >= 1.8 or <= 0.56 with volume moving the opposite way, 5 sessions each side) are rebased by the split factor. An inferred split must also open at the new price (the gap from the prior close carries at least half of the session's move); a fall or a spike that built inside the session is kept as the move it was and listed under splits.refused",
            "asset_class": "stock; equity_etf (broad / sector / factor); country; bond (treasury / aggregate / IG corporate / mortgage / TIPS / international / EM debt / muni); high_yield (corporate / fallen angels / loans / muni / EM); cash (T-bills); gold; silver; metals (platinum / palladium / copper / base metals / miners); commodity (energy / broad / agriculture); currency; crypto; volatility; leveraged (labelled, outside the ranks)",
            "strength_in_class": "the row's percentile inside its own asset class (classes with at least 5 ranked members)",
            "capture": "over the trailing 21, 63 and 126 sessions: mean excess vs SPY on SPY's down days (down_excess_pp) and on its up days (up_excess_pp), the capture ratios, how often the name held up on dump days (SPY <= -1%) and beat SPY on rally days (SPY >= +1%), the mean excess on those dump days / rally days; asym_pp = down_excess + up_excess; both_pp = the weaker side, min(down_excess, up_excess) - 'dumps less than the S&P 500 AND rallies more than it'; bigday_pp (126 sessions) = min(dump-day excess, rally-day excess) with at least 3 of each; asym_rank = the universe percentile of both_pp over 63 sessions",
            "industry_read": "the stock's industry (FMP) seen two ways: its ranked members in this universe (n, percentile of the median strength among industries with >= 3 members, median asym_pp, share ahead of SPY on the month) and the leaders desk's industry table (every FMP industry's five largest vs the S&P 500: strength percentile, excess 1M / 3M); confirmed = the industry sits at or above the 70th percentile by either read - 'entire industry seeing strength is even better'",
            "thesis": "walk-forward over the last 21 / 63 / 252 sessions (the year is the reference): for each session the universe is re-ranked from the closes through the session BEFORE by three definitions of strong - the momentum rank (the live desk's horizons, weights, z-scores, percentile -> decile), the both-sides rank (trailing-%d-session weaker side of down-day excess / up-day excess) and the big-days rank (trailing-126-session weaker side of dump-day excess / rally-day excess) - and every name's move on the session itself is measured against SPY. dump day = SPY at or under %.1f%%, rally day = SPY at or above %+.1f%%; held up = flat (within %.2f%%), up, or down less than SPY; hit = beat SPY; both_sides = the top tenth ran ahead of SPY on the window's dump days AND its rally days; industry-confirmed = the momentum top tenth whose industry (its ranked members here) sat in the top 30%% that session. The block is the engine testing its own thesis on real sessions; it is not a forecast." % (ASYM_N, DUMP_PCT, RALLY_PCT, FLAT_PCT),
        },
        "note": "Relative strength is a price fact, not a forecast. Fund flows are reported creation / redemption observations; 13F stances count managers. No trade, call or sizing is implied.",
        "run_seconds": round(time.time() - started, 1),
    }
    return out


def put_json(s3, key, doc, cache="max-age=300"):
    body = json.dumps(doc, separators=(",", ":"), default=str).encode("utf-8")
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=body, ContentType="application/json", CacheControl=cache)
    return len(body)


def wide_pass(s3, now, as_of, remaining_s, log=print):
    """1.1.0 - the whole-market table (wide.py) -> data/strength-wide.json, written after the desk's own artifact.
    Guarded twice: the module is imported here, so a fault in it can never cost the desk its artifact, and whatever it
    raises is reported, not re-raised - the previous whole-market table stands. Returns a short note for the log."""
    try:
        import wide
        if not as_of:
            raise RuntimeError("the desk has no session to stand on")
        doc = wide.build(s3, now, as_of, VERSION, {"flat_pct": FLAT_PCT, "dump_pct": DUMP_PCT, "rally_pct": RALLY_PCT, "weights": dict(WEIGHTS)},
                         classify=asset_class_of, class_labels=CLASS_LABEL, log=log, remaining_s=remaining_s)
        n = put_json(s3, WIDE_KEY, doc)
        try:
            body = gzip.compress(json.dumps(doc, separators=(",", ":"), default=str).encode("utf-8"))
            s3.put_object(Bucket=S3_BUCKET, Key=HISTORY_PREFIX + str(as_of) + ".wide.json.gz", Body=body, ContentType="application/json", ContentEncoding="gzip", CacheControl="max-age=31536000")
        except Exception as exc:  # noqa: BLE001
            log("strength-wide: history snapshot failed: %s: %s" % (type(exc).__name__, str(exc)[:120]))
        g = ((doc.get("last_session") or {}).get("groups") or {}).get("stocks_1b") or {}
        return {"key": WIDE_KEY, "bytes": n, "rows": len(doc["rows"]), "as_of": doc["as_of"], "seconds": doc["run_seconds"], "errors": doc["n_errors"],
                "spy_ret": (doc.get("last_session") or {}).get("spy_ret"), "held_up_1b_pct": g.get("held_pct")}
    except Exception as exc:  # noqa: BLE001
        log("strength-wide: NOT published, the previous table stands - %s: %s" % (type(exc).__name__, str(exc)[:300]))
        return {"key": WIDE_KEY, "error": "%s: %s" % (type(exc).__name__, str(exc)[:300])}


def lambda_handler(event, context):
    chain_guard.begin(event, context)   # trigger cap: a root run (the schedule) or whatever chain started it
    now = datetime.now(timezone.utc)
    s3 = _s3()
    try:
        remaining = context.get_remaining_time_in_millis() / 1000.0
    except Exception:  # noqa: BLE001
        remaining = 300.0
    ev = event if isinstance(event, dict) else {}
    if ev.get("wide_only"):
        # the whole-market table alone, on the session the published desk stands on (an off-schedule refresh)
        cur, _, err = optional(s3, OUT_KEY)
        w = wide_pass(s3, now, (cur or {}).get("as_of"), remaining) if cur else {"key": WIDE_KEY, "error": "the desk artifact is not readable: %s" % err}
        print("strength: wide only -> %s" % json.dumps(w))
        return {"statusCode": 200, "wide": w}
    out = build(s3, now, remaining_s=min(remaining, DESK_BUDGET_S))
    trig = ev.get("trigger")
    out["trigger"] = {"kind": trig or "scheduled"}
    n = put_json(s3, OUT_KEY, out)
    try:
        if out.get("as_of"):
            hk = HISTORY_PREFIX + str(out["as_of"]) + ".json.gz"
            body = gzip.compress(json.dumps(out, separators=(",", ":"), default=str).encode("utf-8"))
            s3.put_object(Bucket=S3_BUCKET, Key=hk, Body=body, ContentType="application/json", ContentEncoding="gzip", CacheControl="max-age=31536000")
            print("strength: history %s (%d bytes gz)" % (hk, len(body)))
    except Exception as exc:  # noqa: BLE001
        print("strength: history snapshot failed: %s: %s" % (type(exc).__name__, str(exc)[:120]))
    b = out["boards"]
    th = out.get("thesis") or {}
    ls = th.get("last_session") or {}
    lt = (((ls.get("strength") or {}).get("stocks") or {}).get("top")) or {}
    w63 = (th.get("windows") or {}).get("63") or {}
    print("strength: %d rows (%d ranked), as of %s, leaders %s, coil %s, flows current %d/%d, 13f %d, classes %s, industries %s, thesis last %s spy %s momentum-top-tenth held %s%% excess %s pp (63-session dump days %s, rally days %s), %d bytes, %.1fs, errors %d" % (
        len(out["rows"]), b["n_ranked"], out["as_of"], [x["ticker"] for x in b["leaders"][:5]], [x["ticker"] for x in b["coil"][:5]],
        out["flows"]["n_universe_current"], out["flows"]["n_in_universe"], out["f13"]["n_in_universe"], json.dumps((out.get("classes") or {}).get("ranked")), (b.get("industries") or {}).get("n"),
        ls.get("date"), ls.get("spy_ret_pct"), lt.get("held_up_pct"), lt.get("mean_excess_pp"), w63.get("n_dump_days"), w63.get("n_rally_days"), n, out["run_seconds"], out["n_errors"]))
    # 1.1.0: the whole market, after the desk's artifact is safely written
    if ev.get("wide") is False:
        w = {"key": WIDE_KEY, "skipped": "the event asked for the desk alone"}
    else:
        try:
            left = context.get_remaining_time_in_millis() / 1000.0
        except Exception:  # noqa: BLE001
            left = max(0.0, remaining - (time.time() - now.timestamp()))
        w = wide_pass(s3, now, out.get("as_of"), left)
    print("strength: wide -> %s" % json.dumps(w))
    return {"statusCode": 200, "key": OUT_KEY, "bytes": n, "rows": len(out["rows"]), "ranked": b["n_ranked"], "as_of": out["as_of"], "run_seconds": out["run_seconds"], "errors": out["n_errors"], "wide": w}

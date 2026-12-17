"""What the risk engine covers: the crises it replays, the shocks it applies and the symbols it always keeps.

Pure data, no input or output. S&P 500 members and the largest funds are picked again every run from the site's own
documents (data/market-map.json, data/etf-universe/funds.json); the lists here are the fixed part."""

CAL_FROM = "1995-12-29"   # the calendar's first day, so the first daily return is the first session of 1996
BENCH = "SPY"             # the S&P 500 as an investor holds it (dividends reinvested)
N_ETFS = 120              # the largest plain funds by assets, on top of the fixed list
ADV_DAYS = 20             # average dollar volume over the last 20 sessions
FACTOR_WEEKS = 156        # factor sensitivities over the last three years of weekly moves
PROXY_DAYS = 756          # a symbol's first three years of real days teach its stand-in for the days before it traded
PROXY_MIN = 250           # fewer real days than this and no stand-in is made
PROXY_R2 = 0.15           # a stand-in that explains less than this share of the real moves is not used
SCALE = 100000            # returns are stored as whole numbers of a thousandth of a percent (0.00001)

# Crises replayed, close to close. "core" marks the three Khalid named (2008, 2020, 2022): day-by-day path charts.
CRISES = [
    {"id": "asia97", "name": "Asian crisis", "from": "1997-10-07", "to": "1997-10-27"},
    {"id": "ltcm98", "name": "Russia default and LTCM", "from": "1998-07-17", "to": "1998-10-08"},
    {"id": "dotcom", "name": "Dot-com bust", "from": "2000-03-24", "to": "2002-10-09"},
    {"id": "sep11", "name": "September 11 attacks", "from": "2001-09-10", "to": "2001-09-21"},
    {"id": "gfc08", "name": "2008 financial crisis", "from": "2007-10-09", "to": "2009-03-09", "core": True},
    {"id": "lehman", "name": "Lehman collapse", "from": "2008-09-12", "to": "2008-11-20"},
    {"id": "euro10", "name": "Flash crash and euro debt", "from": "2010-04-23", "to": "2010-07-02"},
    {"id": "usdg11", "name": "US downgrade and euro crisis", "from": "2011-07-22", "to": "2011-10-03"},
    {"id": "china15", "name": "China devaluation", "from": "2015-08-17", "to": "2015-08-25"},
    {"id": "oil16", "name": "Oil crash", "from": "2015-11-03", "to": "2016-02-11"},
    {"id": "volm18", "name": "February 2018 volatility shock", "from": "2018-01-26", "to": "2018-02-08"},
    {"id": "q4_18", "name": "Fed tightening, late 2018", "from": "2018-09-20", "to": "2018-12-24"},
    {"id": "covid20", "name": "2020 Covid crash", "from": "2020-02-19", "to": "2020-03-23", "core": True},
    {"id": "rates22", "name": "2022 inflation and rate shock", "from": "2022-01-03", "to": "2022-10-12", "core": True},
    {"id": "svb23", "name": "2023 regional bank failures", "from": "2023-03-08", "to": "2023-03-17"},
    {"id": "carry24", "name": "2024 yen carry unwind", "from": "2024-07-16", "to": "2024-08-05"},
    {"id": "tariff25", "name": "2025 tariff shock", "from": "2025-02-19", "to": "2025-04-08"},
]

# Basel-style stressed window: the twelve months the 2008 crisis hit hardest.
STRESS = {"from": "2008-09-01", "to": "2009-08-31", "name": "September 2008 to August 2009"}

# Factors behind the shock scenarios, measured on weekly moves over the last three years.
# kind "ret": the factor's percent change; kind "chg": its change in its own units (percentage points, VIX points).
FACTORS = [
    {"id": "spx", "name": "S&P 500", "src": "bank", "sym": "SPY", "kind": "ret"},
    {"id": "ndx", "name": "Nasdaq 100", "src": "bank", "sym": "QQQ", "kind": "ret"},
    {"id": "rates", "name": "10-year Treasury yield", "src": "fred", "sym": "DGS10", "kind": "chg"},
    {"id": "credit", "name": "High yield spread", "src": "fred", "sym": "BAMLH0A0HYM2", "kind": "chg"},
    {"id": "dollar", "name": "Dollar (broad index)", "src": "fred", "sym": "DTWEXBGS", "kind": "ret"},
    {"id": "oil", "name": "Crude oil (WTI)", "src": "fred", "sym": "DCOILWTICO", "kind": "ret"},
    {"id": "gold", "name": "Gold", "src": "bank", "sym": "GLD", "kind": "ret"},
    {"id": "vix", "name": "VIX", "src": "fred", "sym": "VIXCLS", "kind": "chg"},
]
SCENARIOS = [
    {"id": "spx10", "f": "spx", "shock": -0.10, "name": "S&P 500 falls 10%"},
    {"id": "spx20", "f": "spx", "shock": -0.20, "name": "S&P 500 falls 20%"},
    {"id": "ndx15", "f": "ndx", "shock": -0.15, "name": "Nasdaq 100 falls 15%"},
    {"id": "ratesup", "f": "rates", "shock": 1.0, "name": "10-year yield up 1 point"},
    {"id": "ratesdn", "f": "rates", "shock": -1.0, "name": "10-year yield down 1 point"},
    {"id": "credit", "f": "credit", "shock": 2.0, "name": "High yield spread widens 2 points"},
    {"id": "dollar", "f": "dollar", "shock": 0.05, "name": "Dollar up 5%"},
    {"id": "oil", "f": "oil", "shock": -0.30, "name": "Oil falls 30%"},
    {"id": "gold", "f": "gold", "shock": -0.10, "name": "Gold falls 10%"},
    {"id": "vix", "f": "vix", "shock": 15.0, "name": "VIX jumps 15 points"},
]

# Each sector's own fund, used with the market for a stock's stand-in before it traded.
SECTOR_ETF = {
    "Information Technology": "XLK", "Technology": "XLK", "Financials": "XLF", "Financial Services": "XLF",
    "Health Care": "XLV", "Healthcare": "XLV", "Consumer Discretionary": "XLY", "Consumer Cyclical": "XLY",
    "Communication Services": "XLC", "Industrials": "XLI", "Consumer Staples": "XLP", "Consumer Defensive": "XLP",
    "Energy": "XLE", "Utilities": "XLU", "Real Estate": "XLRE", "Materials": "XLB", "Basic Materials": "XLB",
}
SECTOR_NAME = {"Technology": "Information Technology", "Financial Services": "Financials", "Healthcare": "Health Care",
               "Consumer Cyclical": "Consumer Discretionary", "Consumer Defensive": "Consumer Staples",
               "Basic Materials": "Materials"}
DUAL_DROP = {"GOOG", "FOX", "NWS"}

# Always on the shelf: the market, sectors, bonds, metals, the world and coins.
FIXED = [
    ("SPY", "S&P 500 (SPDR fund)", "fund"), ("QQQ", "Nasdaq 100 (Invesco fund)", "fund"),
    ("DIA", "Dow Jones Industrials fund", "fund"), ("IWM", "Russell 2000 small caps fund", "fund"),
    ("MDY", "S&P mid caps fund", "fund"), ("RSP", "S&P 500 equal weight fund", "fund"),
    ("XLK", "Technology sector fund", "fund"), ("XLF", "Financials sector fund", "fund"),
    ("XLV", "Health care sector fund", "fund"), ("XLY", "Consumer discretionary sector fund", "fund"),
    ("XLC", "Communication services sector fund", "fund"), ("XLI", "Industrials sector fund", "fund"),
    ("XLP", "Consumer staples sector fund", "fund"), ("XLE", "Energy sector fund", "fund"),
    ("XLU", "Utilities sector fund", "fund"), ("XLRE", "Real estate sector fund", "fund"),
    ("XLB", "Materials sector fund", "fund"), ("SMH", "Semiconductors fund", "fund"), ("KRE", "Regional banks fund", "fund"),
    ("TLT", "20+ year Treasuries fund", "fund"), ("IEF", "7-10 year Treasuries fund", "fund"),
    ("SHY", "1-3 year Treasuries fund", "fund"), ("BIL", "1-3 month Treasury bills fund", "fund"),
    ("AGG", "US bond market fund", "fund"), ("BND", "Total bond market fund", "fund"),
    ("TIP", "Inflation-protected Treasuries fund", "fund"), ("LQD", "Investment grade corporate bonds fund", "fund"),
    ("HYG", "High yield bonds fund", "fund"), ("EMB", "Emerging market bonds fund", "fund"),
    ("GLD", "Gold fund", "fund"), ("SLV", "Silver fund", "fund"), ("USO", "Crude oil fund", "fund"),
    ("DBC", "Commodities fund", "fund"), ("UUP", "US dollar fund", "fund"), ("VNQ", "US real estate fund", "fund"),
    ("EFA", "Developed markets outside the US fund", "fund"), ("EEM", "Emerging markets fund", "fund"),
    ("EWJ", "Japan fund", "fund"), ("FXI", "China large caps fund", "fund"), ("VT", "World stocks fund", "fund"),
    ("IBIT", "Bitcoin fund (iShares)", "fund"),
    ("BTCUSD", "Bitcoin", "coin"), ("ETHUSD", "Ether", "coin"), ("SOLUSD", "Solana", "coin"),
]

# Reference portfolios the page measures beside the reader's own (S&P 500 first).
REFERENCE = [
    {"id": "spx", "name": "S&P 500", "h": [["SPY", 1.0]]},
    {"id": "sixty40", "name": "60 / 40 stocks and Treasuries", "h": [["SPY", 0.6], ["IEF", 0.4]]},
    {"id": "nasdaq", "name": "Nasdaq 100", "h": [["QQQ", 1.0]]},
    {"id": "allw", "name": "All-weather style", "h": [["SPY", 0.3], ["TLT", 0.4], ["IEF", 0.15], ["GLD", 0.075], ["DBC", 0.075]]},
]

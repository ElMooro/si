"""What the risk versus reward meter covers and the plans it tests. Pure data, no input or output.

The symbols come every run from the portfolio risk engine's list (data/risk-engine.json: the S&P 500 fund first, the
market, sector, bond, metal and world funds, coins, every S&P 500 member and the largest plain funds) plus every pick the
site's pickers publish; this file holds the fixed part."""

BENCH = "SPY"              # the S&P 500 as an investor holds it (dividends reinvested)
SINCE = "1995-12-29"       # history used from the last close of 1995, so the record starts with 1996
RF_SERIES = "DTB3"         # 3-month Treasury bill rate (FRED), the cash return Sharpe and Sortino are measured over

# Holding periods, in months of trading days (21 on markets that close at weekends, about 30 for coins).
MONTHS = (1, 3, 6, 12)
HEAD_MONTHS = 3            # the meter's headline horizon: three months

# Plans tested on every symbol's own history. "vol": stop and target in moves of the symbol's own recent volatility
# over the holding period (63 days of history before each entry, nothing after it); "pct": fixed percent distances.
PLANS = [
    {"id": "v12", "name": "Stop 1 vol move down, target 2 up, 3 months", "mode": "vol", "a": 1.0, "b": 2.0, "m": 3},
    {"id": "v13", "name": "Stop 1 vol move down, target 3 up, 6 months", "mode": "vol", "a": 1.0, "b": 3.0, "m": 6},
    {"id": "p1020", "name": "Stop 10% down, target 20% up, 6 months", "mode": "pct", "a": 0.10, "b": 0.20, "m": 6},
]
HEAD_PLAN = "v12"

MC_PATHS = 2000            # Monte Carlo paths per symbol in the daily run (the page runs 10,000 for one symbol)
MC_PATHS_KEY = 4000        # for the key markets below
CAL_PATHS = 600            # paths per past quarter in the honesty check
CAL_MONTHS = 3
CAL_SINCE = "2001-01-01"
CAL_EVERY_DAYS = 7         # the honesty check is redone once a week

# Key markets: shown first after the S&P 500 and used for the honesty check of the Monte Carlo bands.
KEY = ["SPY", "QQQ", "IWM", "DIA", "RSP", "TLT", "IEF", "HYG", "LQD", "GLD", "SLV", "USO", "EFA", "EEM", "VNQ",
       "BTCUSD", "ETHUSD"]
# While the portfolio risk engine's list is not readable (its first run still to come), the meter covers the key markets,
# these funds and today's S&P 500 members (FMP's list), with prices from its own bank.
FALLBACK_FUNDS = ["VOO", "IVV", "VTI", "XLK", "XLF", "XLV", "XLE", "XLI", "XLY", "XLP", "XLU", "XLB", "XLRE", "XLC",
                  "SMH", "SOXX", "XBI", "KRE", "ITB", "GDX", "VEA", "VWO", "EWJ", "FXI", "INDA", "EWZ", "SHY", "TIP",
                  "AGG", "BND", "JNK", "EMB", "SCHD", "VIG", "MTUM", "USMV", "QUAL", "VLUE", "IBIT", "DBC", "CPER", "UNG"]

CAL_KEY = ["SPY", "QQQ", "IWM", "TLT", "GLD", "HYG", "EEM", "BTCUSD"]

# Where the site's pickers publish their picks. Each is read when it exists; rows are matched loosely (see rr_build.
# pick_rows) so a picker can add fields without breaking the meter. A missing file is skipped quietly; the first file
# found for a source is the one used (later keys are fallbacks).
PICK_SOURCES = [
    {"id": "asset-picker", "name": "Asset picker", "keys": ["data/asset-picker/ideas.json", "data/asset-picker.json"],
     "lists": ["ideas"]},   # ideas is its one list across every class; the same names repeat in its other lists
    {"id": "opportunity-finder", "name": "Opportunity finder",
     "keys": ["data/opportunity-finder/signals.json", "data/opportunity-finder.json"]},
    {"id": "portfolio-builder", "name": "Portfolio builder", "keys": ["data/portfolio-builder.json"]},
    {"id": "sell-strategies", "name": "Sell strategies", "keys": ["data/sell-strategies.json", "data/exit-plans.json"]},
]
MAX_PICKS = 400

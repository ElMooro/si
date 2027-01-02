"""What the portfolio builder holds, how far back each piece reaches, and the limits it keeps by default.

Funds come from Financial Modeling Prep's dividend-adjusted daily closes (month ends taken). Before a fund listed,
a few are built from public indexes on FRED so the record starts in 1996; every built stretch is named on the page.
"""

START = "1995-12"          # first month-end close; first monthly return is January 1996
MIN_MONTHS = 34            # a fund joins the optimizer once it has about three years of monthly returns
WINDOW = 60                # covariance and betas use the last five years
DELTA = 2.5                # risk aversion of the average investor (Black-Litterman equilibrium)
TAU = 0.05                 # uncertainty of the equilibrium returns
COST_FUND = 0.0010         # one way trading cost for funds (spread + slippage at retail size)
COST_COIN = 0.0025         # one way trading cost for coins
HEDGE_FEE = 0.0089 / 12
KAPPA = 0.4                # pull towards the weights already held (cuts trading on small input changes)    # monthly fee of a 1x inverse S&P 500 fund (SH)

# class order is the order of every table: stocks first (S&P 500 first inside it)
CLASSES = [
    ("stocks", "Stocks"),
    ("bonds", "Bonds"),
    ("credit", "Corporate credit"),
    ("real", "Gold and commodities"),
    ("crypto", "Crypto"),
    ("cash", "Cash"),
]

# id, name, class, equilibrium weight, cap, how history before listing is built (None = starts at listing)
ASSETS = [
    {"s": "SPY", "n": "S&P 500", "c": "stocks", "eq": 0.30, "cap": 0.50, "pre": None},
    {"s": "QQQ", "n": "Nasdaq 100", "c": "stocks", "eq": 0.00, "cap": 0.30, "pre": None},
    {"s": "IWM", "n": "US small caps (Russell 2000)", "c": "stocks", "eq": 0.03, "cap": 0.30, "pre": None},
    {"s": "EFA", "n": "Developed markets outside the US", "c": "stocks", "eq": 0.15, "cap": 0.30, "pre": None},
    {"s": "EEM", "n": "Emerging markets", "c": "stocks", "eq": 0.06, "cap": 0.30, "pre": None},
    {"s": "VNQ", "n": "US real estate (REITs)", "c": "stocks", "eq": 0.02, "cap": 0.20, "pre": None},
    {"s": "IEF", "n": "Treasuries 7-10 years", "c": "bonds", "eq": 0.12, "cap": 0.50,
     "pre": {"kind": "treasury", "fred": ["DGS7", "DGS10"], "years": 8.5, "fee": 0.0015}},
    {"s": "TLT", "n": "Treasuries 20+ years", "c": "bonds", "eq": 0.06, "cap": 0.30,
     "pre": {"kind": "treasury", "fred": ["DGS20"], "years": 20.0, "fee": 0.0015}},
    {"s": "TIP", "n": "Inflation-protected Treasuries", "c": "bonds", "eq": 0.03, "cap": 0.30, "pre": None},
    {"s": "LQD", "n": "Investment grade corporate bonds", "c": "credit", "eq": 0.10, "cap": 0.30,
     "pre": {"kind": "index", "fred": ["BAMLCC0A0CMTRIV"], "fee": 0.0015}},
    {"s": "HYG", "n": "High yield corporate bonds", "c": "credit", "eq": 0.03, "cap": 0.20,
     "pre": {"kind": "index", "fred": ["BAMLHYH0A0HYM2TRIV"], "fee": 0.0049}},
    {"s": "GLD", "n": "Gold", "c": "real", "eq": 0.03, "cap": 0.20,
     "pre": {"kind": "fmp", "sym": "GCUSD", "fee": 0.0040}},
    {"s": "DBC", "n": "Commodities basket", "c": "real", "eq": 0.01, "cap": 0.15, "pre": None},
    {"s": "BTCUSD", "n": "Bitcoin", "c": "crypto", "eq": 0.01, "cap": 0.05, "pre": None},
    {"s": "CASH", "n": "Cash (3-month Treasury bills)", "c": "cash", "eq": 0.05, "cap": 1.00,
     "pre": {"kind": "bill", "fred": ["DTB3"]}},
]

SYMS = [a["s"] for a in ASSETS]
BY = {a["s"]: a for a in ASSETS}

# group limits (low, high) on top of each holding's own cap
GROUPS = [
    {"id": "stocks", "n": "Stocks", "c": ["stocks"], "lo": 0.0, "hi": 0.85},
    {"id": "real", "n": "Gold and commodities", "c": ["real"], "lo": 0.0, "hi": 0.20},
    {"id": "crypto", "n": "Crypto", "c": ["crypto"], "lo": 0.0, "hi": 0.05},
    {"id": "cash", "n": "Cash", "c": ["cash"], "lo": 0.0, "hi": 0.30},
]
BETA_CAP = 1.0             # portfolio beta to the S&P 500 at most 1.0

# three risk levels: yearly volatility the optimizer aims at
LEVELS = [
    {"id": "cautious", "n": "Cautious", "vol": 0.06},
    {"id": "balanced", "n": "Balanced", "vol": 0.10},
    {"id": "growth", "n": "Growth", "vol": 0.14},
]

# methods shown side by side; S&P 500 and 60/40 are the yardsticks and always come first
METHODS = [
    {"id": "spx", "n": "S&P 500", "bench": True},
    {"id": "sixty40", "n": "60/40 (S&P 500 + Treasuries 7-10y)", "bench": True},
    {"id": "bl_balanced", "n": "Black-Litterman, balanced"},
    {"id": "bl_growth", "n": "Black-Litterman, growth"},
    {"id": "bl_cautious", "n": "Black-Litterman, cautious"},
    {"id": "bl_hedged", "n": "Black-Litterman growth + index hedge"},
    {"id": "bl_score", "n": "Black-Litterman, balanced, views from the combined score"},
    {"id": "erc", "n": "Risk parity (equal risk from each fund)"},
    {"id": "hrp", "n": "Hierarchical risk parity"},
    {"id": "invvol", "n": "Inverse volatility"},
    {"id": "equal", "n": "Equal weight"},
    {"id": "equilibrium", "n": "Market weights (no views)"},
]

# rebalancing rules compared on the balanced portfolio
REBAL = [
    {"id": "monthly", "n": "Every month"},
    {"id": "quarterly", "n": "Every quarter"},
    {"id": "yearly", "n": "Once a year"},
    {"id": "band5", "n": "Drift band 5 pts or 25%"},
    {"id": "band10", "n": "Drift band 10 pts or 35%"},
]

# factors whose month changes explain the funds (betas for the page's exposure table)
FACTORS = [
    {"id": "spx", "n": "S&P 500", "src": "fund", "sym": "SPY", "kind": "ret"},
    {"id": "rates", "n": "10-year yield (per 1 pt)", "src": "fred", "sym": "DGS10", "kind": "chg"},
    {"id": "credit", "n": "High yield spread (per 1 pt)", "src": "fred", "sym": "BAMLH0A0HYM2", "kind": "chg"},
    {"id": "dollar", "n": "Dollar index", "src": "fred", "sym": "DTWEXBGS", "kind": "ret"},
    {"id": "oil", "n": "Oil", "src": "fred", "sym": "DCOILWTICO", "kind": "ret"},
    {"id": "gold", "n": "Gold", "src": "fund", "sym": "GLD", "kind": "ret"},
]

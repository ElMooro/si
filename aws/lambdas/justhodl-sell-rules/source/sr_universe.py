"""What the sell rules are tested on, and the research list. Constants only."""

START = "1996-01-01"        # first buy month end tested
FETCH_FROM = "1990-01-01"   # history fetched so every series has its 200-day average and a year of volatility by 1996
SPLIT_YEAR = 2011           # halves: buys from 1996 to 2010, and from 2011 on

CLASSES = [
    ("stock", "S&P 500 stocks"),
    ("fund", "Stock funds"),
    ("index", "Stock indexes"),
    ("bond", "Bonds"),
    ("commodity", "Commodities"),
    ("currency", "Currencies"),
    ("crypto", "Crypto"),
]
CLASS_NAME = dict(CLASSES)
SETS = [("picks", "Picks (the strongest at the time)"), ("all", "Every buy")]

# Stock funds: the market, size, sectors, industries, styles and the world.
FUNDS = ["SPY", "QQQ", "DIA", "IWM", "MDY", "RSP", "XLK", "XLF", "XLV", "XLE", "XLI", "XLY", "XLP", "XLU", "XLB",
         "XLRE", "XLC", "SMH", "KRE", "IBB", "XBI", "ITB", "XHB", "XRT", "XME", "GDX", "VNQ", "EFA", "EEM", "EWJ", "EWG",
         "EWU", "EWZ", "EWC", "EWA", "EWH", "EWT", "EWY", "INDA", "FXI", "VT", "MTUM", "USMV"]
INDEXES = ["^GSPC", "^NDX", "^RUT", "^DJI"]
BONDS = ["TLT", "IEF", "SHY", "AGG", "LQD", "HYG", "JNK", "TIP", "EMB", "MUB", "BIL"]
SYNTH_BOND = "UST10Y"       # a ten-year Treasury held at constant maturity, total return from FRED DGS10 since 1990
COMMODITIES = ["GLD", "SLV", "USO", "DBC", "DBA", "UNG", "PPLT", "CPER"]
CURRENCIES = ["UUP", "FXE", "FXY", "FXB", "FXA", "FXF", "EURUSD", "USDJPY", "GBPUSD", "AUDUSD", "USDCAD", "USDCHF"]
CRYPTO = ["BTCUSD", "ETHUSD", "SOLUSD", "XRPUSD"]

FIXED = ([(t, "fund") for t in FUNDS] + [(t, "index") for t in INDEXES] + [(t, "bond") for t in BONDS]
         + [(SYNTH_BOND, "bond")] + [(t, "commodity") for t in COMMODITIES] + [(t, "currency") for t in CURRENCIES]
         + [(t, "crypto") for t in CRYPTO])
NAMES = {
    "^GSPC": "S&P 500 index (price)", "^NDX": "Nasdaq 100 index (price)", "^RUT": "Russell 2000 index (price)",
    "^DJI": "Dow Jones Industrial Average (price)", SYNTH_BOND: "10-year Treasury, constant maturity (total return)",
    "EURUSD": "Euro in dollars", "USDJPY": "Dollar in yen", "GBPUSD": "Pound in dollars", "AUDUSD": "Australian dollar in dollars",
    "USDCAD": "Dollar in Canadian dollars", "USDCHF": "Dollar in Swiss francs", "BTCUSD": "Bitcoin", "ETHUSD": "Ether",
    "SOLUSD": "Solana", "XRPUSD": "XRP",
}

# Documents of the buy side whose symbols also get a sell signal (read tolerantly: any list of rows with a ticker).
# Shortest and most acted-on lists first, so a long one can never push them out.
PICK_DOCS = ["data/best-trades.json", "data/regime-board/picks.json", "data/portfolio-builder.json",
             "data/opportunity-finder/signals.json", "data/risk-reward/picks.json", "data/asset-picker/ideas.json"]
MAX_EXTRA = 500

# How institutions decide when to sell. tested: the rule ids that stand for it here; empty when it is not testable
# since 1996 with the data in the system (said so on the page).
RESEARCH = [
    {"what": "Loss limits on a position", "who": "Hedge funds, prop desks, O'Neil-style growth investors",
     "tested": ["stop8", "stop15"],
     "note": "Kaminski and Lo (2014) find stops help when returns trend and cost money when they mean-revert."},
    {"what": "Trailing and volatility-scaled stops", "who": "Trend-following funds (CTAs)",
     "tested": ["trail20", "chand3"],
     "note": "Stops set in multiples of recent daily movement, so quiet and wild assets are treated alike."},
    {"what": "Trend breaks", "who": "Tactical allocators, trend followers",
     "tested": ["ma50", "ma200", "sma10m", "death"],
     "note": "Faber (2007): a month-end close under the 10-month average cut drawdowns roughly in half since 1900."},
    {"what": "Absolute momentum", "who": "Managed futures, risk-parity overlays",
     "tested": ["tsmom"],
     "note": "Moskowitz, Ooi and Pedersen (2012): a negative 12-month return against cash predicts more weakness."},
    {"what": "Relative strength rotation", "who": "Long-only funds, sector rotators",
     "tested": ["rs3m"],
     "note": "Sell what trails the market to fund what leads it (Jegadeesh and Titman, 1993)."},
    {"what": "Volatility targeting", "who": "Risk-parity and volatility-control funds",
     "tested": ["volshock"],
     "note": "Moreira and Muir (2017): cutting exposure when volatility jumps improved returns for the risk taken."},
    {"what": "Distribution (big sellers leaving)", "who": "Institutional traders reading volume, Wyckoff",
     "tested": ["dist"],
     "note": "Several down days on rising volume read as large holders selling into the market."},
    {"what": "Profit targets and climax tops", "who": "Fundamental funds with price targets, growth traders",
     "tested": ["tp25", "tp25trail", "ext50"],
     "note": "Selling into strength locks gains but gives up the largest winners: the test shows the cost."},
    {"what": "Time stops (dead money)", "who": "Hedge funds and CTAs",
     "tested": ["time3m"],
     "note": "A position that has not worked in three months frees capital for one that does."},
    {"what": "Market regime (gross de-risking)", "who": "Multi-strategy funds, risk committees",
     "tested": ["regime"],
     "note": "Cut everything when the market itself breaks trend."},
    {"what": "Combined exits", "who": "How most funds actually run it",
     "tested": ["stack_trend", "stack_full"],
     "note": "A price stop, a trend filter, a time stop and a relative-strength check, whichever comes first."},
    {"what": "Thesis broken: earnings and guidance", "who": "Fundamental long-short funds",
     "tested": [],
     "note": "Not tested here: earnings history as first filed is only banked from 2009. To add once that bank is wired."},
    {"what": "Valuation reached", "who": "Value funds",
     "tested": [],
     "note": "Not tested here: point-in-time valuations since 1996 are not in the system for every member."},
    {"what": "Crowding and forced selling", "who": "Quant funds (Khandani and Lo, 2007)",
     "tested": [],
     "note": "Not tested here yet: the factor model's crowding score has no history since 1996."},
    {"what": "Drawdown limits on the whole book", "who": "Every fund's risk committee (Grossman and Zhou, 1993)",
     "tested": [],
     "note": "A portfolio-level rule, not a rule on one pick: it belongs with the portfolio builder."},
]

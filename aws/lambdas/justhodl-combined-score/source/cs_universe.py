"""What justhodl-combined-score reads and scores. Pure data, no input or output.

ASSETS: (id, name, class, source, symbol). Sources: "bank" = the risk engine's private bank of FMP dividend-adjusted daily
closes (risk-engine-bank/v1/), "ap" = the asset performance engine's private bank of FMP daily closes
(asset-performance-bank/v2/), "fx" = FRED H.10 exchange rates from the carry trade engine's cache (dollars per unit, the
currency earns its interest rate gap with the dollar), "ust" = a constant-maturity Treasury's monthly total return built
from its FRED yield. Same markets as the quant tools board plus the gold fund the portfolio builder holds. The S&P 500 is
first everywhere."""

ASSETS = [
    ("SPY", "S&P 500", "equity", "bank", "SPY"),
    ("QQQ", "Nasdaq 100", "equity", "bank", "QQQ"),
    ("IWM", "Russell 2000 small caps", "equity", "bank", "IWM"),
    ("MDY", "S&P 400 mid caps", "equity", "bank", "MDY"),
    ("EFA", "Developed markets outside the US", "equity", "bank", "EFA"),
    ("EEM", "Emerging markets", "equity", "bank", "EEM"),
    ("EWJ", "Japan", "equity", "bank", "EWJ"),
    ("^N225", "Japan Nikkei 225", "equity", "ap", "^N225"),
    ("^GDAXI", "Germany DAX", "equity", "ap", "^GDAXI"),
    ("^FTSE", "UK FTSE 100", "equity", "ap", "^FTSE"),
    ("^FCHI", "France CAC 40", "equity", "ap", "^FCHI"),
    ("^HSI", "Hong Kong Hang Seng", "equity", "ap", "^HSI"),
    ("^GSPTSE", "Canada TSX", "equity", "ap", "^GSPTSE"),
    ("^AXJO", "Australia ASX 200", "equity", "ap", "^AXJO"),
    ("^BVSP", "Brazil Bovespa", "equity", "ap", "^BVSP"),
    ("^KS11", "South Korea KOSPI", "equity", "ap", "^KS11"),
    ("XLK", "Technology sector", "sector", "bank", "XLK"),
    ("XLF", "Financials sector", "sector", "bank", "XLF"),
    ("XLV", "Health care sector", "sector", "bank", "XLV"),
    ("XLY", "Consumer discretionary sector", "sector", "bank", "XLY"),
    ("XLP", "Consumer staples sector", "sector", "bank", "XLP"),
    ("XLI", "Industrials sector", "sector", "bank", "XLI"),
    ("XLE", "Energy sector", "sector", "bank", "XLE"),
    ("XLU", "Utilities sector", "sector", "bank", "XLU"),
    ("XLB", "Materials sector", "sector", "bank", "XLB"),
    ("SMH", "Semiconductors", "sector", "bank", "SMH"),
    ("VNQ", "US real estate", "sector", "bank", "VNQ"),
    ("TLT", "20+ year Treasuries", "bond", "bank", "TLT"),
    ("IEF", "7-10 year Treasuries", "bond", "bank", "IEF"),
    ("UST10Y", "10-year Treasury (built from the yield)", "bond", "ust", "10"),
    ("UST30Y", "30-year Treasury (built from the yield)", "bond", "ust", "30"),
    ("TIP", "Inflation-protected Treasuries", "bond", "bank", "TIP"),
    ("LQD", "Investment grade corporate bonds", "credit", "bank", "LQD"),
    ("HYG", "High yield bonds", "credit", "bank", "HYG"),
    ("EMB", "Emerging market bonds", "credit", "bank", "EMB"),
    ("GLD", "Gold fund", "commodity", "bank", "GLD"),
    ("GCUSD", "Gold", "commodity", "ap", "GCUSD"),
    ("SIUSD", "Silver", "commodity", "ap", "SIUSD"),
    ("HGUSD", "Copper", "commodity", "ap", "HGUSD"),
    ("CLUSD", "Crude oil (WTI)", "commodity", "ap", "CLUSD"),
    ("NGUSD", "Natural gas", "commodity", "ap", "NGUSD"),
    ("DBC", "Commodities basket", "commodity", "bank", "DBC"),
    ("DX-Y.NYB", "US dollar index", "currency", "ap", "DX-Y.NYB"),
    ("FX:EUR", "Euro (in dollars)", "currency", "fx", "EUR"),
    ("FX:JPY", "Japanese yen (in dollars)", "currency", "fx", "JPY"),
    ("FX:GBP", "British pound (in dollars)", "currency", "fx", "GBP"),
    ("FX:CHF", "Swiss franc (in dollars)", "currency", "fx", "CHF"),
    ("FX:AUD", "Australian dollar (in dollars)", "currency", "fx", "AUD"),
    ("FX:CAD", "Canadian dollar (in dollars)", "currency", "fx", "CAD"),
    ("FX:MXN", "Mexican peso (in dollars)", "currency", "fx", "MXN"),
    ("BTCUSD", "Bitcoin", "crypto", "bank", "BTCUSD"),
    ("ETHUSD", "Ether", "crypto", "bank", "ETHUSD"),
]

# Market-wide timing tools reach only the assets that fall when risk appetite falls.
RISK_CLASSES = {"equity", "sector", "credit", "commodity", "crypto"}
USD_PER_UNIT = {"AUD", "EUR", "GBP", "NZD"}   # H.10 quotes these as dollars per unit; the rest as units per dollar

# Trend-following fund replica: futures-like markets with history to the 1990s (index and commodity price changes, rolls
# ignored; currencies earn the rate gap with the dollar; Treasuries earn their yield over the bill, built from FRED).
CTA = ["^GSPC", "^NDX", "^RUT", "^N225", "^FTSE", "^GDAXI", "^FCHI", "^HSI", "^GSPTSE", "^AXJO", "^BVSP", "^MXX",
       "^KS11", "^SSMI", "GCUSD", "SIUSD", "HGUSD", "CLUSD", "NGUSD", "PLUSD",
       "FX:AUD", "FX:CAD", "FX:CHF", "FX:EUR", "FX:GBP", "FX:JPY", "FX:NOK", "FX:NZD", "FX:SEK",
       "UST5Y", "UST10Y", "UST30Y"]
CTA_SECTOR = {"^": "equity", "FX:": "currency", "UST": "bond"}
UST_DUR = {"5": 4.6, "10": 8.3, "30": 17.5}

# Simple trend (Faber 2007 style) for funds a small investor can hold: each fund held when above its 10-month average,
# 3-month bills otherwise. Proxies stand in before a fund listed (built from the index or yield, marked on the page).
TREND_FUNDS = [("SPY", "SPY"), ("EFA", "EFA"), ("EEM", "EEM"), ("IEF", "UST10Y"), ("TLT", "UST30Y"),
               ("GLD", "GCUSD"), ("DBC", "DBC"), ("VNQ", "VNQ")]

# Portfolio builder funds that take a view from the score (gold fund falls back to gold before it listed).
PB_MAP = {"SPY": "SPY", "QQQ": "QQQ", "IWM": "IWM", "EFA": "EFA", "EEM": "EEM", "VNQ": "VNQ", "IEF": "IEF",
          "TLT": "TLT", "TIP": "TIP", "LQD": "LQD", "HYG": "HYG", "GLD": "GLD", "DBC": "DBC", "BTCUSD": "BTCUSD"}

"""What justhodl-quant-tools reads. Pure data, no input or output.

Each row: (id, name, class, source, symbol). Sources: "bank" = the risk engine's private bank of FMP dividend-adjusted daily
closes (risk-engine-bank/v1/), "ap" = the asset performance engine's private bank of FMP daily closes
(asset-performance-bank/v2/), "fx" = FRED H.10 exchange rates from the carry trade engine's cache (value of the currency in
dollars), "ust" = a constant-maturity Treasury's daily total return built from its FRED yield. The S&P 500 is first."""

BOARD = [
    ("SPY", "S&P 500", "equity", "bank", "SPY"),
    ("QQQ", "Nasdaq 100", "equity", "bank", "QQQ"),
    ("IWM", "Russell 2000 small caps", "equity", "bank", "IWM"),
    ("EFA", "Developed markets outside the US", "equity", "bank", "EFA"),
    ("EEM", "Emerging markets", "equity", "bank", "EEM"),
    ("^N225", "Japan Nikkei 225", "equity", "ap", "^N225"),
    ("^GDAXI", "Germany DAX", "equity", "ap", "^GDAXI"),
    ("^FTSE", "UK FTSE 100", "equity", "ap", "^FTSE"),
    ("^HSI", "Hong Kong Hang Seng", "equity", "ap", "^HSI"),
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
    ("UST10Y", "10-year Treasury (total return from the yield)", "bond", "ust", "DGS10"),
    ("TIP", "Inflation-protected Treasuries", "bond", "bank", "TIP"),
    ("LQD", "Investment grade corporate bonds", "bond", "bank", "LQD"),
    ("HYG", "High yield bonds", "bond", "bank", "HYG"),
    ("EMB", "Emerging market bonds", "bond", "bank", "EMB"),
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

# Time-series momentum portfolio (Moskowitz, Ooi and Pedersen 2012 style): equity index, commodity, currency and Treasury
# markets with history back to the 1990s. Index and commodity returns are price changes (no dividends, rolls ignored),
# currencies earn the interest rate gap with the dollar, Treasuries earn their yield above the bill rate.
TSMOM = ["^GSPC", "^NDX", "^RUT", "^N225", "^FTSE", "^GDAXI", "^FCHI", "^HSI", "^GSPTSE", "^AXJO", "^BVSP", "^MXX",
         "^KS11", "^SSMI", "GCUSD", "SIUSD", "HGUSD", "CLUSD", "NGUSD", "PLUSD",
         "FX:AUD", "FX:CAD", "FX:CHF", "FX:EUR", "FX:GBP", "FX:JPY", "FX:NOK", "FX:NZD", "FX:SEK",
         "UST5Y", "UST10Y", "UST30Y"]
UST = {"UST5Y": ("DGS5", 4.6), "UST10Y": ("DGS10", 8.3), "UST30Y": ("DGS30", 17.5)}   # yield series, duration in years

# Currency carry basket: each month long the 4 currencies paying the most over the dollar, short the 4 paying the least.
CARRY_G10 = ["AUD", "CAD", "CHF", "EUR", "GBP", "JPY", "NOK", "NZD", "SEK"]
CARRY_EM = ["BRL", "MXN", "ZAR", "INR", "KRW"]
CARRY_K = 4
USD_PER_UNIT = {"AUD", "EUR", "GBP", "NZD"}   # H.10 quotes these as dollars per unit; the rest as units per dollar

FRED = ["DTB3", "DGS3MO", "DGS5", "DGS10", "DGS30", "VIXCLS", "BAA10Y"]   # VIX and the Baa spread: second batch (2026-12-19)

"""ar_universe - what the cross-asset returns monitor and the currency matrix follow.

ASSETS: (symbol, name, group, backfill symbol or None). A fund (ETF) is read with dividends reinvested when FMP serves its
dividend-adjusted closes; an index, a future, a coin or a currency is a price. The backfill carries a row back before the
fund existed (its moves, scaled to meet the fund's first day); years carried that way are marked.
The S&P 500 comes first everywhere.
"""

ASSETS = [
    ("SPY", "S&P 500", "US stocks", "^GSPC"),
    ("QQQ", "Nasdaq 100", "US stocks", "^IXIC"),
    ("DIA", "Dow Jones Industrials", "US stocks", "^DJI"),
    ("IWM", "Russell 2000 (small caps)", "US stocks", "^RUT"),
    ("IJH", "S&P 400 mid caps", "US stocks", None),
    ("RSP", "S&P 500 equal weight", "US stocks", None),
    ("IWF", "Russell 1000 growth", "Style and factors", None),
    ("IWD", "Russell 1000 value", "Style and factors", None),
    ("MTUM", "Momentum factor", "Style and factors", None),
    ("QUAL", "Quality factor", "Style and factors", None),
    ("USMV", "Minimum volatility", "Style and factors", None),
    ("VLUE", "Value factor", "Style and factors", None),
    ("XLK", "Technology", "US sectors", None),
    ("XLC", "Communication services", "US sectors", None),
    ("XLY", "Consumer discretionary", "US sectors", None),
    ("XLF", "Financials", "US sectors", None),
    ("XLV", "Health care", "US sectors", None),
    ("XLI", "Industrials", "US sectors", None),
    ("XLP", "Consumer staples", "US sectors", None),
    ("XLE", "Energy", "US sectors", None),
    ("XLB", "Materials", "US sectors", None),
    ("XLU", "Utilities", "US sectors", None),
    ("XLRE", "Real estate", "US sectors", None),
    ("ACWI", "World stocks (all countries)", "World stocks", None),
    ("EFA", "Developed markets outside the US", "World stocks", None),
    ("VGK", "Europe", "World stocks", None),
    ("EWJ", "Japan", "World stocks", None),
    ("EEM", "Emerging markets", "World stocks", None),
    ("FXI", "China large caps", "World stocks", None),
    ("BIL", "Treasury bills (cash)", "Bonds", None),
    ("SHY", "Treasuries 1-3 years", "Bonds", None),
    ("IEF", "Treasuries 7-10 years", "Bonds", None),
    ("TLT", "Treasuries 20+ years", "Bonds", None),
    ("TIP", "Inflation-protected Treasuries", "Bonds", None),
    ("AGG", "US bond market", "Bonds", None),
    ("LQD", "Investment-grade corporates", "Bonds", None),
    ("HYG", "High-yield corporates", "Bonds", None),
    ("EMB", "Emerging-market dollar bonds", "Bonds", None),
    ("GLD", "Gold", "Commodities", "GCUSD"),
    ("SLV", "Silver", "Commodities", "SIUSD"),
    ("CPER", "Copper", "Commodities", "HGUSD"),
    ("USO", "Crude oil (fund)", "Commodities", None),
    ("CLUSD", "Crude oil (front future)", "Commodities", None),
    ("UNG", "Natural gas (fund)", "Commodities", None),
    ("DBC", "Commodity basket", "Commodities", None),
    ("VNQ", "US real estate (REITs)", "Real estate", None),
    ("UUP", "US dollar (fund)", "Currencies", "DX-Y.NYB"),
    ("DX-Y.NYB", "US dollar index", "Currencies", None),
    ("BTCUSD", "Bitcoin", "Crypto", None),
    ("ETHUSD", "Ether", "Crypto", None),
    ("^VIX", "VIX (volatility index level)", "Volatility", None),
]

# rows of the calendar-year table (the asset-class "quilt"): one long-lived line per asset class
# first calendar year each quilt row is ranked from (Bitcoin's earliest prices come from thin markets)
QUILT_FROM = {"BTCUSD": 2014}

QUILT = ["SPY", "QQQ", "IWM", "EFA", "EEM", "EWJ", "TLT", "IEF", "LQD", "HYG", "TIP", "GLD", "SLV", "CPER", "CLUSD", "DBC", "VNQ", "UUP",
         "BTCUSD", "BIL"]

PRICE_ONLY = {"^GSPC", "^IXIC", "^DJI", "^RUT", "GCUSD", "SIUSD", "HGUSD", "CLUSD", "DX-Y.NYB", "BTCUSD", "ETHUSD", "^VIX"}

# currencies: code -> (FMP pair, name, region). Dollars per unit come from the pair (XXXUSD as is, USDXXX inverted).
CURRENCIES = [
    ("EUR", "EURUSD", "Euro", "Europe"),
    ("JPY", "USDJPY", "Japanese yen", "Asia"),
    ("GBP", "GBPUSD", "British pound", "Europe"),
    ("CHF", "USDCHF", "Swiss franc", "Europe"),
    ("CAD", "USDCAD", "Canadian dollar", "Americas"),
    ("AUD", "AUDUSD", "Australian dollar", "Asia"),
    ("NZD", "NZDUSD", "New Zealand dollar", "Asia"),
    ("SEK", "USDSEK", "Swedish krona", "Europe"),
    ("NOK", "USDNOK", "Norwegian krone", "Europe"),
    ("DKK", "USDDKK", "Danish krone", "Europe"),
    ("CNY", "USDCNY", "Chinese yuan", "Asia"),
    ("HKD", "USDHKD", "Hong Kong dollar", "Asia"),
    ("SGD", "USDSGD", "Singapore dollar", "Asia"),
    ("KRW", "USDKRW", "South Korean won", "Asia"),
    ("TWD", "USDTWD", "Taiwan dollar", "Asia"),
    ("INR", "USDINR", "Indian rupee", "Asia"),
    ("IDR", "USDIDR", "Indonesian rupiah", "Asia"),
    ("THB", "USDTHB", "Thai baht", "Asia"),
    ("MYR", "USDMYR", "Malaysian ringgit", "Asia"),
    ("PHP", "USDPHP", "Philippine peso", "Asia"),
    ("MXN", "USDMXN", "Mexican peso", "Americas"),
    ("BRL", "USDBRL", "Brazilian real", "Americas"),
    ("CLP", "USDCLP", "Chilean peso", "Americas"),
    ("COP", "USDCOP", "Colombian peso", "Americas"),
    ("ZAR", "USDZAR", "South African rand", "Africa and Middle East"),
    ("TRY", "USDTRY", "Turkish lira", "Europe"),
    ("PLN", "USDPLN", "Polish zloty", "Europe"),
    ("HUF", "USDHUF", "Hungarian forint", "Europe"),
    ("CZK", "USDCZK", "Czech koruna", "Europe"),
    ("ILS", "USDILS", "Israeli shekel", "Africa and Middle East"),
    ("XAU", "XAUUSD", "Gold (one ounce)", "Metal"),
]
# the cross-rate grid: the most traded currencies (BIS triennial survey order), dollar first
MATRIX = ["USD", "EUR", "JPY", "GBP", "CNY", "AUD", "CAD", "CHF", "HKD", "SGD", "SEK", "KRW", "NOK", "NZD", "INR", "MXN", "ZAR", "BRL"]
# the strength ranking leaves gold out: it is not a currency anyone settles trade in
RANKED = [c for c, _, _, region in CURRENCIES if region != "Metal"] + ["USD"]

"""ap_universe - what the asset performance heat maps follow.

Each group is a list of (symbol, name, kind). kind: "index", "fund", "stock", "coin", "metal", "future", "fx".
A currency is read as its value in dollars (a USDxxx pair is turned over), so a green cell always means that
currency gained against the dollar. Top stocks and top funds are picked each run from the site's own documents
(S&P 500 members by market value, plain funds by assets); the lists below are the fallback when those are unread.
The S&P 500 comes first everywhere.
"""

SPX = "^GSPC"

GROUPS = [
    {"id": "key", "name": "Key assets", "rows": [
        ("^GSPC", "S&P 500", "index"), ("^NDX", "Nasdaq 100", "index"), ("^DJI", "Dow Jones Industrials", "index"),
        ("^RUT", "Russell 2000 (small caps)", "index"), ("GCUSD", "Gold", "metal"), ("SIUSD", "Silver", "metal"),
        ("BTCUSD", "Bitcoin", "coin"), ("ETHUSD", "Ether", "coin"), ("CLUSD", "Crude oil (WTI)", "future"),
        ("HGUSD", "Copper", "metal"), ("DX-Y.NYB", "US dollar index", "index"), ("TLT", "Treasuries 20+ years (fund)", "fund"),
        ("HYG", "High-yield bonds (fund)", "fund"), ("EEM", "Emerging-market stocks (fund)", "fund"), ("EFA", "Developed stocks outside the US (fund)", "fund"),
    ]},
    {"id": "stocks", "name": "Top stocks", "rows": []},       # filled each run: largest S&P 500 members
    {"id": "etfs", "name": "Top ETFs", "rows": []},           # filled each run: largest plain funds
    {"id": "crypto", "name": "Crypto", "rows": [
        ("BTCUSD", "Bitcoin", "coin"), ("ETHUSD", "Ether", "coin"), ("SOLUSD", "Solana", "coin"), ("XRPUSD", "XRP", "coin"),
        ("BNBUSD", "BNB", "coin"), ("DOGEUSD", "Dogecoin", "coin"), ("ADAUSD", "Cardano", "coin"), ("AVAXUSD", "Avalanche", "coin"),
        ("LINKUSD", "Chainlink", "coin"), ("LTCUSD", "Litecoin", "coin"), ("DOTUSD", "Polkadot", "coin"),
    ]},
    {"id": "metals", "name": "Metals", "rows": [
        ("GCUSD", "Gold", "metal"), ("SIUSD", "Silver", "metal"), ("PLUSD", "Platinum", "metal"), ("PAUSD", "Palladium", "metal"),
        ("HGUSD", "Copper", "metal"), ("GDX", "Gold miners (fund)", "fund"), ("SIL", "Silver miners (fund)", "fund"),
    ]},
    {"id": "commod", "name": "Energy and farm", "rows": [
        ("CLUSD", "Crude oil (WTI)", "future"), ("BZUSD", "Brent crude", "future"), ("NGUSD", "Natural gas", "future"),
        ("RBUSD", "Gasoline", "future"), ("HOUSD", "Heating oil", "future"), ("ZCUSX", "Corn", "future"), ("KEUSX", "Wheat", "future"),
        ("ZSUSX", "Soybeans", "future"), ("KCUSX", "Coffee", "future"), ("CCUSD", "Cocoa", "future"), ("SBUSX", "Sugar", "future"),
        ("CTUSX", "Cotton", "future"), ("LEUSX", "Live cattle", "future"), ("DBC", "Commodity basket (fund)", "fund"),
    ]},
    {"id": "us", "name": "US indexes and styles", "rows": [
        ("^GSPC", "S&P 500", "index"), ("^NDX", "Nasdaq 100", "index"), ("^IXIC", "Nasdaq Composite", "index"), ("^DJI", "Dow Jones Industrials", "index"),
        ("^MID", "S&P 400 mid caps", "index"), ("^RUT", "Russell 2000 (small caps)", "index"), ("RSP", "S&P 500 equal weight (fund)", "fund"),
        ("IWF", "Large-cap growth (fund)", "fund"), ("IWD", "Large-cap value (fund)", "fund"), ("MTUM", "Momentum (fund)", "fund"),
        ("QUAL", "Quality (fund)", "fund"), ("USMV", "Low volatility (fund)", "fund"),
    ]},
    {"id": "world", "name": "World stock markets", "rows": [
        ("^GSPTSE", "Canada TSX", "index"), ("^FTSE", "UK FTSE 100", "index"), ("^GDAXI", "Germany DAX", "index"), ("^FCHI", "France CAC 40", "index"),
        ("FTSEMIB.MI", "Italy FTSE MIB", "index"), ("^IBEX", "Spain IBEX 35", "index"), ("^SSMI", "Switzerland SMI", "index"),
        ("^N225", "Japan Nikkei 225", "index"), ("^HSI", "Hong Kong Hang Seng", "index"), ("000001.SS", "China Shanghai Composite", "index"),
        ("^KS11", "South Korea KOSPI", "index"), ("^TWII", "Taiwan TAIEX", "index"), ("^NSEI", "India Nifty 50", "index"),
        ("^AXJO", "Australia ASX 200", "index"), ("^BVSP", "Brazil Bovespa", "index"), ("^MXX", "Mexico IPC", "index"),
        ("ACWI", "World stocks (fund, dollars)", "fund"), ("EEM", "Emerging-market stocks (fund, dollars)", "fund"),
    ]},
    {"id": "sectors", "name": "US sectors and industries", "rows": [
        ("XLK", "Technology", "fund"), ("XLC", "Communication services", "fund"), ("XLY", "Consumer discretionary", "fund"),
        ("XLF", "Financials", "fund"), ("XLV", "Health care", "fund"), ("XLI", "Industrials", "fund"), ("XLP", "Consumer staples", "fund"),
        ("XLE", "Energy", "fund"), ("XLB", "Materials", "fund"), ("XLU", "Utilities", "fund"), ("XLRE", "Real estate", "fund"),
        ("SMH", "Semiconductors", "fund"), ("IGV", "Software", "fund"), ("XBI", "Biotech", "fund"), ("KRE", "Regional banks", "fund"),
        ("ITA", "Aerospace and defense", "fund"), ("XHB", "Homebuilders", "fund"), ("XOP", "Oil and gas producers", "fund"),
    ]},
    {"id": "bonds", "name": "Bonds", "rows": [
        ("BIL", "Treasury bills (cash)", "fund"), ("SHY", "Treasuries 1-3 years", "fund"), ("IEF", "Treasuries 7-10 years", "fund"),
        ("TLT", "Treasuries 20+ years", "fund"), ("TIP", "Inflation-protected Treasuries", "fund"), ("AGG", "US bond market", "fund"),
        ("LQD", "Investment-grade corporates", "fund"), ("HYG", "High-yield corporates", "fund"), ("EMB", "Emerging-market dollar bonds", "fund"),
        ("MUB", "Municipal bonds", "fund"), ("BNDX", "Bonds outside the US (hedged)", "fund"),
        # the credit and income markets the list left out (Khalid, 2026-12-30: "always scan ... throughout all the different market classes")
        ("XCCC", "CCC-rated junk bonds", "fund"), ("FALN", "Fallen angels (bonds cut to junk)", "fund"), ("BKLN", "Bank loans to junk-rated companies", "fund"),
        ("JAAA", "AAA loan pools (CLOs)", "fund"), ("MBB", "Government mortgage bonds", "fund"), ("HYD", "High-yield municipal bonds", "fund"),
        ("EMLC", "Emerging-market bonds in local money", "fund"), ("CWB", "Convertible bonds", "fund"), ("PFF", "Preferred shares", "fund"),
        ("BIZD", "Private lenders (BDCs)", "fund"),
    ]},
    {"id": "fx", "name": "Currencies against the dollar", "rows": [
        ("DX-Y.NYB", "US dollar index", "index"), ("EURUSD", "Euro", "fx"), ("USDJPY", "Japanese yen", "fx"), ("GBPUSD", "British pound", "fx"),
        ("USDCHF", "Swiss franc", "fx"), ("USDCAD", "Canadian dollar", "fx"), ("AUDUSD", "Australian dollar", "fx"), ("USDCNY", "Chinese yuan", "fx"),
        ("USDINR", "Indian rupee", "fx"), ("USDMXN", "Mexican peso", "fx"), ("USDBRL", "Brazilian real", "fx"), ("USDKRW", "South Korean won", "fx"),
    ]},
]

# fallback when the site's documents are not read (largest by market value / assets as of December 2026)
FALLBACK_STOCKS = ["NVDA", "AAPL", "MSFT", "GOOGL", "AMZN", "META", "AVGO", "TSLA", "BRK-B", "JPM", "WMT", "LLY", "ORCL", "V", "MA", "NFLX",
                   "XOM", "COST", "JNJ", "HD", "PLTR", "ABBV", "BAC", "PG", "AMD", "UNH", "GE", "CVX", "KO", "CSCO", "IBM", "WFC", "MS",
                   "PM", "GS", "CAT", "MU", "AXP", "CRM", "TMUS"]
FALLBACK_ETFS = ["VOO", "IVV", "SPY", "VTI", "QQQ", "VUG", "VEA", "IEFA", "VTV", "BND", "AGG", "IWF", "GLD", "IEMG", "VXUS", "VGT", "VWO",
                 "IJH", "VIG", "IWM", "XLK", "VO", "SCHD", "ITOT", "RSP", "IJR", "BNDX", "VB", "IWD", "EFA", "SPLG", "SCHX", "IBIT",
                 "TLT", "VYM", "QUAL", "SGOV", "MUB", "XLF", "SCHG"]
N_STOCKS = 40
N_ETFS = 40
# one share class per company in the top stocks
DUAL = {"GOOG": "GOOGL", "FOX": "FOXA", "NWS": "NWSA", "BRK-A": "BRK-B"}

WINDOWS = [("d", "Day"), ("w", "Week"), ("m", "Month"), ("q", "Quarter"), ("h", "Half year"), ("y", "Year"), ("ytd", "Year to date")]

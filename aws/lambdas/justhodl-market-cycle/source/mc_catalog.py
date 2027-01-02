"""mc_catalog - the markets the market cycle engine follows, how each one's bull and bear markets are dated, and where its closes come from.

(id, name, group, pool, fall, live source, older source or None, last day of the older source, what the line is)

fall   the drop from a high that makes a bear market. Stocks keep the usual 20%. Every other market gets the drop that is as large
       FOR IT as 20% is for stocks: 1.2 times its normal yearly swing, rounded to 5 points, never above 50%. It is set once here and
       never tuned to make a result look better. A bull market needs the rise that undoes such a fall (25% after 20%, 100% after 50%).
pool   markets of one kind lend each other history where a market has few cycles of its own.
sources  yahoo:<symbol>  fred:<id>  adj:<fund> (dividends paid back in, FMP)  bank:<symbol> (asset-returns-bank, FMP closes this system
       already keeps)  par:<FRED yields> (a Treasury index worked out from daily yields)  series:<id> / ohlc:<symbol> (our own warehouse,
       read once for the years before the live source begins)."""

ASSETS = [
    ("SPX", "S&P 500", "US stocks", "stocks", .20, "yahoo:^GSPC", "ohlc:^GSPC", "1970-01-01", "Index, without dividends"),
    ("NASDAQ", "Nasdaq Composite", "US stocks", "stocks", .20, "yahoo:^IXIC", None, None, "Index, without dividends"),
    ("NDX", "Nasdaq 100", "US stocks", "stocks", .20, "yahoo:^NDX", None, None, "Index, without dividends"),
    ("RUT", "Russell 2000 small companies", "US stocks", "stocks", .20, "yahoo:^RUT", None, None, "Index, without dividends"),
    ("WORLD", "World stocks", "World stocks", "stocks", .20, "yahoo:^990100-USD-STRD", None, None, "MSCI World in dollars, without dividends"),
    ("EM", "Emerging market stocks", "World stocks", "stocks", .20, "bank:EEM", "yahoo:VEIEX", "2003-04-14", "Index funds in dollars: EEM with dividends paid back in, Vanguard's fund without them before April 2003"),
    ("JP", "Japan", "World stocks", "stocks", .20, "yahoo:^N225", None, None, "Nikkei 225 in yen, without dividends"),
    ("DE", "Germany", "World stocks", "stocks", .20, "yahoo:^GDAXI", None, None, "DAX in euros, dividends included"),
    ("UK", "United Kingdom", "World stocks", "stocks", .20, "yahoo:^FTSE", None, None, "FTSE 100 in pounds, without dividends"),
    ("CA", "Canada", "World stocks", "stocks", .20, "yahoo:^GSPTSE", None, None, "S&P/TSX in Canadian dollars, without dividends"),
    ("HK", "Hong Kong", "World stocks", "stocks", .20, "yahoo:^HSI", None, None, "Hang Seng in Hong Kong dollars, without dividends"),
    ("CN", "China", "World stocks", "stocks", .20, "yahoo:000001.SS", None, None, "Shanghai Composite in yuan, without dividends"),
    ("IN", "India", "World stocks", "stocks", .20, "yahoo:^BSESN", None, None, "Sensex in rupees, without dividends"),
    ("KR", "South Korea", "World stocks", "stocks", .20, "yahoo:^KS11", None, None, "KOSPI in won, without dividends"),
    ("XLK", "Technology", "US sectors", "stocks", .20, "bank:XLK", None, None, "Sector fund XLK, dividends paid back in"),
    ("XLF", "Financials", "US sectors", "stocks", .20, "bank:XLF", None, None, "Sector fund XLF, dividends paid back in"),
    ("XLV", "Health care", "US sectors", "stocks", .20, "bank:XLV", None, None, "Sector fund XLV, dividends paid back in"),
    ("XLE", "Energy", "US sectors", "stocks", .20, "bank:XLE", None, None, "Sector fund XLE, dividends paid back in"),
    ("XLI", "Industrials", "US sectors", "stocks", .20, "bank:XLI", None, None, "Sector fund XLI, dividends paid back in"),
    ("XLP", "Consumer staples", "US sectors", "stocks", .20, "bank:XLP", None, None, "Sector fund XLP, dividends paid back in"),
    ("XLY", "Consumer discretionary", "US sectors", "stocks", .20, "bank:XLY", None, None, "Sector fund XLY, dividends paid back in"),
    ("XLU", "Utilities", "US sectors", "stocks", .20, "bank:XLU", None, None, "Sector fund XLU, dividends paid back in"),
    ("XLB", "Materials", "US sectors", "stocks", .20, "bank:XLB", None, None, "Sector fund XLB, dividends paid back in"),
    ("REIT", "US real estate companies", "Real estate", "stocks", .20, "adj:FRESX", None, None, "Fidelity's real estate fund, dividends paid back in"),
    ("UST10", "10-year Treasuries", "Bonds", "bonds", .10, "par:DGS10", None, None, "Worked out from the daily 10-year yield, interest included"),
    ("USTL", "Long Treasuries (20-year)", "Bonds", "bonds", .15, "par:DGS20+DGS30", None, None, "Worked out from the daily 20-year yield, the 30-year where that was not published, interest included"),
    ("IG", "Investment-grade company bonds", "Bonds", "bonds", .10, "fred:BAMLCC0A0CMTRIV", "series:FRED:BAMLCC0A0CMTRIV", "2999-01-01", "ICE BofA index, interest included; monthly before 1987"),
    ("HY", "High-yield company bonds", "Bonds", "bonds", .10, "fred:BAMLHYH0A0HYM2TRIV", "series:FRED:BAMLHYH0A0HYM2TRIV", "2999-01-01", "ICE BofA index, interest included; monthly before 1997"),
    ("EMB", "Emerging market bonds", "Bonds", "bonds", .15, "adj:FNMIX", None, None, "Fidelity's emerging market bond fund, interest paid back in"),
    ("MUNI", "City and state bonds", "Bonds", "bonds", .10, "adj:VWLTX", None, None, "Vanguard's long municipal fund, interest paid back in"),
    ("GOLD", "Gold", "Commodities", "commodities", .20, "bank:GCUSD", "series:TVC:GOLD", "1990-01-01", "Dollars an ounce"),
    ("SILVER", "Silver", "Commodities", "commodities", .35, "bank:SIUSD", "series:TVC:SILVER", "1990-01-01", "Dollars an ounce; monthly before late 1983"),
    ("COPPER", "Copper", "Commodities", "commodities", .30, "bank:HGUSD", None, None, "Dollars a pound"),
    ("OIL", "Crude oil", "Commodities", "commodities", .45, "yahoo:CL=F", "fred:DCOILWTICO", "2000-08-23", "US crude, dollars a barrel; the one close below zero (April 20, 2020) is left out"),
    ("GAS", "Natural gas", "Commodities", "commodities", .50, "yahoo:NG=F", None, None, "US natural gas, nearest future"),
    ("GSCI", "Commodity basket", "Commodities", "commodities", .25, "yahoo:^SPGSCI", "ohlc:^SPGSCI", "1984-01-03", "S&P GSCI, about half of it energy"),
    ("WHEAT", "Wheat", "Commodities", "commodities", .35, "yahoo:ZW=F", None, None, "Chicago wheat, nearest future"),
    ("CORN", "Corn", "Commodities", "commodities", .35, "yahoo:ZC=F", None, None, "Chicago corn, nearest future"),
    ("SOY", "Soybeans", "Commodities", "commodities", .30, "yahoo:ZS=F", None, None, "Chicago soybeans, nearest future"),
    ("DXY", "US dollar", "Currencies", "currencies", .10, "yahoo:DX-Y.NYB", None, None, "Dollar index (DXY) against six currencies"),
    ("EUR", "Euro", "Currencies", "currencies", .10, "bank:EURUSD", None, None, "In dollars; before 1999 the currencies it replaced"),
    ("JPY", "Japanese yen", "Currencies", "currencies", .15, "bank:1/USDJPY", "fred:1/DEXJPUS", "1990-01-01", "In dollars: up means a stronger yen"),
    ("GBP", "British pound", "Currencies", "currencies", .10, "bank:GBPUSD", "fred:DEXUSUK", "1990-01-01", "In dollars"),
    ("BTC", "Bitcoin", "Crypto", "crypto", .50, "bank:BTCUSD", None, None, "In dollars, from July 2010; the first years are thin markets"),
    ("ETH", "Ether", "Crypto", "crypto", .50, "bank:ETHUSD", None, None, "In dollars"),
]
START = {"BTC": "2010-07-18"}
GROUPS = ["US stocks", "World stocks", "US sectors", "Real estate", "Bonds", "Commodities", "Currencies", "Crypto"]
POOL_WORDS = {"stocks": "stock markets", "bonds": "bond markets", "commodities": "commodities", "currencies": "currencies", "crypto": "coins"}

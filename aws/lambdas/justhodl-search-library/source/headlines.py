"""Headline rows: the well-known symbols people type first (TradingView-style names).

Each row: id (what the chart opens), name, cat (category letter), src, alias (extra words
that find it), and either check (a Yahoo symbol the daily run confirms still charts) or
lib=True (kept only when the data library has that series today). Nothing here is a value:
it only says where a series lives.
"""
import json
import os


def _y(sym, name, cat, alias=(), src="Yahoo Finance"):
    return {"id": sym, "name": name, "cat": cat, "src": src, "alias": list(alias), "check": sym}


def _f(fid, name, cat, alias=(), src="FRED"):
    return {"id": "fred:" + fid, "name": name, "cat": cat, "src": src, "alias": list(alias) + [fid], "lib": True}


def _l(lid, name, cat, alias=(), src="Official yields"):
    return {"id": lid, "name": name, "cat": cat, "src": src, "alias": list(alias), "lib": True}


INDICES = [
    _y("^GSPC", "S&P 500 Index", "i", ["SPX", "SP500", "US500", "S&P"]),
    _y("^NDX", "Nasdaq 100 Index", "i", ["NDX", "NAS100", "US100"]),
    _y("^IXIC", "Nasdaq Composite Index", "i", ["IXIC", "COMP", "NASDAQ"]),
    _y("^DJI", "Dow Jones Industrial Average", "i", ["DJI", "DJIA", "DOW", "US30"]),
    _y("^RUT", "Russell 2000 Index", "i", ["RUT", "RUSSELL", "US2000"]),
    _y("^VIX", "CBOE Volatility Index (VIX)", "i", ["VIX", "VOLATILITY"]),
    _y("DX-Y.NYB", "US Dollar Index (DXY)", "i", ["DXY", "DOLLAR", "USDX"]),
    _y("^FTSE", "FTSE 100 Index (UK)", "i", ["UKX", "FTSE100", "UK100"]),
    _y("^GDAXI", "DAX Index (Germany)", "i", ["DAX", "DE40", "GER40"]),
    _y("^FCHI", "CAC 40 Index (France)", "i", ["CAC", "CAC40", "FR40"]),
    _y("^STOXX50E", "Euro Stoxx 50 Index", "i", ["SX5E", "STOXX50", "EU50"]),
    _y("^N225", "Nikkei 225 Index (Japan)", "i", ["NI225", "NIKKEI", "JP225"]),
    _y("^HSI", "Hang Seng Index (Hong Kong)", "i", ["HSI", "HANGSENG", "HK50"]),
    _y("000001.SS", "Shanghai Composite Index (China)", "i", ["SHCOMP", "SSE", "SHANGHAI"]),
    _y("^KS11", "KOSPI Index (Korea)", "i", ["KOSPI"]),
    _y("^TWII", "Taiwan Weighted Index", "i", ["TAIEX", "TWII"]),
    _y("^BSESN", "BSE Sensex Index (India)", "i", ["SENSEX"]),
    _y("^NSEI", "Nifty 50 Index (India)", "i", ["NIFTY", "NIFTY50"]),
    _y("^AXJO", "S&P/ASX 200 Index (Australia)", "i", ["ASX200", "XJO", "AUS200"]),
    _y("^GSPTSE", "S&P/TSX Composite Index (Canada)", "i", ["TSX", "TSX60"]),
    _y("^BVSP", "Bovespa Index (Brazil)", "i", ["IBOV", "BOVESPA"]),
    _y("^MXX", "IPC Mexico Index", "i", ["MEXBOL", "IPC"]),
    _y("^AEX", "AEX Index (Netherlands)", "i", ["AEX"]),
    _y("^SSMI", "Swiss Market Index", "i", ["SMI"]),
]

FUTURES = [
    _y("ES=F", "E-mini S&P 500 Futures", "u", ["ES", "ES1"]),
    _y("NQ=F", "E-mini Nasdaq 100 Futures", "u", ["NQ", "NQ1"]),
    _y("YM=F", "E-mini Dow Futures", "u", ["YM", "YM1"]),
    _y("RTY=F", "E-mini Russell 2000 Futures", "u", ["RTY", "RTY1"]),
    _y("CL=F", "Crude Oil WTI Futures", "u", ["USOIL", "WTI", "CL1", "CRUDE", "OIL"]),
    _y("BZ=F", "Brent Crude Oil Futures", "u", ["UKOIL", "BRENT", "BZ1"]),
    _y("NG=F", "Natural Gas Futures", "u", ["NATGAS", "NG1", "GAS"]),
    _y("RB=F", "RBOB Gasoline Futures", "u", ["RB1", "GASOLINE"]),
    _y("HO=F", "Heating Oil Futures", "u", ["HO1", "DIESEL"]),
    _y("GC=F", "Gold Futures", "u", ["GOLD", "XAUUSD", "GC1", "XAU"]),
    _y("SI=F", "Silver Futures", "u", ["SILVER", "XAGUSD", "SI1", "XAG"]),
    _y("HG=F", "Copper Futures", "u", ["COPPER", "HG1"]),
    _y("PL=F", "Platinum Futures", "u", ["PLATINUM", "XPTUSD"]),
    _y("PA=F", "Palladium Futures", "u", ["PALLADIUM", "XPDUSD"]),
    _y("ZC=F", "Corn Futures", "u", ["CORN", "ZC1"]),
    _y("ZW=F", "Wheat Futures", "u", ["WHEAT", "ZW1"]),
    _y("ZS=F", "Soybean Futures", "u", ["SOYBEANS", "SOY", "ZS1"]),
    _y("KC=F", "Coffee Futures", "u", ["COFFEE"]),
    _y("SB=F", "Sugar Futures", "u", ["SUGAR"]),
    _y("CC=F", "Cocoa Futures", "u", ["COCOA"]),
    _y("CT=F", "Cotton Futures", "u", ["COTTON"]),
    _y("LE=F", "Live Cattle Futures", "u", ["CATTLE"]),
    _y("HE=F", "Lean Hogs Futures", "u", ["HOGS"]),
    _y("ZN=F", "10 Year Treasury Note Futures", "u", ["ZN1", "TY"]),
    _y("ZB=F", "30 Year Treasury Bond Futures", "u", ["ZB1", "US1"]),
    _y("ZF=F", "5 Year Treasury Note Futures", "u", ["ZF1", "FV"]),
    _y("ZT=F", "2 Year Treasury Note Futures", "u", ["ZT1", "TU"]),
    _y("6E=F", "Euro FX Futures", "u", ["6E1", "EURO"]),
    _y("6J=F", "Japanese Yen Futures", "u", ["6J1", "YEN"]),
    _y("6B=F", "British Pound Futures", "u", ["6B1", "POUND"]),
    _y("BTC=F", "Bitcoin CME Futures", "u", ["BTC1", "CMEBTC"]),
]

BONDS = [
    _l("ustpar:2Y", "United States 2 Year Government Bond Yield", "b", ["US02Y", "US2Y", "2Y"], "US Treasury"),
    _y("^FVX", "United States 5 Year Government Bond Yield", "b", ["US05Y", "US5Y", "5Y"]),
    _y("^TNX", "United States 10 Year Government Bond Yield", "b", ["US10Y", "US10", "TNX", "10Y", "TREASURY"]),
    _l("ustpar:20Y", "United States 20 Year Government Bond Yield", "b", ["US20Y", "20Y"], "US Treasury"),
    _y("^TYX", "United States 30 Year Government Bond Yield", "b", ["US30Y", "TYX", "30Y"]),
    _y("^IRX", "United States 13 Week Treasury Bill Yield", "b", ["US03MY", "US3M", "IRX", "TBILL"]),
    _l("official-yields:de-10y-bbk", "Germany 10 Year Government Bond Yield", "b", ["DE10Y", "BUND", "GERMANY"]),
    _l("official-yields:de-2y-bbk", "Germany 2 Year Government Bond Yield", "b", ["DE02Y", "SCHATZ"]),
    _l("official-yields:de-30y-bbk", "Germany 30 Year Government Bond Yield", "b", ["DE30Y"]),
    _l("official-yields:gb-10y-boe", "United Kingdom 10 Year Gilt Yield", "b", ["GB10Y", "GILT", "UK10Y"]),
    _l("official-yields:gb-2y-tv", "United Kingdom 2 Year Gilt Yield", "b", ["GB02Y", "UK2Y"]),
    _l("official-yields:jp-10y-mof", "Japan 10 Year Government Bond Yield", "b", ["JP10Y", "JGB"]),
    _l("official-yields:jp-2y-mof", "Japan 2 Year Government Bond Yield", "b", ["JP02Y"]),
    _l("official-yields:jp-30y-mof", "Japan 30 Year Government Bond Yield", "b", ["JP30Y"]),
    _l("official-yields:fr-10y-tv", "France 10 Year Government Bond Yield", "b", ["FR10Y", "OAT"]),
    _l("official-yields:it-10y-tv", "Italy 10 Year Government Bond Yield", "b", ["IT10Y", "BTP"]),
    _l("official-yields:es-10y-tv", "Spain 10 Year Government Bond Yield", "b", ["ES10Y", "BONO"]),
    _l("official-yields:ca-10y-boc", "Canada 10 Year Government Bond Yield", "b", ["CA10Y"]),
    _l("official-yields:au-10y-rba", "Australia 10 Year Government Bond Yield", "b", ["AU10Y"]),
    _l("official-yields:cn-10y-tv", "China 10 Year Government Bond Yield", "b", ["CN10Y"]),
    _l("official-yields:in-10y-tv", "India 10 Year Government Bond Yield", "b", ["IN10Y"]),
    _l("official-yields:br-10y-tv", "Brazil 10 Year Government Bond Yield", "b", ["BR10Y"]),
    _l("official-yields:mx-10y-tv", "Mexico 10 Year Government Bond Yield", "b", ["MX10Y"]),
    _l("official-yields:kr-10y-tv", "South Korea 10 Year Government Bond Yield", "b", ["KR10Y"]),
    _l("official-yields:ch-10y-tv", "Switzerland 10 Year Government Bond Yield", "b", ["CH10Y"]),
    _f("DGS10", "US 10 Year Treasury Constant Maturity Rate (daily)", "b", ["US10Y"]),
    _f("DGS2", "US 2 Year Treasury Constant Maturity Rate (daily)", "b", ["US02Y"]),
    _f("DGS30", "US 30 Year Treasury Constant Maturity Rate (daily)", "b", ["US30Y"]),
    _f("DGS3MO", "US 3 Month Treasury Constant Maturity Rate (daily)", "b", ["US03MY"]),
    _f("T10Y2Y", "US 10 Year minus 2 Year Treasury Spread", "b", ["2s10s", "10s2s", "YIELD CURVE"]),
    _f("T10Y3M", "US 10 Year minus 3 Month Treasury Spread", "b", ["3m10y", "YIELD CURVE"]),
    _f("BAMLH0A0HYM2", "US High Yield Bond Spread (ICE BofA)", "b", ["HY SPREAD", "JUNK", "HYOAS"]),
    _f("BAMLC0A0CM", "US Investment Grade Corporate Bond Spread (ICE BofA)", "b", ["IG SPREAD", "IGOAS"]),
    _f("DFII10", "US 10 Year Real Yield (TIPS)", "b", ["TIPS", "REAL YIELD"]),
    _f("T10YIE", "US 10 Year Breakeven Inflation Rate", "b", ["BREAKEVEN"]),
    _f("T5YIE", "US 5 Year Breakeven Inflation Rate", "b", ["BREAKEVEN"]),
    _f("MORTGAGE30US", "US 30 Year Fixed Mortgage Rate", "b", ["MORTGAGE"]),
    _f("SOFR", "Secured Overnight Financing Rate (SOFR)", "b", ["SOFR"]),
]

FOREX = [
    _f("DEXUSEU", "Euro / US Dollar (EURUSD)", "x", ["EURUSD", "EUR"]),
    _f("DEXJPUS", "US Dollar / Japanese Yen (USDJPY)", "x", ["USDJPY", "JPY", "YEN"]),
    _f("DEXUSUK", "British Pound / US Dollar (GBPUSD)", "x", ["GBPUSD", "GBP", "CABLE"]),
    _f("DEXCAUS", "US Dollar / Canadian Dollar (USDCAD)", "x", ["USDCAD", "CAD", "LOONIE"]),
    _f("DEXSZUS", "US Dollar / Swiss Franc (USDCHF)", "x", ["USDCHF", "CHF"]),
    _f("DEXUSAL", "Australian Dollar / US Dollar (AUDUSD)", "x", ["AUDUSD", "AUD"]),
    _f("DEXUSNZ", "New Zealand Dollar / US Dollar (NZDUSD)", "x", ["NZDUSD", "NZD"]),
    _f("DEXCHUS", "US Dollar / Chinese Yuan (USDCNY)", "x", ["USDCNY", "CNY", "YUAN"]),
    _f("DEXMXUS", "US Dollar / Mexican Peso (USDMXN)", "x", ["USDMXN", "MXN", "PESO"]),
    _f("DEXINUS", "US Dollar / Indian Rupee (USDINR)", "x", ["USDINR", "INR", "RUPEE"]),
    _f("DEXKOUS", "US Dollar / South Korean Won (USDKRW)", "x", ["USDKRW", "KRW", "WON"]),
    _f("DEXBZUS", "US Dollar / Brazilian Real (USDBRL)", "x", ["USDBRL", "BRL"]),
    _f("DEXSFUS", "US Dollar / South African Rand (USDZAR)", "x", ["USDZAR", "ZAR", "RAND"]),
    _f("DEXSDUS", "US Dollar / Swedish Krona (USDSEK)", "x", ["USDSEK", "SEK"]),
    _f("DEXNOUS", "US Dollar / Norwegian Krone (USDNOK)", "x", ["USDNOK", "NOK"]),
    _f("DEXHKUS", "US Dollar / Hong Kong Dollar (USDHKD)", "x", ["USDHKD", "HKD"]),
    _f("DEXSIUS", "US Dollar / Singapore Dollar (USDSGD)", "x", ["USDSGD", "SGD"]),
    _f("DEXTAUS", "US Dollar / Taiwan Dollar (USDTWD)", "x", ["USDTWD", "TWD"]),
    _f("DTWEXBGS", "US Dollar Broad Trade Weighted Index", "x", ["DOLLAR INDEX", "TWD BROAD"]),
]

ECONOMY = [
    _f("UNRATE", "US Unemployment Rate", "e", ["USUR", "UNEMPLOYMENT", "JOBLESS"]),
    _f("U6RATE", "US U-6 Underemployment Rate", "e", ["U6", "UNEMPLOYMENT"]),
    _f("PAYEMS", "US Nonfarm Payrolls", "e", ["NFP", "PAYROLLS", "JOBS"]),
    _f("ICSA", "US Initial Jobless Claims", "e", ["CLAIMS", "JOBLESS"]),
    _f("CIVPART", "US Labor Force Participation Rate", "e", ["PARTICIPATION"]),
    _f("JTSJOL", "US Job Openings (JOLTS)", "e", ["JOLTS", "OPENINGS"]),
    _f("CPIAUCSL", "US Consumer Price Index (CPI)", "e", ["USCPI", "CPI", "INFLATION"]),
    _f("CPILFESL", "US Core CPI (ex food and energy)", "e", ["CORE CPI", "INFLATION"]),
    _f("PCEPI", "US PCE Price Index", "e", ["PCE", "INFLATION"]),
    _f("PCEPILFE", "US Core PCE Price Index", "e", ["CORE PCE", "INFLATION"]),
    _f("PPIACO", "US Producer Price Index (all commodities)", "e", ["PPI"]),
    _f("GDP", "US Gross Domestic Product (nominal)", "e", ["USGDP", "GDP"]),
    _f("GDPC1", "US Real Gross Domestic Product", "e", ["REAL GDP", "USGDP"]),
    _f("FEDFUNDS", "Federal Funds Effective Rate (monthly)", "e", ["FED FUNDS", "INTEREST RATE", "USINTR"]),
    _f("DFF", "Federal Funds Effective Rate (daily)", "e", ["FED FUNDS", "EFFR"]),
    _f("INDPRO", "US Industrial Production Index", "e", ["INDUSTRIAL PRODUCTION"]),
    _f("RSAFS", "US Retail Sales", "e", ["RETAIL SALES"]),
    _f("TOTALSA", "US Total Vehicle Sales", "e", ["CAR SALES", "AUTO SALES"]),
    _f("HOUST", "US Housing Starts", "e", ["HOUSING STARTS", "HOUSING"]),
    _f("CSUSHPINSA", "US Case-Shiller Home Price Index", "e", ["HOME PRICES", "CASE SHILLER", "HOUSING"]),
    _f("M2SL", "US M2 Money Supply", "e", ["M2", "MONEY SUPPLY"]),
    _f("WALCL", "Federal Reserve Balance Sheet (total assets)", "e", ["FED BALANCE SHEET", "QE", "QT"]),
    _f("RRPONTSYD", "Fed Overnight Reverse Repo (RRP)", "e", ["RRP", "REVERSE REPO"]),
    _f("WRESBAL", "Bank Reserves at the Fed", "e", ["RESERVES"]),
    _f("UMCSENT", "University of Michigan Consumer Sentiment", "e", ["SENTIMENT", "MICHIGAN"]),
    _f("PSAVERT", "US Personal Saving Rate", "e", ["SAVING RATE"]),
    _f("NFCI", "Chicago Fed National Financial Conditions Index", "e", ["FINANCIAL CONDITIONS"]),
    _f("STLFSI4", "St. Louis Fed Financial Stress Index", "e", ["FINANCIAL STRESS"]),
    _f("VIXCLS", "CBOE Volatility Index (VIX, daily close)", "e", ["VIX"]),
    _f("DCOILWTICO", "WTI Crude Oil Spot Price", "e", ["WTI", "OIL"]),
    _f("DCOILBRENTEU", "Brent Crude Oil Spot Price", "e", ["BRENT", "OIL"]),
]

# Coins the chart reads from its own crypto tape (jh-chart-engine.js CRYPTO_TAPE), named.
COIN_NAMES = {
    "BTC": "Bitcoin", "ETH": "Ethereum", "XRP": "XRP", "BNB": "BNB", "SOL": "Solana", "DOGE": "Dogecoin",
    "ADA": "Cardano", "TRX": "TRON", "TON": "Toncoin", "AVAX": "Avalanche", "LINK": "Chainlink",
    "SHIB": "Shiba Inu", "DOT": "Polkadot", "BCH": "Bitcoin Cash", "LTC": "Litecoin", "XLM": "Stellar",
    "SUI": "Sui", "HBAR": "Hedera", "UNI": "Uniswap", "NEAR": "NEAR Protocol", "APT": "Aptos",
    "ICP": "Internet Computer", "PEPE": "Pepe", "ETC": "Ethereum Classic", "XMR": "Monero",
    "HYPE": "Hyperliquid", "TAO": "Bittensor", "POL": "Polygon (POL)", "MATIC": "Polygon (MATIC)",
    "ATOM": "Cosmos", "ARB": "Arbitrum", "OP": "Optimism", "FIL": "Filecoin", "RENDER": "Render",
    "RNDR": "Render (old ticker)", "INJ": "Injective", "IMX": "Immutable", "STX": "Stacks",
    "AAVE": "Aave", "MKR": "Maker", "LDO": "Lido DAO", "GRT": "The Graph", "VET": "VeChain",
    "ALGO": "Algorand", "TIA": "Celestia", "SEI": "Sei", "KAS": "Kaspa", "FET": "Fetch.ai",
    "ONDO": "Ondo", "ENA": "Ethena", "WIF": "dogwifhat", "BONK": "Bonk", "JUP": "Jupiter",
    "PYTH": "Pyth Network", "SAND": "The Sandbox", "MANA": "Decentraland", "AXS": "Axie Infinity",
    "APE": "ApeCoin", "CRV": "Curve DAO", "COMP": "Compound", "SNX": "Synthetix", "RUNE": "THORChain",
    "EGLD": "MultiversX", "THETA": "Theta Network", "FLOW": "Flow", "XTZ": "Tezos", "EOS": "EOS",
    "NEO": "NEO", "ZEC": "Zcash", "DASH": "Dash", "IOTA": "IOTA", "QNT": "Quant", "CHZ": "Chiliz",
    "GALA": "Gala", "KAVA": "Kava", "MINA": "Mina", "ROSE": "Oasis", "ENS": "Ethereum Name Service",
    "PENDLE": "Pendle", "STRK": "Starknet", "ZK": "ZKsync", "ZRO": "LayerZero", "W": "Wormhole",
    "WLD": "Worldcoin", "EIGEN": "EigenLayer", "JTO": "Jito", "AERO": "Aerodrome", "AKT": "Akash",
    "ASTR": "Astar", "FLR": "Flare",
}
CRYPTO_TAPE = ("AAVE ADA AERO AKT ALGO APE APT ARB ASTR ATOM AVAX AXS BCH BNB BONK BTC CHZ COMP CRV DASH "
               "DOGE DOT EGLD EIGEN ENA ENS EOS ETC ETH FET FIL FLOW FLR GALA GRT HBAR HYPE ICP IMX INJ IOTA "
               "JTO JUP KAS KAVA LDO LINK LTC MANA MATIC MINA MKR NEAR NEO ONDO OP PENDLE PEPE POL PYTH QNT "
               "RENDER RNDR ROSE RUNE SAND SEI SHIB SNX SOL STRK STX SUI TAO THETA TIA TON TRX UNI VET W WIF "
               "WLD XLM XMR XRP XTZ ZEC ZK ZRO").split()
# Order: largest coins first, the rest alphabetical.
_TOP = ["BTC", "ETH", "XRP", "BNB", "SOL", "DOGE", "ADA", "TRX", "TON", "AVAX", "LINK", "SHIB", "DOT",
        "BCH", "LTC", "XLM", "SUI", "HBAR", "UNI", "NEAR", "APT", "ICP", "PEPE", "ETC", "XMR", "HYPE", "TAO"]
_ORDER = _TOP + sorted(c for c in CRYPTO_TAPE if c not in _TOP)

CRYPTO = [
    {"id": c + "-USD", "name": "%s / US Dollar" % COIN_NAMES.get(c, c), "cat": "c", "src": "Crypto tape",
     "alias": [c + "USD", c + "USDT", c] + ([COIN_NAMES[c]] if c in COIN_NAMES else []), "check": None}
    for c in _ORDER
]

# Standard names (US10Y, DXY, ES1!, BTPBUND, HYYTW ...): the same table the chart's symbol search and the data
# proxy use (scripts/build_std_names.py writes std-names.json beside this file). Each opens on its standard name,
# which the directory reads from the freshest of its sources, and every key the table knows finds it.
_STD_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "std-names.json")
_STD_CAT = {"index": "i", "future": "u", "commodity": "u", "fx": "x", "crypto": "c",
            "yield": "b", "credit": "b", "rate": "e"}  # "rate" rows are FRED economic series (UNRATE, CPI, SOFR):
# Economy, as the library's own fred: rows are; Bond put the unemployment rate under bonds in Ctrl+K.
_STD_ALIASES = 60


def standard_rows(path=_STD_FILE):
    try:
        with open(path, encoding="utf-8") as f:
            doc = json.load(f)
    except (OSError, ValueError):
        return []
    entries = doc.get("entries") or []
    keys = {}
    for k, i in (doc.get("keys") or {}).items():
        if isinstance(i, int) and 0 <= i < len(entries):
            keys.setdefault(i, []).append(k)
    out, seen = [], set()
    for i, e in enumerate(entries):
        if len(e) < 4 or not e[3] or e[3] in seen or e[1] not in _STD_CAT:
            continue
        seen.add(e[3])
        alias = sorted(keys.get(i, []), key=lambda k: (len(k), k))[:_STD_ALIASES]
        out.append({"id": e[3], "name": e[0], "cat": _STD_CAT[e[1]], "src": "Standard name",
                    "alias": alias, "check": None, "std": True})
    return out


STANDARD = standard_rows()
_STD_IDS = {h["id"] for h in STANDARD}

# Rank order across categories: standard names first (the names people type), then the hand-picked rows.
HEADLINES = STANDARD + [h for h in (
    INDICES[:7] + BONDS[:6] + FUTURES[:12] + CRYPTO[:6] + ECONOMY[:8] + FOREX[:6]
    + INDICES[7:] + BONDS[6:] + FUTURES[12:] + CRYPTO[6:] + ECONOMY[8:] + FOREX[6:]) if h["id"] not in _STD_IDS]

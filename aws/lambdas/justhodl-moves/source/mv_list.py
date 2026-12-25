"""What is watched. Everything here is already kept or read by the system; nothing new is bought.

kind: pct = per cent change, diff = difference (points), level = the reading itself. bar: shown when it is rarer than one in that many.
"""
D, W = [(1, "day"), (5, "week"), (21, "month")], [(1, "week"), (4, "month")]

# Markets: (symbol of the private price banks, symbol of the app's chart, name). The S&P 500 first.
MARKETS = [
    ("^GSPC", "^GSPC", "S&P 500"), ("^IXIC", "^IXIC", "Nasdaq"), ("^RUT", "^RUT", "Russell 2000"), ("^DJI", "^DJI", "Dow"), ("SMH", "SMH", "Chip stocks"),
    ("^N225", "^N225", "Japan, Nikkei 225"), ("^HSI", "^HSI", "Hong Kong, Hang Seng"), ("^FTSE", "^FTSE", "UK, FTSE 100"), ("^GDAXI", "^GDAXI", "Germany, DAX"), ("^FCHI", "^FCHI", "France, CAC 40"),
    ("^KS11", "^KS11", "Korea, KOSPI"), ("^TWII", "^TWII", "Taiwan"), ("^NSEI", "^NSEI", "India, Nifty 50"), ("^BVSP", "^BVSP", "Brazil, Bovespa"), ("^MXX", "^MXX", "Mexico, IPC"), ("EEM", "EEM", "Emerging markets"),
    ("XLK", "XLK", "Technology stocks"), ("XLF", "XLF", "Financial stocks"), ("XLE", "XLE", "Energy stocks"), ("XLV", "XLV", "Health care stocks"), ("XLY", "XLY", "Consumer stocks"), ("XLP", "XLP", "Staples stocks"),
    ("XLI", "XLI", "Industrial stocks"), ("XLU", "XLU", "Utility stocks"), ("XLB", "XLB", "Materials stocks"), ("VNQ", "VNQ", "Real estate stocks"), ("KRE", "KRE", "Regional banks"),
    ("TLT", "TLT", "Long Treasury bonds"), ("LQD", "LQD", "Company bonds"), ("HYG", "HYG", "Junk bonds"), ("EMB", "EMB", "Emerging market bonds"),
    ("GCUSD", "GC=F", "Gold"), ("SIUSD", "SI=F", "Silver"), ("HGUSD", "HG=F", "Copper"), ("CLUSD", "CL=F", "Oil"), ("NGUSD", "NG=F", "Natural gas"),
    ("DX-Y.NYB", "DX-Y.NYB", "Dollar index"), ("BTCUSD", "BTC-USD", "Bitcoin"), ("ETHUSD", "ETH-USD", "Ether"),
]

# Series from the publishers through FRED: (id, name, group, kind, spans, factor to the shown unit, unit, floor on the change)
FRED = [
    ("DGS2", "2-year Treasury yield", "Rates", "diff", D, 100, "bp", 5), ("DGS10", "10-year Treasury yield", "Rates", "diff", D, 100, "bp", 5), ("DGS30", "30-year Treasury yield", "Rates", "diff", D, 100, "bp", 5),
    ("DFII10", "10-year real yield", "Rates", "diff", D, 100, "bp", 5), ("T10YIE", "10-year inflation expectations", "Rates", "diff", D, 100, "bp", 5), ("T10Y2Y", "10-year minus 2-year yield", "Rates", "diff", D, 100, "bp", 5),
    ("MORTGAGE30US", "30-year mortgage rate", "Rates", "diff", W, 100, "bp", 5), ("VIXCLS", "VIX, expected S&P 500 swings", "Fear", "diff", D, 1, "points", 1),
    ("BAMLH0A0HYM2", "Junk bond spread", "Credit", "diff", D, 100, "bp", 8), ("BAMLC0A0CM", "Company bond spread", "Credit", "diff", D, 100, "bp", 3), ("BAMLH0A3HYC", "CCC junk bond spread", "Credit", "diff", D, 100, "bp", 15), ("BAA10Y", "Baa company yield over the 10-year", "Credit", "diff", D, 100, "bp", 4),
    ("SOFR", "SOFR, the overnight repo rate", "Repo", "diff", D, 100, "bp", 3), ("RRPONTSYD", "Cash parked at the Fed (reverse repo)", "Repo", "diff", D, 1, "$bn", 10), ("SOFRVOL", "Overnight repo volume", "Repo", "diff", D, 1, "$bn", 50),
    ("WALCL", "The Fed's balance sheet", "Fed", "diff", W, 0.001, "$bn", 10), ("TREAST", "Treasuries the Fed holds", "Fed", "diff", W, 0.001, "$bn", 5), ("WRESBAL", "Bank reserves at the Fed", "Fed", "diff", W, 0.001, "$bn", 40), ("WTREGEN", "The Treasury's cash account", "Fed", "diff", W, 0.001, "$bn", 40), ("WLCFLPCL", "Banks borrowing at the Fed's window", "Fed", "diff", W, 0.001, "$bn", 1),
    ("NFCI", "Chicago Fed financial conditions", "Fear", "diff", W, 1, "points", 0.03), ("STLFSI4", "St. Louis Fed financial stress", "Fear", "diff", W, 1, "points", 0.2), ("ICSA", "New jobless claims", "Jobs", "diff", W, 0.001, "thousand", 10), ("CCSA", "People on jobless benefits", "Jobs", "diff", W, 0.001, "thousand", 25),
]
RISES_ARE_BAD = {"VIXCLS", "BAMLH0A0HYM2", "BAMLC0A0CM", "BAMLH0A3HYC", "BAA10Y", "NFCI", "STLFSI4", "ICSA", "CCSA", "WLCFLPCL"}
NO_SIDE = {"Rates", "Repo", "Fed", "Flows", "Volume", "Auctions"}                         # up is neither good nor bad

# Funds whose money in and out is followed (issuers' own share counts, data/etf-universe/f/).
FUNDS = ["SPY", "VOO", "IVV", "QQQ", "IWM", "XLK", "XLF", "XLE", "XLV", "XLY", "XLP", "XLI", "XLU", "XLB", "XLC", "XLRE", "SMH", "SOXX", "KRE", "TLT", "IEF", "SHY", "SGOV", "BIL", "LQD", "HYG", "JNK", "AGG", "TIP", "EMB", "EEM", "EFA", "IEMG", "FXI", "EWJ", "EWZ", "INDA", "GLD", "IAU", "SLV", "GDX", "USO", "IBIT", "ETHA", "ARKK"]

BAR = {"Markets": 150, "Stocks": 1000, "Volume": 1000, "Rates": 100, "Credit": 100, "Repo": 100, "Fed": 60, "Fear": 100, "Jobs": 60, "Flows": 60, "Auctions": 20, "Releases": 20}
MOST = {"Markets": 5, "Stocks": 5, "Volume": 3, "Rates": 3, "Credit": 2, "Repo": 2, "Fed": 2, "Fear": 2, "Jobs": 2, "Flows": 3, "Auctions": 2, "Releases": 3}

"""Every metric of the risk switch: what it compares, which side of its line is risk on, and why it has a vote or only a place on the page.

A metric is a value and a line, and nothing is tuned: the line is the metric's own 200-day average for prices, its own one-year average
for spreads and fear gauges, half of the companies for breadth. Since Jan 1 2027 a vote takes all of this, written down before the results
were seen (Khalid: "when i see history always they must have sustained 1998 crisis, 2008, 2019 crisis"):
1. it held up in 1998, in 2008 and in the Covid crash, on its own history (ro_crisis.py); a metric that starts too late for 1998 has not;
2. at most 10 of 100 turned copies of its own votes do that by luck;
3. in 1996-2010 falls of 7% within three months came more often after OFF than after ON, and at most 10 of 100 shifted copies did as well;
4. it is free, comes every day and is not worked out anew later;
5. it is no copy: it differs from every metric already voting on at least 15 of 100 days.
The 50 metrics of Dec 31 2026, 32 more, and every ticker of his own risk on, risk off lists were put through it; 28 passed. The list is
written down here and does not change by itself; the engine says so when a voter no longer passes the crises on its newest history."""
import math

import ro_core as C

GROUPS = ("Stocks", "Stocks abroad", "Breadth", "Credit", "Volatility", "Metals and commodities", "Bonds", "Currencies", "Funding", "Crypto")
ST, AB, BR, CR, VO, ME, BO, FX, FU, CO = GROUPS
AVG200, AVG1Y, AGO = "its 200-day average", "its one-year average", "its level three months ago"
F98, F08, F20 = "It did not hold up in 1998.", "It did not hold up in 2008.", "It did not hold up in the Covid crash."
F2, FALL3 = "It held up in only one of the three crises.", "It held up in none of the three crises."
LATE98 = "It starts too late for 1998, so it has not been through all three crises."
NOLUCK = "It held up in all three crises, but before 2011 its warnings were no better than luck."
REDRAWN = "It held up in all three crises, but its past is worked out anew later, so what it said at the time can't be tested fairly."


def same(what, n):
    return "It held up in all three crises, but on %d of 100 days it says the same as %s, so it would count twice." % (n, what)


# id, group, name, what risk on means, line in words, unit, why there is no vote ("" = it votes)
# unit: px = a price, against its average in %; ratio = one price over another, against its average in %; pct = percentage points; pts = index points
LIST = (
    ("spx", ST, "S&P 500", "above", AVG200, "px", "It did not hold up in 1998: half-way down it still stood above its average."),
    ("dd5", ST, "S&P 500 below its one-year high", "above", "5% below it", "pct", ""),
    ("world", AB, "Big markets abroad above their 200-day average", "above", "half of them (Japan, Germany, UK, Hong Kong)", "of4", ""),
    ("emw", AB, "Emerging markets above their 200-day average", "above", "half of them (Korea, Taiwan, Brazil, Mexico, Singapore, Malaysia, Indonesia, India)", "pct", ""),
    ("emabs", AB, "Emerging market stocks", "above", AVG200, "px", ""),
    ("vpl", AB, "Pacific stocks (VPL)", "above", AVG200, "px", ""),
    ("nikkei", AB, "Japan, Nikkei 225", "above", AVG200, "px", ""),
    ("hsi", AB, "Hong Kong, Hang Seng", "above", AVG200, "px", ""),
    ("ews", AB, "Singapore stocks (EWS)", "above", AVG200, "px", ""),
    ("aef", AB, "Emerging market income fund (AEF; the Chile Fund until 2018)", "above", AVG200, "px", ""),
    ("a50", BR, "S&P 500 companies above their 50-day average", "above", "half of them", "pct", ""),
    ("hy", CR, "Extra yield on junk bonds", "below", AVG1Y, "pct", ""),
    ("baa", CR, "Extra yield on Baa company bonds", "below", AVG1Y, "pct", ""),
    ("aaa10", CR, "Extra yield on Aaa company bonds", "below", AVG1Y, "pct", ""),
    ("baaaaa", CR, "Baa yield less Aaa yield", "below", AVG1Y, "pct", ""),
    ("hytr", CR, "Junk bonds against Treasuries, with interest", "above", AVG200, "ratio", ""),
    ("hyfund", CR, "Junk bond fund, price (Vanguard)", "above", AVG200, "px", ""),
    ("embond", CR, "Emerging market bond fund, price (Fidelity)", "above", AVG200, "px", ""),
    ("vix", VO, "VIX, fear in stocks", "below", AVG1Y, "pts", ""),
    ("copper", ME, "Copper", "above", AVG200, "px", ""),
    ("cugold", ME, "Copper against gold", "above", AVG200, "ratio", ""),
    ("sigold", ME, "Silver against gold", "above", AVG200, "ratio", ""),
    ("stbond", BO, "S&P 500 against 10-year Treasuries", "above", AVG200, "ratio", ""),
    ("y2", BO, "2-year Treasury yield", "above", AGO, "pct", ""),
    ("jpus2", BO, "Japan's 2-year yield less America's (carry trade)", "below", AGO, "pct", ""),
    ("nzdchf", FX, "New Zealand dollar in Swiss francs", "above", AVG200, "px", ""),
    ("sekchf", FX, "Swedish krona in Swiss francs", "above", AVG200, "px", ""),
    ("sekdkk", FX, "Swedish krona in Danish kroner", "above", AVG200, "px", ""),
    ("clphkd", FX, "Chilean peso in Hong Kong dollars", "above", AVG200, "px", ""),
    # ---- shown, no vote
    ("cyc", ST, "Shopping stocks against everyday-goods stocks", "above", AVG200, "ratio", LATE98),
    ("semis", ST, "Chip stocks against the S&P 500", "above", AVG200, "ratio", F20),
    ("hibeta", ST, "Wild stocks against the S&P 500, last 21 days", "above", "zero", "pct", F98),
    ("ndx", ST, "Nasdaq 100 against the S&P 500", "above", AVG200, "ratio", FALL3),
    ("brokers", ST, "Brokers against the S&P 500", "above", AVG200, "ratio", F98),
    ("small", ST, "Small companies against large", "above", AVG200, "ratio", F08),
    ("banks", ST, "Banks against the S&P 500", "above", AVG200, "ratio", NOLUCK),
    ("util", ST, "S&P 500 against utilities", "above", AVG200, "ratio", F98),
    ("trans", ST, "Transport stocks", "above", AVG200, "px", NOLUCK),
    ("spxgold", ST, "S&P 500 against gold", "above", AVG200, "ratio", F98),
    ("em", AB, "Emerging markets against the S&P 500", "above", AVG200, "ratio", NOLUCK),
    ("exus", AB, "Stocks outside America (Vanguard)", "above", AVG200, "px", same("Pacific stocks", 90)),
    ("a200", BR, "S&P 500 companies above their 200-day average", "above", "half of them", "pct", LATE98),
    ("nhnl", BR, "New one-year highs less new lows, 10-day average", "above", "zero", "pct", LATE98),
    ("ad", BR, "Rising less falling companies, added up", "above", AVG200, "pts", LATE98),
    ("ccc", CR, "Extra yield on the weakest junk bonds (CCC)", "below", AVG1Y, "pct", "It held up in all three crises, but it says risk off so often that luck alone would do that in 12 of 100 tries; the line was 10."),
    ("bb", CR, "Extra yield on the best junk bonds (BB)", "below", AVG1Y, "pct", same("all junk bonds", 89)),
    ("bjunk", CR, "Extra yield on middle junk bonds (B)", "below", AVG1Y, "pct", same("all junk bonds", 94)),
    ("ccctr", CR, "Weakest junk bonds (CCC), with interest", "above", AVG200, "px", "It missed 1998 by one day: its numbers come out a day late, and by then the fall was half over."),
    ("junkq", CR, "CCC yield less BB yield", "below", AVG1Y, "pct", "It held up in all three crises, but it says risk off so often that luck alone would do that in 12 of 100 tries; the line was 10."),
    ("ig", CR, "Extra yield on solid company bonds", "below", AVG1Y, "pct", same("junk bonds", 86)),
    ("bbb", CR, "Extra yield on BBB company bonds", "below", AVG1Y, "pct", same("junk bonds", 87)),
    ("aa_a", CR, "Extra yield on A company bonds", "below", AVG1Y, "pct", NOLUCK),
    ("emc", CR, "Extra yield on emerging market company bonds", "below", AVG1Y, "pct", LATE98),
    ("emhy", CR, "Extra yield on emerging market junk bonds", "below", AVG1Y, "pct", LATE98),
    ("move", VO, "MOVE, fear in bonds", "below", AVG1Y, "pts", LATE98),
    ("bondvol", VO, "How much the 10-year yield really swings", "below", AVG1Y, "pts", F98),
    ("fxvol", VO, "How much big currencies really swing", "below", AVG1Y, "pct", F98),
    ("skew", VO, "SKEW, the price of crash insurance", "below", AVG1Y, "pts", "It held up in 1998 only."),
    ("vix20", VO, "VIX under 20", "below", "20", "pts", NOLUCK),
    ("rv", VO, "How much the S&P 500 really swings", "below", AVG1Y, "pct", NOLUCK),
    ("vrp", VO, "Premium paid for S&P 500 insurance (VIX squared less expected swings)", "above", "zero", "pts", FALL3),
    ("vts", VO, "VIX against the three-month VIX", "below", "even", "x", LATE98),
    ("vvix", VO, "VVIX, how nervous the VIX itself is", "below", AVG1Y, "pts", LATE98),
    ("oil", ME, "Oil", "above", AVG200, "px", NOLUCK),
    ("oilgold", ME, "Oil against gold", "above", AVG200, "ratio", NOLUCK),
    ("platgold", ME, "Platinum against gold", "above", AVG200, "ratio", F98),
    ("gsci", ME, "Basket of commodities", "above", AVG200, "px", NOLUCK),
    ("y10", BO, "10-year Treasury yield", "below", AGO, "pct", FALL3),
    ("curve", BO, "10-year yield less 3-month bill", "above", "zero", "pct", FALL3),
    ("bei", BO, "Inflation that bonds expect", "above", AVG1Y, "pct", LATE98),
    ("audjpy", FX, "Australian dollar in yen", "above", AVG200, "px", F98),
    ("usd", FX, "Dollar index", "below", AVG200, "px", "It held up in 2008 only."),
    ("yen", FX, "Yen against five big currencies", "below", AVG200, "px", F98),
    ("yenusd", FX, "Yen and dollar both rising", "below", "both above their 200-day average", "of2", "It held up in 2008 only: in 1998 and in the Covid crash the two did not rise together in time."),
    ("emfx", FX, "Emerging market currencies", "above", AVG200, "ratio", F98),
    ("chf", FX, "Dollar against franc and yen", "above", AVG200, "ratio", "It held up in the Covid crash only."),
    ("cp", FU, "Banks' short loans above Treasury bills", "below", AVG1Y, "pct", F08),
    ("a2p2", FU, "Weaker firms' short loans above strong firms'", "below", AVG1Y, "pct", "It held up in 2008 only."),
    ("bills", FU, "Overnight rate above Treasury bills", "below", AVG1Y, "pct", F08),
    ("netliq", FU, "Fed money in the market, over three months", "above", "no change", "bn", "It starts too late for 1998 and did not hold up in 2008 or in the Covid crash."),
    ("ciss_us", FU, "US stress index of the ECB", "below", AVG1Y, "pts3", NOLUCK),
    ("nfci", FU, "Chicago Fed financial conditions", "below", "average", "pts", "It held up in 2008 only, and its past is worked out anew every week."),
    ("stl", FU, "St. Louis Fed stress index", "below", AVG1Y, "pts", REDRAWN),
    ("ofr", FU, "OFR stress index", "below", AVG1Y, "pts", LATE98),
    ("epu", FU, "Talk of policy trouble in US newspapers", "below", AVG1Y, "pts", REDRAWN),
    ("btc", CO, "Bitcoin", "above", AVG200, "px", LATE98),
    ("ethbtc", CO, "Ether against Bitcoin", "above", AVG200, "ratio", LATE98),
)
VOTERS = tuple(x[0] for x in LIST if not x[6])
BEFORE = ("spx", "cyc", "semis", "world", "hibeta", "a200", "a50", "nhnl", "ad", "hy", "ccc", "ig", "baa", "emc", "hytr", "vix", "move", "copper", "cugold", "sigold", "stbond", "y2")     # the 22 that voted until Jan 1 2027
# the metrics that are tickers of his own TradingView lists (Jan 1 2027: "I have a trading view list that might help you with that")
HIS = {"vpl": "AMEX:VPL", "ews": "AMEX:EWS", "aef": "AMEX:AEF", "hsi": "TVC:HSI", "nikkei": "INDEX:NKY", "ccctr": "FRED:BAMLHYH0A3CMTRIV", "jpus2": "TVC:JP02Y-TVC:US02Y", "nzdchf": "FX:NZDCHF",
       "sekchf": "FX_IDC:SEKCHF", "sekdkk": "SAXO:SEKDKK", "clphkd": "FX_IDC:CLPHKD", "hyfund": "NASDAQ:VWEAX", "exus": "NASDAQ:VXUS", "emabs": "AMEX:VWO", "hy": "FRED:BAMLH0A0HYM2", "ccc": "FRED:BAMLH0A3HYC",
       "bbb": "FRED:BAMLC0A4CBBB", "cugold": "CAPITALCOM:COPPER/TVC:GOLD", "y2": "TVC:US02Y", "vix": "TVC:VIX", "spxgold": "SP:SPX/TVC:GOLD", "move": "TVC:MOVE"}
SOURCES = {
    "spx": "Yahoo", "dd5": "Yahoo", "cyc": "funds XLY and XLP, FMP", "semis": "PHLX chip index, Yahoo", "ndx": "Nasdaq, Yahoo", "brokers": "NYSE Arca broker index, Yahoo", "world": "Nikkei, DAX, FTSE 100, Hang Seng, Yahoo",
    "emw": "eight stock indexes, Yahoo", "emabs": "Vanguard and iShares funds", "vpl": "Vanguard; before 2005 the same fund's older shares, Yahoo", "nikkei": "Yahoo", "hsi": "Yahoo", "ews": "iShares, Yahoo", "aef": "abrdn, Yahoo", "exus": "Vanguard, Yahoo",
    "hibeta": "our high beta engine", "a200": "our S&P 500 breadth engine", "hy": "ICE BofA, FRED", "ccc": "ICE BofA, FRED", "bb": "ICE BofA, FRED", "bjunk": "ICE BofA, FRED", "junkq": "ICE BofA, FRED", "ig": "ICE BofA, FRED", "bbb": "ICE BofA, FRED",
    "aa_a": "ICE BofA, FRED", "baa": "Moody's, FRED", "aaa10": "Moody's, FRED", "baaaaa": "Moody's, FRED", "emc": "ICE BofA, FRED", "emhy": "ICE BofA, FRED", "hytr": "ICE BofA and Treasury yields, FRED", "ccctr": "ICE BofA, FRED",
    "hyfund": "Vanguard, Yahoo", "embond": "Fidelity, Yahoo", "vix": "Cboe", "move": "ICE, Yahoo", "bondvol": "Treasury, FRED", "fxvol": "FMP and Federal Reserve", "skew": "Cboe, Yahoo",
    "copper": "FMP", "cugold": "FMP", "sigold": "FMP", "stbond": "Yahoo and FRED", "y2": "Treasury, FRED", "jpus2": "Japan's Ministry of Finance and Treasury", "small": "Russell 2000", "banks": "KBW bank index, Yahoo", "em": "Vanguard and iShares funds",
    "util": "Dow utilities, Yahoo", "trans": "Dow transports, Yahoo", "spxgold": "Yahoo and FMP", "vix20": "Cboe", "rv": "S&P 500", "vrp": "our quant tools", "vts": "Cboe, FRED", "vvix": "Cboe, Yahoo", "oil": "EIA, FRED", "oilgold": "EIA and FMP",
    "platgold": "New York futures, Yahoo and FMP", "gsci": "S&P GSCI, Yahoo", "y10": "Treasury, FRED", "curve": "FRED", "bei": "FRED", "nzdchf": "Federal Reserve, Yahoo", "sekchf": "Federal Reserve, Yahoo", "sekdkk": "Federal Reserve, Yahoo",
    "clphkd": "BIS, Federal Reserve, Yahoo", "audjpy": "FMP", "usd": "ICE", "yen": "FMP and Federal Reserve", "yenusd": "FMP, ICE and Federal Reserve", "emfx": "eight currencies, FMP", "chf": "FMP", "cp": "Federal Reserve", "a2p2": "Federal Reserve",
    "bills": "Federal Reserve", "netliq": "Federal Reserve", "ciss_us": "ECB", "nfci": "Chicago Fed", "stl": "St. Louis Fed", "ofr": "Office of Financial Research", "epu": "Baker, Bloom and Davis, FRED", "btc": "FMP", "ethbtc": "FMP"}
for _k in ("a50", "nhnl", "ad"):
    SOURCES[_k] = SOURCES["a200"]
EMFX = ("MXN", "KRW", "ZAR", "INR", "SGD", "TWD", "THB", "MYR")
ABROAD = (("^N225", 0), ("^GDAXI", 1), ("^FTSE", 1), ("^HSI", 0))
EIGHT = ("^KS11", "^TWII", "^BVSP", "^MXX", "^STI", "^KLSE", "^JKSE", "^BSESN")
FRED = ("DGS10", "DGS2", "DTB3", "BAA10Y", "AAA10Y", "DBAA", "DAAA", "BAMLH0A0HYM2", "BAMLH0A1HYBB", "BAMLH0A2HYB", "BAMLH0A3HYC", "BAMLC0A0CM", "BAMLC0A3CA", "BAMLC0A4CBBB", "BAMLEMCBPIOAS", "BAMLEMHBHYCRPIOAS",
        "BAMLHYH0A0HYM2TRIV", "BAMLHYH0A3CMTRIV", "VIXCLS", "VXVCLS", "DCOILWTICO", "T10Y3M", "T10YIE", "DCPF3M", "RIFSPPNA2P2D30NB", "RIFSPPNAAD30NB", "WALCL", "WTREGEN", "RRPONTSYD", "NFCI", "STLFSI4", "DFF", "DEXUSUK", "DEXCAUS", "USEPUINDXD")
YAHOO = ("^SOX", "^BKX", "^DJU", "^DJT", "^MOVE", "^VVIX", "^SPGSCI", "^N225", "^GDAXI", "^FTSE", "^HSI", "^NDX", "^XBD", "^SKEW", "PL=F", "EWS", "AEF", "VGTSX", "VWEHX", "FNMIX") + EIGHT
BANK = ("^GSPC", "^RUT", "^VIX", "SPY", "QQQ", "IWM", "EEM", "HYG", "LQD", "TLT", "VNQ", "XLY", "XLP", "XLK", "XLU", "HGUSD", "GCUSD", "SIUSD", "DX-Y.NYB", "AUDUSD", "USDJPY", "USDCHF", "BTCUSD", "ETHUSD") + tuple("USD" + c for c in EMFX)
OWN = ("a200", "a50", "nhnl", "ad", "hibeta", "vrp", "ciss", "ofr", "em", "vpl", "jp2") + tuple("fx" + c for c in ("CLP", "HKD", "SEK", "DKK", "CHF", "NZD"))


def signals(days, src):
    """{id: (value, line)} on the US days. src(name) gives the rows of a series: fred:X, yahoo:X, bank:X, own:x."""
    seen = {}

    def a(name, lag=0, limit=10):
        k = (name, lag, limit)
        if k not in seen:
            seen[k] = C.align(src(name) or [], days, lag, limit)
        return seen[k]
    f = lambda s, lag=1, limit=10: a("fred:" + s, lag, limit)     # noqa: E731 - a FRED number of a day is out the day after
    b = lambda s: a("bank:" + s)                                  # noqa: E731
    y = lambda s, lag=0: a("yahoo:" + s, lag)                     # noqa: E731
    div, sub, mul = lambda p, q: p / q if q else None, lambda p, q: p - q, lambda p, q: p * q
    spx, out = b("^GSPC"), {}
    avg = lambda x: (x, C.mean(x, 200))                           # noqa: E731
    year = lambda x: (x, C.mean(x, 252))                          # noqa: E731
    flat = lambda x, v: (x, [v] * len(x))                         # noqa: E731
    put = out.__setitem__
    t10 = C.par_index(C.align(src("fred:DGS10") or [], days))
    put("spx", avg(spx))
    put("cyc", avg(C.two(b("XLY"), b("XLP"), div)))
    put("semis", avg(C.two(y("^SOX"), spx, div)))
    up = []
    for s, lag in ABROAD:
        x = y(s)
        v = C.two(x, C.mean(x, 200), lambda p, q: 1.0 if p > q else 0.0)
        up.append(C.ago(v, lag) if lag else v)
    put("world", flat([sum(v or 0 for v in r) if any(v is not None for v in r) and d >= "1988-12-01" else None for d, r in zip(days, zip(*up))], 2.0))
    put("hibeta", flat(a("own:hibeta"), 0.0))
    for k, base in (("a200", 50.0), ("a50", 50.0)):
        put(k, flat(a("own:" + k, 1), base))
    put("nhnl", flat([m if o is not None else None for m, o in zip(C.mean(a("own:nhnl", 1), 10, 10), a("own:a200", 1))], 0.0))
    s, ad = 0.0, []
    for v in a("own:ad", 1):
        s += v or 0.0
        ad.append(s if v is not None else None)
    put("ad", avg(ad))
    for k, sid in (("hy", "BAMLH0A0HYM2"), ("ccc", "BAMLH0A3HYC"), ("ig", "BAMLC0A0CM"), ("baa", "BAA10Y"), ("aaa10", "AAA10Y"), ("emc", "BAMLEMCBPIOAS"), ("bei", "T10YIE"), ("bb", "BAMLH0A1HYBB"), ("bjunk", "BAMLH0A2HYB"),
                   ("bbb", "BAMLC0A4CBBB"), ("aa_a", "BAMLC0A3CA"), ("emhy", "BAMLEMHBHYCRPIOAS")):
        put(k, year(f(sid)))
    put("baaaaa", year(C.two(f("DBAA"), f("DAAA"), sub)))
    put("junkq", year(C.two(f("BAMLH0A3HYC"), f("BAMLH0A1HYBB"), sub)))
    put("ccctr", avg(f("BAMLHYH0A3CMTRIV")))
    put("hyfund", avg(y("VWEHX")))
    put("embond", avg(y("FNMIX")))
    put("emabs", avg(a("own:em")))
    put("vpl", avg(a("own:vpl")))
    put("nikkei", avg(y("^N225")))
    put("hsi", avg(y("^HSI")))
    put("ews", avg(y("EWS")))
    put("aef", avg(y("AEF")))
    eight = [C.two(x, C.mean(x, 200), lambda p, q: 1.0 if p > q else 0.0) for x in map(y, EIGHT)]
    put("emw", flat([100 * sum(v for v in r if v is not None) / sum(v is not None for v in r) if sum(v is not None for v in r) >= 4 else None for r in zip(*eight)], 50.0))
    put("dd5", flat([None if i < 251 or not C.ok(p) else 100 * (p / max(v for v in spx[i - 251:i + 1] if C.ok(v)) - 1) for i, p in enumerate(spx)], -5.0))
    put("hytr", avg(C.two(f("BAMLHYH0A0HYM2TRIV"), t10, div)))
    put("vix", year(b("^VIX")))
    put("move", year(y("^MOVE")))
    put("copper", avg(b("HGUSD")))
    put("cugold", avg(C.two(b("HGUSD"), b("GCUSD"), div)))
    put("sigold", avg(C.two(b("SIUSD"), b("GCUSD"), div)))
    put("stbond", avg(C.two(spx, t10, div)))
    put("y2", (f("DGS2"), C.ago(f("DGS2"), 63)))
    x = C.two(a("own:jp2"), f("DGS2"), sub)
    put("jpus2", (x, C.ago(x, 63)))
    usd = {c: a("own:fx" + c) for c in ("CLP", "HKD", "SEK", "DKK", "CHF", "NZD")}                     # how many of each buy one dollar
    for k, p, q in (("nzdchf", "NZD", "CHF"), ("sekchf", "SEK", "CHF"), ("sekdkk", "SEK", "DKK"), ("clphkd", "CLP", "HKD")):
        put(k, avg(C.two(usd[q], usd[p], div)))
    # ---- shown, no vote
    put("ndx", avg(C.two(y("^NDX"), spx, div)))
    put("brokers", avg(C.two(y("^XBD"), spx, div)))
    put("exus", avg(y("VGTSX")))
    put("spxgold", avg(C.two(spx, b("GCUSD"), div)))
    put("platgold", avg(C.two(y("PL=F"), b("GCUSD"), div)))
    put("skew", year(y("^SKEW")))
    put("bills", year(C.mean(C.two(f("DFF"), f("DTB3"), sub), 5, 4)))
    put("epu", year(C.mean(f("USEPUINDXD"), 21, 18)))
    put("small", avg(C.two(b("^RUT"), spx, div)))
    put("banks", avg(C.two(y("^BKX"), spx, div)))
    put("em", avg(C.two(a("own:em"), spx, div)))
    put("util", avg(C.two(spx, y("^DJU"), div)))
    put("trans", avg(y("^DJT")))
    put("vix20", flat(b("^VIX"), 20.0))
    lr = [None] + [math.log(q / p) if C.ok(p) and C.ok(q) else None for p, q in zip(spx, spx[1:])]
    put("rv", year([v * 252 ** .5 * 100 if v is not None else None for v in C.spread(lr, 21)]))
    steps = lambda x, g: [None] + [g(p, q) if C.ok(p) and C.ok(q) else 0.0 if i > 1500 else None for i, (p, q) in enumerate(zip(x, x[1:]))]     # noqa: E731 - a holiday is a day without a move
    put("bondvol", year([v * 252 ** .5 * 100 if v is not None else None for v in C.spread(steps(f("DGS10"), lambda p, q: q - p), 21)]))
    legs = [C.spread(steps(x, lambda p, q: math.log(q / p)), 21) for x in (b("USDJPY"), b("USDCHF"), b("AUDUSD"), f("DEXUSUK"), f("DEXCAUS"), b("DX-Y.NYB"))]
    put("fxvol", year([100 * 252 ** .5 * sum(r) / len(r) if all(v is not None for v in r) else None for r in zip(*legs)]))
    put("vrp", flat(a("own:vrp"), 0.0))
    put("vts", flat(C.two(f("VIXCLS", 0), f("VXVCLS", 0), div), 1.0))
    put("vvix", year(y("^VVIX")))
    oil, last = [], None
    for v in f("DCOILWTICO"):
        last = v if C.ok(v) and v > 0 else last                  # one day in April 2020 was below zero
        oil.append(last)
    put("oil", avg(oil))
    put("oilgold", avg(C.two(oil, b("GCUSD"), div)))
    put("gsci", avg(y("^SPGSCI")))
    put("y10", (f("DGS10"), C.ago(f("DGS10"), 63)))
    put("curve", flat(f("T10Y3M"), 0.0))
    put("audjpy", avg(C.two(b("AUDUSD"), b("USDJPY"), mul)))
    put("usd", avg(b("DX-Y.NYB")))
    jp = b("USDJPY")
    legs = [jp, C.two(jp, b("AUDUSD"), mul), C.two(jp, b("USDCHF"), div), C.two(jp, f("DEXUSUK"), mul), C.two(jp, f("DEXCAUS"), div)]
    yen, dxy = [100 * math.exp(-math.fsum(math.log(v) for v in r) / 5) if all(C.ok(v) for v in r) else None for r in zip(*legs)], b("DX-Y.NYB")
    put("yen", avg(yen))
    put("yenusd", flat([None if None in r else float(r[0] > r[1]) + float(r[2] > r[3]) for r in zip(yen, C.mean(yen, 200), dxy, C.mean(dxy, 200))], 1.5))
    legs = [C.one(b("USD" + c), math.log) for c in EMFX]
    put("emfx", avg([math.exp(-math.fsum(v for v in r if v is not None) / sum(v is not None for v in r)) if any(v is not None for v in r) else None for r in zip(*legs)]))
    put("chf", avg(C.two(b("USDCHF"), b("USDJPY"), lambda p, q: (p * q) ** .5)))
    put("cp", year(C.mean(C.two(f("DCPF3M"), f("DTB3"), sub), 5, 5)))
    put("a2p2", year(C.median(C.two(f("RIFSPPNA2P2D30NB", 2), f("RIFSPPNAAD30NB", 2), sub), 10, 5)))
    rrp = [v or 0.0 for v in f("RRPONTSYD", 1, 400)]
    liq = [None if w is None or t is None else w / 1e3 - t / 1e3 - r for w, t, r in zip(f("WALCL", 2), f("WTREGEN", 2), rrp)]
    put("netliq", flat(C.two(liq, C.ago(liq, 63), sub), 0.0))
    put("ciss_us", year(a("own:ciss", 3)))
    put("nfci", flat(f("NFCI", 4), 0.0))
    put("stl", year(f("STLFSI4", 5)))
    put("ofr", year(a("own:ofr", 2)))
    put("btc", avg(b("BTCUSD")))
    put("ethbtc", avg(C.two(b("ETHUSD"), b("BTCUSD"), div)))
    return out, {"t10": t10, "spx": spx}


def votes(value, base, side):
    """+1 on the risk on side of its line, -1 on the other"""
    k = 1 if side == "above" else -1
    return [C.sign(k * (v - q)) if C.ok(v) and C.ok(q) else None for v, q in zip(value, base)]

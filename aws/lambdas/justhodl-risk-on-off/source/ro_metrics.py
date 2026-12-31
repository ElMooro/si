"""Every metric of the risk switch: what it compares, which side of its line is risk on, and why it has a vote or only a place on the page.

A metric is a value and a line, and nothing is tuned: the line is the metric's own 200-day average for prices, its own one-year average
for spreads and fear gauges, half of the companies for breadth. 50 were tried on 1996-2010 only. A vote went to the 22 that said something
then which luck does not (falls of 7% within three months came more often after OFF than after ON, and at most 10 of 100 shifted copies of
the same calls did as well). The years since 2011 played no part in that choice. The list is written down here and does not change by itself."""
import math

import ro_core as C

GROUPS = ("Stocks", "Breadth", "Credit", "Volatility", "Metals and commodities", "Bonds", "Currencies", "Funding", "Crypto")
ST, BR, CR, VO, ME, BO, FX, FU, CO = GROUPS
AVG200, AVG1Y = "its 200-day average", "its one-year average"
NOLUCK, YOUNG, SHORT, REDRAWN = ("Before 2011 it did no better than luck.", "Too young to test on the years before 2011.", "Too few years before 2011 to test.",
                                 "Its past is worked out anew every week, so what it said at the time can't be tested fairly.")

# id, group, name, what risk on means, line in words, unit, why there is no vote ("" = it votes)
# unit: px = a price, against its average in %; ratio = one price over another, against its average in %; pct = percentage points; pts = index points
LIST = (
    ("spx", ST, "S&P 500", "above", AVG200, "px", ""),
    ("cyc", ST, "Shopping stocks against everyday-goods stocks", "above", AVG200, "ratio", ""),
    ("semis", ST, "Chip stocks against the S&P 500", "above", AVG200, "ratio", ""),
    ("world", ST, "Big markets abroad above their 200-day average", "above", "half of them (Japan, Germany, UK, Hong Kong)", "of4", ""),
    ("hibeta", ST, "Wild stocks against the S&P 500, last 21 days", "above", "no lead", "pct", ""),
    ("a200", BR, "S&P 500 companies above their 200-day average", "above", "half of them", "pct", ""),
    ("a50", BR, "S&P 500 companies above their 50-day average", "above", "half of them", "pct", ""),
    ("nhnl", BR, "New one-year highs less new lows, 10-day average", "above", "as many lows as highs", "pct", ""),
    ("ad", BR, "Rising less falling companies, added up", "above", AVG200, "pts", ""),
    ("hy", CR, "Extra yield on junk bonds", "below", AVG1Y, "pct", ""),
    ("ccc", CR, "Extra yield on the weakest junk bonds (CCC)", "below", AVG1Y, "pct", ""),
    ("ig", CR, "Extra yield on solid company bonds", "below", AVG1Y, "pct", ""),
    ("baa", CR, "Extra yield on Baa company bonds", "below", AVG1Y, "pct", ""),
    ("emc", CR, "Extra yield on emerging market company bonds", "below", AVG1Y, "pct", ""),
    ("hytr", CR, "Junk bonds against Treasuries, with interest", "above", AVG200, "ratio", ""),
    ("vix", VO, "VIX, fear in stocks", "below", AVG1Y, "pts", ""),
    ("move", VO, "MOVE, fear in bonds", "below", AVG1Y, "pts", ""),
    ("copper", ME, "Copper", "above", AVG200, "px", ""),
    ("cugold", ME, "Copper against gold", "above", AVG200, "ratio", ""),
    ("sigold", ME, "Silver against gold", "above", AVG200, "ratio", ""),
    ("stbond", BO, "S&P 500 against 10-year Treasuries", "above", AVG200, "ratio", ""),
    ("y2", BO, "2-year Treasury yield", "above", "its level three months ago", "pct", ""),
    ("small", ST, "Small companies against large", "above", AVG200, "ratio", NOLUCK),
    ("banks", ST, "Banks against the S&P 500", "above", AVG200, "ratio", NOLUCK),
    ("em", ST, "Emerging markets against the S&P 500", "above", AVG200, "ratio", NOLUCK),
    ("util", ST, "S&P 500 against utilities", "above", AVG200, "ratio", NOLUCK),
    ("trans", ST, "Transport stocks", "above", AVG200, "px", NOLUCK),
    ("vix20", VO, "VIX under 20", "below", "20", "pts", NOLUCK),
    ("rv", VO, "How much the S&P 500 really swings", "below", AVG1Y, "pct", NOLUCK),
    ("vrp", VO, "Premium paid for S&P 500 insurance (VIX squared less expected swings)", "above", "zero", "pts", NOLUCK),
    ("vts", VO, "VIX against the three-month VIX", "below", "even", "x", SHORT),
    ("vvix", VO, "VVIX, how nervous the VIX itself is", "below", AVG1Y, "pts", SHORT),
    ("oil", ME, "Oil", "above", AVG200, "px", NOLUCK),
    ("gsci", ME, "Basket of commodities", "above", AVG200, "px", NOLUCK),
    ("y10", BO, "10-year Treasury yield", "below", "its level three months ago", "pct", NOLUCK),
    ("curve", BO, "10-year yield less 3-month bill", "above", "zero", "pct", NOLUCK),
    ("bei", BO, "Inflation that bonds expect", "above", AVG1Y, "pct", NOLUCK),
    ("audjpy", FX, "Australian dollar in yen", "above", AVG200, "px", NOLUCK),
    ("usd", FX, "Dollar index", "below", AVG200, "px", NOLUCK),
    ("emfx", FX, "Emerging market currencies", "above", AVG200, "ratio", NOLUCK),
    ("chf", FX, "Dollar against franc and yen", "above", AVG200, "ratio", NOLUCK),
    ("cp", FU, "Banks' short loans above Treasury bills", "below", AVG1Y, "pct", NOLUCK),
    ("a2p2", FU, "Weaker firms' short loans above strong firms'", "below", AVG1Y, "pct", "It just missed: 11 of 100 lucky copies did as well before 2011, and the line was 10."),
    ("netliq", FU, "Fed money in the market, over three months", "above", "no change", "bn", NOLUCK),
    ("ciss_us", FU, "US stress index of the ECB", "below", AVG1Y, "pts3", NOLUCK),
    ("nfci", FU, "Chicago Fed financial conditions", "below", "average", "pts", REDRAWN),
    ("stl", FU, "St. Louis Fed stress index", "below", AVG1Y, "pts", REDRAWN),
    ("ofr", FU, "OFR stress index", "below", AVG1Y, "pts", REDRAWN),
    ("btc", CO, "Bitcoin", "above", AVG200, "px", YOUNG),
    ("ethbtc", CO, "Ether against Bitcoin", "above", AVG200, "ratio", YOUNG),
)
VOTERS = tuple(x[0] for x in LIST if not x[6])
SOURCES = {
    "spx": "Yahoo", "cyc": "funds XLY and XLP, FMP", "semis": "PHLX chip index, Yahoo", "world": "Nikkei, DAX, FTSE 100, Hang Seng, Yahoo", "hibeta": "our high beta engine", "a200": "our S&P 500 breadth engine",
    "hy": "ICE BofA, FRED", "ccc": "ICE BofA, FRED", "ig": "ICE BofA, FRED", "baa": "Moody's, FRED", "emc": "ICE BofA, FRED", "hytr": "ICE BofA and Treasury yields, FRED", "vix": "Cboe", "move": "ICE, Yahoo",
    "copper": "FMP", "cugold": "FMP", "sigold": "FMP", "stbond": "Yahoo and FRED", "y2": "Treasury, FRED", "small": "Russell 2000", "banks": "KBW bank index, Yahoo", "em": "Vanguard and iShares funds", "util": "Dow utilities, Yahoo",
    "trans": "Dow transports, Yahoo", "vix20": "Cboe", "rv": "S&P 500", "vrp": "our quant tools", "vts": "Cboe, FRED", "vvix": "Cboe, Yahoo", "oil": "EIA, FRED", "gsci": "S&P GSCI, Yahoo", "y10": "Treasury, FRED", "curve": "FRED", "bei": "FRED",
    "audjpy": "FMP", "usd": "ICE", "emfx": "eight currencies, FMP", "chf": "FMP", "cp": "Federal Reserve", "a2p2": "Federal Reserve", "netliq": "Federal Reserve", "ciss_us": "ECB", "nfci": "Chicago Fed", "stl": "St. Louis Fed", "ofr": "Office of Financial Research", "btc": "FMP", "ethbtc": "FMP"}
for _k in ("a50", "nhnl", "ad"):
    SOURCES[_k] = SOURCES["a200"]
EMFX = ("MXN", "KRW", "ZAR", "INR", "SGD", "TWD", "THB", "MYR")
ABROAD = (("^N225", 0), ("^GDAXI", 1), ("^FTSE", 1), ("^HSI", 0))
FRED = ("DGS10", "DGS2", "DTB3", "BAA10Y", "BAMLH0A0HYM2", "BAMLH0A3HYC", "BAMLC0A0CM", "BAMLEMCBPIOAS", "BAMLHYH0A0HYM2TRIV", "VIXCLS", "VXVCLS", "DCOILWTICO", "T10Y3M", "T10YIE", "DCPF3M",
        "RIFSPPNA2P2D30NB", "RIFSPPNAAD30NB", "WALCL", "WTREGEN", "RRPONTSYD", "NFCI", "STLFSI4")
YAHOO = ("^SOX", "^BKX", "^DJU", "^DJT", "^MOVE", "^VVIX", "^SPGSCI", "^N225", "^GDAXI", "^FTSE", "^HSI")
BANK = ("^GSPC", "^RUT", "^VIX", "SPY", "QQQ", "IWM", "EEM", "HYG", "LQD", "TLT", "VNQ", "XLY", "XLP", "XLK", "XLU", "HGUSD", "GCUSD", "SIUSD", "DX-Y.NYB", "AUDUSD", "USDJPY", "USDCHF", "BTCUSD", "ETHUSD") + tuple("USD" + c for c in EMFX)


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
    for k, sid in (("hy", "BAMLH0A0HYM2"), ("ccc", "BAMLH0A3HYC"), ("ig", "BAMLC0A0CM"), ("baa", "BAA10Y"), ("emc", "BAMLEMCBPIOAS"), ("bei", "T10YIE")):
        put(k, year(f(sid)))
    put("hytr", avg(C.two(f("BAMLHYH0A0HYM2TRIV"), t10, div)))
    put("vix", year(b("^VIX")))
    put("move", year(y("^MOVE")))
    put("copper", avg(b("HGUSD")))
    put("cugold", avg(C.two(b("HGUSD"), b("GCUSD"), div)))
    put("sigold", avg(C.two(b("SIUSD"), b("GCUSD"), div)))
    put("stbond", avg(C.two(spx, t10, div)))
    put("y2", (f("DGS2"), C.ago(f("DGS2"), 63)))
    # ---- shown, no vote
    put("small", avg(C.two(b("^RUT"), spx, div)))
    put("banks", avg(C.two(y("^BKX"), spx, div)))
    put("em", avg(C.two(a("own:em"), spx, div)))
    put("util", avg(C.two(spx, y("^DJU"), div)))
    put("trans", avg(y("^DJT")))
    put("vix20", flat(b("^VIX"), 20.0))
    lr = [None] + [math.log(q / p) if C.ok(p) and C.ok(q) else None for p, q in zip(spx, spx[1:])]
    put("rv", year([v * 252 ** .5 * 100 if v is not None else None for v in C.spread(lr, 21)]))
    put("vrp", flat(a("own:vrp"), 0.0))
    put("vts", flat(C.two(f("VIXCLS", 0), f("VXVCLS", 0), div), 1.0))
    put("vvix", year(y("^VVIX")))
    oil, last = [], None
    for v in f("DCOILWTICO"):
        last = v if C.ok(v) and v > 0 else last                  # one day in April 2020 was below zero
        oil.append(last)
    put("oil", avg(oil))
    put("gsci", avg(y("^SPGSCI")))
    put("y10", (f("DGS10"), C.ago(f("DGS10"), 63)))
    put("curve", flat(f("T10Y3M"), 0.0))
    put("audjpy", avg(C.two(b("AUDUSD"), b("USDJPY"), mul)))
    put("usd", avg(b("DX-Y.NYB")))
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

"""The figures people look up most, for every S&P 500 stock, the large ETFs and the world's economies (Khalid, 2027-01-01: "keep improving
it with popular financial and macro and stocks and etfs data features"). Small copies of documents the system's own engines write. Pure.
"""
from mv_assets import r2
from mv_maps import plain

DOCS = {"screen": "screener/data.json", "stocks": "data/market-map.json", "sp": "data/sp500.json", "funds": "data/etf-map.json", "growth": "data/world-growth.json", "prices": "data/world-inflation.json", "banks": "data/central-banks.json", "mood": "data/world-confidence.json",
        "lead": "data/leading-indicators.json", "orders": "data/new-orders.json", "macro": "data/global-macro.json", "surprise": "data/surprise-index.json", "world": "data/global-markets-desk.json", "aaii": "data/aaii-sentiment.json"}
COLS = ["d", "w", "m", "q", "h", "y", "fpe", "pe", "dy", "bb", "fcf", "rev", "eps", "nm", "roe", "short", "days", "up", "votes", "beat", "last", "ins", "hold", "line"]
# what each column is made from: (field of the screener, factor)
FROM = {"fpe": "forwardPE", "pe": "peRatio", "dy": "dividendYield", "bb": "buybackYield", "fcf": "fcfYieldCalc", "rev": "revenueGrowth", "eps": "epsGrowth", "nm": "netMargin", "roe": "roe", "up": "priceTargetUpsidePct", "beat": "beatStreak", "last": "lastSurprisePct", "hold": "instInvestorsChgPct"}


def num(x):
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if v == v and abs(v) != float("inf") else None


def middle(l):
    l = sorted(x for x in l if x is not None)
    n = len(l)
    return None if not n else l[n // 2] if n % 2 else (l[n // 2 - 1] + l[n // 2]) / 2


def stocks(docs):
    s, tiles = (docs.get("screen") or {}).get("stocks") or [], {t["t"].replace(".", "-"): t for t in (docs.get("stocks") or {}).get("tiles") or []}
    if len(s) < 400 or len(tiles) < 400:
        return None
    rows = []
    for x in s:
        k = x["symbol"].replace(".", "-")
        t = tiles.get(k)
        if not t or not t.get("mc"):
            continue
        g = lambda c: num(x.get(FROM[c]))                                                                       # noqa: E731
        v = {c: num(t.get(f)) for c, f in (("d", "c"), ("w", "w"), ("m", "m1"), ("q", "m3"), ("h", "m6"), ("y", "y1"))}
        v.update({c: g(c) for c in FROM})
        for c in ("fpe", "pe"):                                                                                # a loss has no price to earnings
            v[c] = v[c] if v[c] and 0 < v[c] < 2000 else None
        if (v["rev"] or 0) <= -50:                                                                            # a short first year after a merger or a moved year end, not a fall
            v["rev"] = v["eps"] = None
        for c, most in (("eps", 1000), ("roe", 150), ("last", 1000)):                                           # against next to nothing a percent says nothing
            v[c] = v[c] if v[c] is not None and abs(v[c]) <= most else None
        if (x.get("sector") or t.get("s")) == "Financial Services":                                           # a bank's cash flow is its customers' money
            v["fcf"] = None
        si, fl, p, ma = num(x.get("siShares")), num(x.get("floatShares")), num(x.get("price")), num(x.get("sma200"))
        v["short"], v["days"] = (100 * si / fl if si and fl else None), num(x.get("siDaysToCover"))
        v["votes"] = (x.get("upgrades30d") or 0) - (x.get("downgrades30d") or 0)
        v["ins"] = (num(x.get("insiderNet90dUsd")) or 0) / 1e6
        v["ins"] = v["ins"] if abs(v["ins"]) < 2000 else None                                                 # shares moved inside a family or a group
        v["line"] = 100 * (p / ma - 1) if p and ma else None
        rows.append([t["t"], plain(x.get("name")), x.get("sector") or t.get("s") or "", round(t["mc"] / 1e9, 1), x.get("industry") or "", x.get("gradesConsensus") or "", *[r2(v.get(c), 1 if c in ("fpe", "pe", "days", "ins", "short", "up", "last", "hold", "line", "rev", "eps", "nm", "roe", "bb", "fcf") else 2) for c in COLS]])
    if len(rows) < 400:
        return None
    rows.sort(key=lambda r: -r[3])
    sp, h = docs.get("sp") or {}, 6
    whole = lambda a, b: num(((sp.get(a) or {}).get(b) or {}).get("agg"))                                       # noqa: E731
    mid = {c: r2(middle([r[h + i] for r in rows]), 2) for i, c in enumerate(COLS)}
    idx = {"fpe": whole("forward", "pe_fwd"), "pe": whole("valuation", "pe_ttm"), "dy": whole("yield", "dividend_yield_pct")}
    spy = next((f for f in (docs.get("funds") or {}).get("tiles") or [] if f["t"] == "SPY"), {})                # the index itself over the same sessions
    idx.update({c: num(spy.get(f)) for c, f in (("d", "c"), ("w", "w"), ("m", "m1"), ("q", "m3"), ("h", "m6"), ("y", "y1"))})
    si = next((x.get("siSettlementDate") for x in s if x.get("siSettlementDate")), None)
    return {"d": (docs.get("stocks") or {}).get("as_of_session"), "f": (docs["screen"].get("generated_at") or "")[:10], "short": si, "cols": COLS, "rows": rows, "mid": [mid[c] for c in COLS], "whole": {k: r2(v, 2) for k, v in idx.items() if v is not None}}


def funds(docs, most=420):
    t = [x for x in (docs.get("funds") or {}).get("tiles") or [] if x.get("sz")]
    if len(t) < 300:
        return None
    t.sort(key=lambda x: -x["sz"])
    return {"d": docs["funds"].get("as_of"), "n": len(t), "rows": [[x["t"], short(x["n"]), x.get("g") or "Other", x.get("g2") or "", round(x["sz"] / 1e9, 1), *[r2(x.get(k), 1) for k in ("c", "w", "m1", "m3", "m6", "y1")], r2(x.get("f5"), 1)] for x in t[:most]]}


def short(n):
    """The name without what every fund's name ends in."""
    for w in (" Exchange-Traded Fund", " Exchange Traded Fund", " ETF Trust", " Index Fund", " ETF", " Fund", " Trust"):
        if n.endswith(w) and len(n) - len(w) > 6:
            n = n[:-len(w)]
    return n.strip(" ,-")[:60]


SAME = {"korea": "south korea", "korea, rep.": "south korea", "türkiye": "turkey", "turkiye": "turkey", "czechia": "czech republic", "slovak republic": "slovakia", "russian federation": "russia", "china, mainland": "china", "united states of america": "united states", "hong kong sar": "hong kong", "euro area": "euro area"}


SAID = {"Korea": "South Korea", "Türkiye": "Turkey", "Hong Kong SAR": "Hong Kong", "Czech Republic": "Czechia"}                          # the names of the world's stock markets beside them


def key(n):
    n = str(n or "").strip().lower()
    return SAME.get(n, n)


def economies(docs):
    """One line per country: growth, inflation, policy rate, what is left of it after inflation, 10-year yield, leading index, consumers."""
    by = {}

    def put(n, **k):
        if n:
            by.setdefault(key(n), {"n": n}).update({a: b for a, b in k.items() if b is not None})
    for r in (docs.get("growth") or {}).get("rows") or []:
        if not r.get("group"):
            put(r["n"], i=r["a"], gdp=r2(r.get("yy"), 1), gdq=r.get("q"), gdw=r2(r.get("yy_1y"), 1), rec=True if r.get("recession") else None)
    for r in (docs.get("prices") or {}).get("rows") or []:
        put(r["n"], cpi=r2(r.get("cpi"), 1), cpm=r.get("m"), cpw=r2(r.get("cpi_1y"), 1), fx=r2(r.get("fx12"), 1) if r["n"] != "United States" else None)
    euro = None
    for r in (docs.get("banks") or {}).get("rows") or []:
        put(r["country"], rate=r.get("rate"), rw=r.get("year_ago"), real=r2(r.get("real"), 1), move=[r["last_move"]["date"], r["last_move"]["bp"]] if r.get("last_move") else None)
        euro = r if r.get("area") in ("XM", "EA", "U2") else euro
    world = {c["iso3"]: c for c in (docs.get("world") or {}).get("countries") or []}
    for c in world.values():
        b = c.get("bond") or {}
        if b.get("y10") is not None and not b.get("late"):
            put(c["name"], i=c["iso3"], y10=r2(b["y10"]), y10m=r2((b.get("chg") or {}).get("1M"), 0))
        if (c.get("stock") or {}).get("loc"):
            put(c["name"], st=r2(c["stock"]["loc"].get("1Y"), 1))
    for r in (docs.get("mood") or {}).get("rows") or []:
        put(r["n"], cons=(r.get("cons") or {}).get("pct"), bus=(r.get("bus") or {}).get("pct"))
    ld = docs.get("lead") or {}
    for k, v in (ld.get("series") or {}).items():
        if k.startswith("cli:") and k[4:] in (ld.get("names") or {}) and not v.get("late"):
            put(ld["names"][k[4:]], cli=r2(v.get("v")), clp=r2(v.get("p")))
    for c in (docs.get("macro") or {}).get("countries") or []:
        u = c.get("unemployment") or {}
        put(c["name"], un=r2(u.get("value"), 1), und=r2(u.get("delta_3m"), 1))
    members = set((docs.get("banks") or {}).get("euro_members") or [])
    for r in by.values():
        if euro and r.get("i") in members and "rate" not in r:
            r["rate"], r["eur"] = euro["rate"], True
            if r.get("cpi") is not None:
                r["real"] = r2(euro["rate"] - r["cpi"], 1)
        if "real" not in r and r.get("rate") is not None and r.get("cpi") is not None:
            r["real"] = r2(r["rate"] - r["cpi"], 1)
    rows = [r for r in by.values() if sum(k in r for k in ("gdp", "cpi", "rate", "y10", "cli", "un")) >= 2]
    if len(rows) < 25 or "united states" not in by:
        return None
    for r in rows:
        r["n"] = SAID.get(r["n"], r["n"])
    b, o, su, aa = ld.get("breadth") or {}, docs.get("orders") or {}, docs.get("surprise") or {}, docs.get("aaii") or {}
    out = {"rows": rows, "lead": [b.get("up"), b.get("of"), b.get("m")] if b.get("of") else None,
           "orders": [[g["n"].replace("US ", "", 1) if g["n"].startswith("US ") else g["n"], g["group"], g["m"], g["u"], g["v"], g["r"], g.get("r3"), g.get("pct")] for g in o.get("gauges") or []],
           "surprise": [[r["name"], r2(r["growth"], 0), r2(r.get("growth_13w"), 0), r2(r.get("inflation"), 0)] for r in su.get("board") or [] if r.get("releases_2y", 0) >= 300 and r.get("growth") is not None][:20], "surprise_d": (su.get("head") or {}).get("as_of")}
    h = [[x["week_ending"], r2(100 * x["bullish"], 1), r2(100 * x["bearish"], 1)] for x in aa.get("history_26w") or [] if x.get("bullish") is not None]
    usual = ((aa.get("publisher_gauge_averages") or {}).get("values")) or {}
    if h:
        out["mood"] = {"rows": h, "usual": [usual.get("bullish_pct"), usual.get("bearish_pct")]}
    return out

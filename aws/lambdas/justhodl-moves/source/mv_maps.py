"""The heat maps of the phone app, one small file from the maps the system already draws once a day after the close (Khalid,
2026-12-31: "The most important heatmaps"). Nothing is asked for again: the S&P 500 map, the risk map's funds, the world index desk,
the commodity and crypto maps and the hottest themes. Pure.

Each map: win = the spans it has, t = its tiles, [symbol of the chart, name, group, size, then the change per span in per cent].
"""
import re

WIN = ["1D", "1W", "1M", "3M", "6M", "1Y"]
DOCS = {"stocks": "data/market-map.json", "risk": "data/regime-map.json", "world": "data/world-indices.json", "crypto": "data/crypto-map.json", "goods": "data/commodity-map.json", "themes": "data/theme-heat.json", "moves": "data/theme-heat/moves.json", "funds": "data/etf-map.json"}

SECTORS = [("XLK", "Technology"), ("XLC", "Communications"), ("XLY", "Consumer"), ("XLF", "Financials"), ("XLV", "Health care"), ("XLI", "Industrials"), ("XLP", "Staples"), ("XLE", "Energy"), ("XLU", "Utilities"), ("XLRE", "Real estate"), ("XLB", "Materials")]
INDUSTRIES = ["SMH", "IGV", "SKYY", "CIBR", "FDN", "XBI", "IHI", "XPH", "KRE", "KBE", "KIE", "IAI", "XHB", "XRT", "PEJ", "JETS", "IYT", "ITA", "PAVE", "XOP", "OIH", "AMLP", "XME", "GDX", "SIL", "COPX", "URA", "SLX", "TAN", "LIT", "MOO", "PHO"]
ASSETS = [
    ("US stocks", [("SPY", "S&P 500"), ("QQQ", "Nasdaq 100"), ("DIA", "Dow 30"), ("IWM", "Small caps"), ("MAGS", "Magnificent 7"), ("RSP", "Equal weight")]),
    ("World stocks", [("EFA", "Developed"), ("EEM", "Emerging"), ("VGK", "Europe"), ("EWJ", "Japan"), ("MCHI", "China"), ("INDA", "India")]),
    ("Bonds", [("BIL", "Bills"), ("IEF", "7 to 10 years"), ("TLT", "20 years and up"), ("TIP", "Inflation bonds"), ("LQD", "Company bonds"), ("HYG", "Junk bonds")]),
    ("Currencies", [("DXY", "Dollar"), ("EUR", "Euro"), ("JPY", "Yen"), ("GBP", "Pound"), ("CHF", "Franc"), ("AUD", "Aussie dollar")]),
]
GOODS = [("GCUSD", "Gold", "GC=F"), ("SIUSD", "Silver", "SI=F"), ("HGUSD", "Copper", "HG=F"), ("CLUSD", "Oil", "CL=F"), ("NGUSD", "Natural gas", "NG=F"), ("PLUSD", "Platinum", "PL=F"), ("ZCUSX", "Corn", "ZC=F"), ("KEUSX", "Wheat", "KE=F"), ("ZSUSX", "Soybeans", "ZS=F"), ("KCUSX", "Coffee", "KC=F"), ("CCUSD", "Cocoa", "CC=F")]
COINS = [("BTC", "Bitcoin"), ("ETH", "Ether"), ("SOL", "Solana"), ("XRP", "XRP")]
FX = {"EUR", "JPY", "GBP", "CHF", "AUD"}
KIND = {"Equity": "Stock funds", "Fixed Income": "Bond funds", "Commodities": "Commodity funds", "Commodity": "Commodity funds", "Currency": "Currency funds", "Real Estate": "Real estate funds", "Multi Asset": "Mixed funds"}
PEGGED = {"USDT", "USDC", "DAI", "USDE", "USDS", "FDUSD", "PYUSD", "TUSD", "USD1", "USDD", "BUSD", "FRAX", "GUSD", "USDP", "RLUSD", "USDG", "USDF", "USDY", "BUIDL", "USDTB", "STETH", "WSTETH", "WBTC", "WETH", "WBETH", "WEETH", "CBBTC", "XAUT", "PAXG"}


def r1(x):
    return None if not isinstance(x, (int, float)) or x != x else round(x, 2)


def risk_tiles(doc):
    out = {}
    for t in ((doc or {}).get("map") or {}).get("tiles") or []:
        r = t.get("r") or {}
        out[t["t"]] = {"name": t.get("n"), "chart": t["t"] + "USD=X" if t["t"] in FX else t.get("chart") or t.get("sym") or t["t"], "grp": t.get("grp"), "d": t.get("d"), "ch": [r1(r.get(k)) for k in ("d", "w", "m", "q", "h", "y")]}
    return out


def row(sym, name, grp, size, ch):
    return [sym, name, grp, size, *ch]


def plain(n):
    """"Apple Inc. Common Stock" is Apple."""
    n = re.sub(r"\s*(-\s*)?(Class [A-C]\b.*|Common (Stock|Shares).*|Ordinary Shares.*|American Depositary.*|\(The\))$", "", str(n or "")).strip(" ,-")
    n = re.sub(r"(,? (Inc|Corp|Corporation|Incorporated|Company|Co|Ltd|Limited|plc|PLC|N\.V|NV|S\.A|Holdings?))\.?$", "", n)
    return re.sub(r"^The |( and| &)$", "", n.strip(" ,")).strip(" ,&")[:40]


def stocks(doc, names):
    l = [t for t in (doc or {}).get("tiles") or [] if t.get("mc")]
    if len(l) < 300:
        return None
    l.sort(key=lambda t: -t["mc"])
    return {"id": "stocks", "win": WIN, "d": doc.get("as_of_session"), "t": [row(t["t"], plain(names.get(t["t"]) or names.get(t["t"].replace(".", "-"))), t.get("s") or "Other", round(t["mc"] / 1e9, 1), [r1(t.get(k)) for k in ("c", "w", "m1", "m3", "m6", "y1")]) for t in l],
            "up": sum((t.get("c") or 0) > 0 for t in l), "down": sum((t.get("c") or 0) < 0 for t in l)}


def sectors(k):
    if "SPY" not in k or sum(s in k for s, _ in SECTORS) < 9:
        return None
    t = [row(k[s]["chart"], n, "Sectors", None, k[s]["ch"]) for s, n in SECTORS if s in k]
    t += [row(k[s]["chart"], k[s]["name"], "Industries", None, k[s]["ch"]) for s in INDUSTRIES if s in k]
    return {"id": "sectors", "win": WIN, "d": k["SPY"]["d"], "first": row("^GSPC", "S&P 500", "", None, k["SPY"]["ch"]), "t": t}


def assets(k, goods, crypto):
    t = [row("^GSPC" if s == "SPY" else k[s]["chart"], n, g, None, k[s]["ch"]) for g, l in ASSETS for s, n in l if s in k]
    g = {x["t"]: x for x in (goods or {}).get("tiles") or []}
    t += [row(ch, n, "Metals, energy, food", None, [r1(g[s].get(q)) for q in ("c", "w", "m1", "m3", "m6", "y1")]) for s, n, ch in GOODS if s in g]
    t += [row(k[s]["chart"], n, "Crypto", None, k[s]["ch"]) for s, n in COINS if s in k]
    t += [row(k[s]["chart"], n, "Real estate", None, k[s]["ch"]) for s, n in [("VNQ", "Real estate"), ("ITB", "Home builders")] if s in k]
    return {"id": "assets", "win": WIN, "d": k["SPY"]["d"], "t": t} if "SPY" in k and len(t) > 20 else None


def world(doc):
    order, t = {"developed": "Developed", "emerging": "Emerging", "frontier": "Frontier"}, []
    m = [x for x in (doc or {}).get("markets") or [] if x.get("ch") and x.get("sym") and not x.get("stale")]
    if len(m) < 20:
        return None
    for x in m:
        t.append(row(x["sym"], x["name"], order.get(x.get("group"), "Emerging"), None, [r1(x["ch"].get(w)) for w in WIN]))
    us = next((x for x in t if x[0] == "^GSPC"), None)
    if us:
        t.remove(us)
        us[2] = "Developed"
    return {"id": "world", "win": WIN, "d": (doc.get("head") or {}).get("as_of"), **({"first": us} if us else {}), "t": sorted(t, key=lambda x: ["Developed", "Emerging", "Frontier"].index(x[2]))}


def coins(doc):
    l = [t for t in (doc or {}).get("tiles") or [] if t.get("sz") and t["t"] not in PEGGED and t["t"].isascii() and abs(t.get("m3") or 0) + abs(t.get("m1") or 0) > 0.6]
    if len(l) < 10:
        return None
    l.sort(key=lambda t: -t["sz"])
    return {"id": "crypto", "win": WIN[:4], "d": (doc.get("generated_at") or "")[:10], "at": doc.get("generated_at"), "t": [row(t["t"] + "-USD", t["n"].split(" (")[0], "", round(t["sz"] / 1e9, 2), [r1(t.get(k)) for k in ("c", "w", "m1", "m3")]) for t in l[:60]]}


def themes(doc, moves):
    rows, th = (moves or {}).get("rows") or {}, [t for t in (doc or {}).get("themes") or [] if t.get("kind") == "theme"]
    out = []
    for t in sorted(th, key=lambda t: -(t.get("heat") or 0)):
        r = rows.get(t.get("line"))
        ch = [r1(x) for x in r[1:6]] if r else [None, None, r1((t.get("ret") or {}).get("1m")), r1((t.get("ret") or {}).get("3m")), r1((t.get("ret") or {}).get("12m"))]
        out.append(row(t["line"], t["name"], round(t.get("heat") or 0), None, ch))
    if len(out) < 10:
        return None
    b = ((moves or {}).get("bench") or {}).get("ch")
    return {"id": "themes", "win": ["1D", "1W", "1M", "3M", "1Y"], "d": (moves or {}).get("as_of") or doc.get("as_of"), **({"first": row("^GSPC", "S&P 500", "", None, [r1(x) for x in b])} if b and len(b) == 5 else {}), "t": out}


def flows(doc):
    """Money put into funds less money taken out over the last five sessions, in $ millions: by kind of fund, and the funds at both ends."""
    l = [t for t in (doc or {}).get("tiles") or [] if isinstance(t.get("f5"), (int, float))]
    if len(l) < 200:
        return None
    by = {}
    for t in l:
        a = by.setdefault(KIND.get(t.get("g"), t.get("g") or "Other"), [0.0, 0.0])
        a[0] += t["f5"]
        a[1] += t.get("sz") or 0
    l.sort(key=lambda t: t["f5"])
    f = lambda t: [t["t"], t["n"], round(t["f5"]), round(100 * t["f5"] * 1e6 / t["sz"], 1) if t.get("sz") else None]          # noqa: E731
    return {"d": doc.get("as_of"), "n": len(l), "kinds": sorted(([k, round(v[0]), round(v[1] / 1e9)] for k, v in by.items() if v[1] > 5e9), key=lambda x: -x[2]), "in": [f(t) for t in l[::-1][:8] if t["f5"] > 0], "out": [f(t) for t in l[:8] if t["f5"] < 0]}


def build(docs):
    k = risk_tiles(docs.get("risk"))
    us = next((x for x in (docs.get("world") or {}).get("markets") or [] if x.get("sym") == "^GSPC" and x.get("ch")), None)
    if us and "SPY" in k and us.get("date") == k["SPY"]["d"]:                       # the index itself, so one number stands everywhere
        k["SPY"]["ch"] = [r1(us["ch"].get(w)) for w in WIN]
    made = {"stocks": stocks(docs.get("stocks"), {t: r[0] for t, r in ((docs.get("moves") or {}).get("rows") or {}).items()}), "sectors": sectors(k), "assets": assets(k, docs.get("goods"), docs.get("crypto")), "world": world(docs.get("world")), "themes": themes(docs.get("themes"), docs.get("moves")), "crypto": coins(docs.get("crypto"))}
    return {"maps": {a: b for a, b in made.items() if b}, "flows": flows(docs.get("funds")), "missing": [a for a, b in made.items() if not b]}

#!/usr/bin/env python3
"""Build jh-post-x-rules.js: which charts may go into a public picture on X, and what must be named under them.

Khalid, 2026-12-24: "Im thinking a feature of you can view and post charts on x". His sources come with terms: several are for his
own eyes only, some may be shown with the source named, and official statistics are free to show. Three answers:

  ok     official or openly licensed figures; the picture and the caption name the source
  stop   the owner of the data does not allow it, or the page is private
  check  nobody has read the terms for this chart yet; the window says so and asks him to look before he goes on

Pages: OK and PRIVATE below are written by hand after reading the terms (Dec 24 2026). Every other page is judged by its engines'
code: one that reads a closed provider is "stop" with the provider named; the rest are "check". A page that isn't known is "check".

    python3 scripts/build_x_post_rules.py            # writes jh-post-x-rules.js
    python3 scripts/build_x_post_rules.py --check    # exit 1 when the file is out of date
"""
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "jh-post-x-rules.js"

# ---- closed providers: how an engine's code shows that it reads one ----
CLOSED = [
    ("Financial Modeling Prep", r"financialmodelingprep|\bfmp_bank\b|\bFMP_KEY\b|\bfmp_door\b|warm/fmp"),
    ("Massive (Polygon)", r"polygon|massive\.com|massive_standin"),
    ("Yahoo Finance", r"finance\.yahoo|\byahoo_"),
    ("TradingView", r"tradingview|tv-bars"),
    ("Finviz", r"finviz"),
    ("CoinMarketCap", r"coinmarketcap|warm/cmc"),
    ("Sharadar", r"sharadar"),
    ("Nasdaq", r"data\.nasdaq\.com|\brtat\b|ndl_client"),
    ("StockTwits", r"stocktwits"),
    ("CoinGecko", r"coingecko"),
    ("Trading Economics", r"tradingeconomics"),
    ("CryptoQuant", r"cryptoquant"),
    ("Cboe", r"cdn\.cboe\.com|cboe_index"),
]
# ---- private pages: his money, notes, lists, or data licensed to him alone ----
PRIVATE = {
    "launcher.html": "a menu of your own tools",
    "portfolio-engine.html": "your own portfolio", "portfolio.html": "your own portfolio", "start-of-day.html": "your own book",
    "my-heatmap.html": "your own list", "trade-journal.html": "your trades", "journal.html": "your journal", "watchlist.html": "your watchlist", "barometers.html": "your watchlists",
    "brain.html": "your notes", "brain-check.html": "rules from your notes", "settings.html": "your account", "wealth-plan.html": "your plan",
    "tax-plan.html": "your plan", "firm-book.html": "your own book", "position-sizer.html": "your position sizes", "risk-sizer.html": "your position sizes",
    "sharadar.html": "data licensed to you alone", "who-buys.html": "data licensed to you alone", "retail-flow.html": "data licensed to you alone",
    "llm-cost.html": "your bills", "account.html": "your account", "ai.html": "readings built on your notes", "khalid.html": "your own engine", "khalidrisk.html": "your own engine",
}
# ---- pages whose charts stand on open figures (read by hand). Three of them also draw the S&P 500 beside their own figures: jh-post-x.js
#      reads the words of the chosen chart and stops on that index and the other owned ones. ----
NYFED, TSY, FRED = "Federal Reserve Bank of New York", "U.S. Treasury", "FRED, Federal Reserve Bank of St. Louis"
OK = {
    "fed-buying.html": NYFED, "dealer-survey.html": NYFED, "term-premium.html": NYFED, "repo.html": NYFED + "; OFR; " + FRED,
    "auctions.html": TSY, "treasury-buyers.html": TSY + "; " + NYFED,
    "cot/index.html": "CFTC Commitments of Traders", "central-banks.html": "BIS", "bis-crossborder.html": "BIS",
    "import-canary.html": "U.S. Census Bureau", "ecb-history.html": "ECB statistics; Eurostat", "systemic-stress.html": "ECB statistics",
    "filing-activity.html": "SEC EDGAR", "private-markets.html": "SEC EDGAR", "10kq-filings.html": "SEC EDGAR", "8k-items.html": "SEC EDGAR",
    "grid-queue.html": "U.S. Energy Information Administration",
    "wsts-chip-sales.html": "WSTS, www.wsts.org",
}
# ---- official figures with some fund or metal prices among them: he looks before he goes on ----
CHECK = {"manufacturing.html", "industry-cycle.html", "unemployment.html", "econ-forecasts.html", "compare-graphs.html", "macro-maps.html"}
# ---- pages written by a GitHub workflow, with no engine of their own to read ----
STOP = {"boom-signs.html": "Sharadar, Cass", "qe-qt.html": "Yahoo Finance, ICE BofA", "new-orders.html": "CBI, OECD; ISM stand-ins", "money-markets.html": "Bundesbank Euribor, ICI",
        "crypto-strategies.html": "Binance, Coin Metrics", "crypto-dominance.html": "CoinMarketCap, Coin Metrics", "crypto-miners.html": "Coin Metrics", "crypto-seasons.html": "Coin Metrics", "crypto-together.html": "Binance, Sharadar",
        "crypto-options.html": "Deribit", "crypto-funds.html": "fund issuers, CoinGecko", "crypto-funding.html": "the exchanges", "ether-desk.html": "Coin Metrics, growthepie", "crypto-mood.html": "Alternative.me, Polymarket", "crypto-yields.html": "DefiLlama", "crypto-cycle.html": "Bitview (bitview.space)", "crypto-holders.html": "Bitview (bitview.space)", "crypto-network.html": "Bitview (bitview.space), mempool.space", "crypto-traders.html": "Hyperliquid", "crypto-exchanges.html": "DefiLlama, CoinGecko", "crypto-chains.html": "DefiLlama", "crypto-stocks.html": "the exchanges, Coin Metrics", "crypto-tools.html": "Coin Metrics, CME", "crypto-buzz.html": "ApeWisdom, CoinGecko, GitHub", "crypto-risk.html": "Coin Metrics, Deribit"}
# ---- chart series by their id's first part ----
SERIES = {
    "nyfed": ["ok", NYFED], "nyfed-research": ["ok", NYFED], "ofr": ["ok", "Office of Financial Research"], "ofr-fsi": ["ok", "Office of Financial Research"],
    "ofr-hfm": ["ok", "Office of Financial Research"], "ofr-bsrm": ["ok", "Office of Financial Research"], "bls": ["ok", "U.S. Bureau of Labor Statistics"],
    "census": ["ok", "U.S. Census Bureau"], "census-us": ["ok", "U.S. Census Bureau"], "bea": ["ok", "U.S. Bureau of Economic Analysis"],
    "treasury": ["ok", TSY], "ustpar": ["ok", TSY], "tic": ["ok", TSY], "eia": ["ok", "U.S. Energy Information Administration"], "cftc": ["ok", "CFTC Commitments of Traders"],
    "fed-board": ["ok", "Board of Governors of the Federal Reserve System"], "dol": ["ok", "U.S. Department of Labor"], "nasa": ["ok", "NASA"],
    "sec-edgar": ["ok", "SEC EDGAR"], "sec-midas": ["ok", "SEC MIDAS"], "sec-dera": ["ok", "SEC"], "sec-bulk": ["ok", "SEC"],
    "ecb": ["ok", "ECB statistics"], "eurostat": ["ok", "Eurostat"], "bis": ["ok", "BIS"], "bisfx": ["ok", "BIS"],
    "imf": ["ok", "International Monetary Fund"], "coinmetrics": ["ok", "Coin Metrics community data (CC BY-NC 4.0)"], "wsts": ["ok", "WSTS, www.wsts.org"],
    "cboe": ["stop", "Cboe"], "cboeindex": ["stop", "Cboe"], "fmp": ["stop", "Financial Modeling Prep"], "te": ["stop", "Trading Economics"], "te-mirror": ["stop", "Trading Economics"],
    "te-feed": ["stop", "Trading Economics"], "cryptoquant": ["stop", "CryptoQuant"], "quiver": ["stop", "Quiver"], "benzinga": ["stop", "Benzinga"],
}


def page_map():
    s = (ROOT / "jh-engine-pages.js").read_text(encoding="utf-8")
    m, _ = json.JSONDecoder().raw_decode(s[s.index("var M = ") + 8:])
    return m


def engine_text(name, cache={}):  # noqa: B006
    if name in cache:
        return cache[name]
    parts, seen = [], set()
    src = ROOT / "aws" / "lambdas" / name / "source"
    if src.exists():
        parts = [f.read_text(encoding="utf-8", errors="replace") for f in sorted(src.rglob("*.py")) if "test" not in f.name]
    todo = set(re.findall(r"^\s*(?:from|import)\s+([A-Za-z_]\w*)", "\n".join(parts), re.M))
    while todo:
        mod = todo.pop()
        f = ROOT / "aws" / "shared" / (mod + ".py")
        if mod in seen or not f.exists():
            continue
        seen.add(mod)
        t = f.read_text(encoding="utf-8", errors="replace")
        parts.append(t)
        todo |= set(re.findall(r"^\s*(?:from|import)\s+([A-Za-z_]\w*)", t, re.M))
    cache[name] = "\n".join(parts)
    return cache[name]


def closed_in(name, cache={}):  # noqa: B006
    if name not in cache:
        cache[name] = [label for label, rx in CLOSED if re.search(rx, engine_text(name), re.I)]
    return cache[name]


def closed_of(engines):
    hit = {label for e in engines for label in closed_in(e)}
    return [label for label, _ in CLOSED if label in hit]


def engines_of_pages():
    """The page map, plus the pages newer than it by the engine they name themselves."""
    out = {p: {r[1] for r in rows} for p, rows in page_map().items()}
    for f in sorted(ROOT.glob("*.html")):
        m = re.search(r'<meta name="jh-primary-engine" content="([^"]+)"', f.read_text(encoding="utf-8", errors="replace"))
        if m:
            out.setdefault(f.name, set()).update(x for x in re.split(r"[\s,]+", m.group(1)) if x)
    return out


def build():
    pages = {p: ["ok", src] for p, src in OK.items()}
    pages.update({p: ["private", why] for p, why in PRIVATE.items()})
    pages.update({p: ["stop", why] for p, why in STOP.items()})
    for p, engines in engines_of_pages().items():
        if p in pages or p in CHECK:
            continue
        hit = closed_of(sorted(engines))
        if hit:
            pages[p] = ["stop", ", ".join(hit[:3])]
    parts = {}
    for old, to in json.loads((ROOT / "config" / "folded-pages.json").read_text(encoding="utf-8")).get("pages", {}).items():
        to = to if isinstance(to, str) else (to.get("to") or "")
        m = re.search(r"[?&]part=([a-z0-9-]+)", to)
        if m:
            parts[m.group(1)] = pages.get(old, ["check", ""])
    return {"pages": dict(sorted(pages.items())), "parts": dict(sorted(parts.items())), "series": SERIES}


def render(doc):
    js = lambda o: json.dumps(o, ensure_ascii=True, separators=(",", ":"))  # noqa: E731
    lines = ["/* jh-post-x-rules.js - generated by scripts/build_x_post_rules.py; do not edit by hand.",
             "   Which charts may go into a public picture (jh-post-x.js): ok / stop / private, with the source or the reason. Not listed = check. */",
             "(function (w) {", "  w.JHPostXRules = {"]
    for k in ("series", "parts", "pages"):
        lines.append("    %s: {" % k)
        lines += ["      %s: %s," % (js(a), js(b)) for a, b in doc[k].items()]
        lines.append("    },")
    lines += ["  };", "})(typeof window !== 'undefined' ? window : this);", ""]
    return "\n".join(lines)


def main(argv):
    text = render(build())
    if "--check" in argv:
        same = OUT.exists() and OUT.read_text(encoding="utf-8") == text
        print("jh-post-x-rules.js is current" if same else "STALE: run python3 scripts/build_x_post_rules.py")
        return 0 if same else 1
    OUT.write_text(text, encoding="utf-8")
    print("wrote %s (%d KB)" % (OUT.name, len(text) // 1024))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

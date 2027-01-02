"""sources - where the market AI's readings come from: the system's engines and banks first, then free public sources."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import csv
import io
import json
import re
import time
import urllib.parse

import numpy as np

import series as Q
import store as S

RISK, PERF = "risk-engine-bank/v1/%s.json.gz", "asset-performance-bank/v2/%s.json.gz"
RESOLVER = "https://justhodl-data-proxy.raafouis.workers.dev"
# id, name, class, bank, symbol, older stand-in (bank, symbol) before the fund existed
ASSETS = [
    ("SPY", "S&P 500", "stocks", "risk", "SPY", ("perf", "^GSPC")), ("QQQ", "Nasdaq 100", "stocks", "risk", "QQQ", ("perf", "^NDX")),
    ("IWM", "US small companies", "stocks", "risk", "IWM", ("perf", "^RUT")), ("EFA", "Developed markets outside the US", "stocks", "risk", "EFA", None),
    ("EEM", "Emerging markets", "stocks", "risk", "EEM", None), ("N225", "Japan (Nikkei 225)", "stocks", "perf", "^N225", None),
    ("GDAXI", "Germany (DAX)", "stocks", "perf", "^GDAXI", None), ("FTSE", "UK (FTSE 100)", "stocks", "perf", "^FTSE", None),
    ("HSI", "Hong Kong (Hang Seng)", "stocks", "perf", "^HSI", None),
    ("XLK", "Technology", "sectors", "risk", "XLK", None), ("XLF", "Financials", "sectors", "risk", "XLF", None),
    ("XLV", "Health care", "sectors", "risk", "XLV", None), ("XLY", "Consumer discretionary", "sectors", "risk", "XLY", None),
    ("XLP", "Consumer staples", "sectors", "risk", "XLP", None), ("XLI", "Industrials", "sectors", "risk", "XLI", None),
    ("XLE", "Energy", "sectors", "risk", "XLE", None), ("XLU", "Utilities", "sectors", "risk", "XLU", None),
    ("XLB", "Materials", "sectors", "risk", "XLB", None), ("SMH", "Semiconductors", "sectors", "risk", "SMH", None),
    ("VNQ", "US real estate", "sectors", "risk", "VNQ", None),
    ("TLT", "Long US Treasuries (20+ years)", "bonds", "risk", "TLT", ("ust", "DGS30")), ("IEF", "US Treasuries (7-10 years)", "bonds", "risk", "IEF", ("ust", "DGS10")),
    ("TIP", "Inflation-protected Treasuries", "bonds", "risk", "TIP", None), ("LQD", "Investment grade company bonds", "bonds", "risk", "LQD", None),
    ("HYG", "High yield bonds", "bonds", "risk", "HYG", None), ("EMB", "Emerging market bonds", "bonds", "risk", "EMB", None),
    ("GOLD", "Gold", "commodities", "perf", "GCUSD", None), ("SILVER", "Silver", "commodities", "perf", "SIUSD", None),
    ("COPPER", "Copper", "commodities", "perf", "HGUSD", None), ("OIL", "Crude oil (WTI)", "commodities", "perf", "CLUSD", None),
    ("NATGAS", "Natural gas", "commodities", "perf", "NGUSD", None), ("DBC", "Commodities basket", "commodities", "risk", "DBC", None),
    ("DXY", "US dollar index", "currencies", "perf", "DX-Y.NYB", None),
    ("BTC", "Bitcoin", "crypto", "risk", "BTCUSD", None), ("ETH", "Ether", "crypto", "risk", "ETHUSD", None)]
DUR = {"DGS30": 17.5, "DGS10": 8.3}
FRED_DAILY = {"DGS3MO": "rates", "DGS2": "rates", "DGS5": "rates", "DGS10": "rates", "DGS30": "rates", "DFII10": "rates", "T10YIE": "rates", "T5YIFR": "rates",
              "DFF": "rates", "DTB3": "rates", "BAA10Y": "credit", "AAA10Y": "credit", "VIXCLS": "volatility", "VXVCLS": "volatility", "DCPF3M": "funding",
              "DCPN3M": "funding", "TEDRATE": "funding", "SOFR": "funding", "IORB": "funding", "EFFR": "funding", "DFEDTAR": "funding", "DFEDTARU": "funding",
              "DTWEXBGS": "rates", "DTWEXM": "rates", "DCOILWTICO": "prices"}
FRED_WEEKLY = {"WALCL": 2, "WTREGEN": 2, "WRESBAL": 2, "WLCFLPCL": 2, "SWPT": 2, "ICSA": 5, "CCSA": 12, "TOTBKCR": 9, "BUSLOANS": 9, "WCURCIR": 2, "GASREGW": 1, "WRMFNS": 9, "DEXJPUS": 7, "DEXCHUS": 7}      # the currencies come out on Mondays for the week before
FRED_VINTAGE = {"PAYEMS": "Jobs", "INDPRO": "Industrial production", "CPIAUCSL": "Consumer prices", "CPILFESL": "Core consumer prices", "RSAFS": "Retail sales",
                "HOUST": "Housing starts", "PERMIT": "Building permits", "M2SL": "Money supply M2", "PCEPILFE": "Core PCE prices", "NEWORDER": "Capital goods orders"}
FRED_VINTAGE_LEVEL = {"UNRATE": "Unemployment rate", "UMCSENT": "Consumer sentiment", "TCU": "Capacity use"}
ICE = {"BAMLH0A0HYM2": "High yield spread", "BAMLH0A3HYC": "CCC spread", "BAMLC0A0CM": "Investment grade spread", "BAMLH0A1HYBB": "BB spread"}
# Left out on purpose: documents whose old months carry today's revised figures (unemployment, manufacturing, industry cycle,
# economic forecasts) and theme heat, whose themes were named later. The same facts come in as first published, from FRED_VINTAGE.
# engine history documents: key, group, extra days before a value counts as known, what its columns are
ENGINES = [
    ("data/quant-tools/history.json", "engines", 1, "Quant tools"), ("data/crisis-scorecard-history.json", "engines", 5, "Crisis score"),
    ("data/alarm-board-history.json", "engines", 3, "Alarm board"), ("data/buy-check/history.json", "engines", 3, "Buy checklist"),
    ("data/smart-money-reads/history.json", "positioning", 4, "Smart money reads"), ("data/carry-trade/history.json", "positioning", 4, "Carry trade"),
    ("data/systematic-flows/history.json", "positioning", 1, "Trend funds"), ("data/warm/finra-margin/history.json", "positioning", 28, "Margin debt"),
    ("data/fed-buying/history.json", "money", 2, "Fed Treasury buying"), ("data/liquidity-history.json", "money", 2, "Liquidity"),
    ("data/repo-lab/history.json", "funding", 2, "Repo"), ("data/fails-to-deliver/market-history.json", "funding", 30, "Failed deliveries"),
    ("data/ciss-sovereign-history.json", "funding", 7, "European stress"), ("data/earnings-growth/history.json", "earnings", 0, "Earnings growth"),
    ("data/regime-board/history.json", "engines", 31, "Regime board"), ("data/regime-verdict/history.json", "engines", 0, "Market regime"),
    ("data/decision-desk/history.json", "engines", 0, "Final decisions"), ("data/combined-score/history.json", "engines", 0, "Combined score"),
    ("data/world-indices/history.json", "world", 1, "World markets"), ("data/em-baskets/history.json", "world", 1, "Emerging markets"),
    ("data/futures-curves/history.json", "world", 31, "Futures curves"), ("data/beta-leaders/series.json", "engines", 1, "High beta and leaders"),
    ("data/warm/world-curves/series.json.gz", "world", 1, "World yield curves"),
    ("data/who-buys/history.json", "insiders", 5, "Who is buying"), ("data/flow-dates/history.json", "engines", 1, "Quarter-end and expiries"),
    ("data/portfolio-engine/history.json", "engines", 1, "Portfolio engine"), ("data/event-desk/history.json", "engines", 1, "Deals"),
    ("data/commodity-monitor/history.json", "world", 1, "Commodities"), ("data/central-banks/history.json", "money", 1, "Central banks"),
    ("data/global-liquidity-history.json", "money", 7, "Global liquidity"), ("data/crowding-board/history.json", "positioning", 1, "Crowding")]

SKIP = {"data/earnings-growth/history.json": ("fields/eps", "fields/margin", "fields/spx", "fields/cov", "fields/n"), "data/regime-board/history.json": ("curves/",),
        "data/decision-desk/history.json": ("sector_lead",), "data/quant-tools/history.json": ("momentum_portfolio", "carry_basket")}


def bank(which, sym):
    d = S.get((RISK if which == "risk" else PERF) % S.quote(sym))
    return [(r[0], r[1]) for r in (d or {}).get("rows") or [] if isinstance(r, (list, tuple)) and len(r) >= 2 and r[1]]


def fred_key():
    return S.secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))


def fred(sid, key, **more):
    q = dict({"series_id": sid, "api_key": key, "file_type": "json", "observation_start": "1985-01-01"}, **more)
    out, off = [], 0
    while True:
        d = json.loads(S.http("https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(dict(q, offset=off)), 90))
        out += d.get("observations") or []
        off += int(d.get("limit") or 100000)
        if off >= int(d.get("count") or 0):
            return out


DIRECT, DIRECT_ON = "data/warm/direct/s/%s.json.gz", True       # justhodl-direct-sources: the same series in its publisher's own file; judged by studies/direct_inputs.py on Dec 25 2026: 0 of 2.78 million readings since 2011 differ, FRED fills in when it is missing


def direct(sid):
    """the publisher's own readings, only while their last comparison with FRED found the same numbers. -> (readings, publisher)"""
    d = S.get(DIRECT % sid) if DIRECT_ON else None
    return ([(a, b) for a, b in d["obs"] if a >= "1985-01-01"], d.get("source")) if d and d.get("ok") and not d.get("rev") and d.get("obs") else ([], None)


def both(sid, key):
    """(Khalid, 2026-12-24: "Keep fred and also get those numbers from their main sources directly".) The publisher's reading for
    every day its file carries, FRED's for the others; either one alone when the other doesn't answer. -> (readings, source)"""
    own, who = direct(sid)
    try:
        f = [(o["date"], float(o["value"])) for o in fred(sid, key) if o["value"] != "."]
    except Exception:  # noqa: BLE001
        if not own or own[0][0] > "1994" and (S.get(DIRECT % sid) or {}).get("short"):
            raise                                                      # the publisher's file alone would cut the past it learns from
        return own, who
    if not own:
        return f, "FRED"
    out = dict(f)
    out.update(own)
    return sorted(out.items()), "%s, FRED beside it" % who


def warehouse(sid):
    d = json.loads(S.http(RESOLVER + "/series?id=" + urllib.parse.quote("FRED:" + sid), 90))
    return [(str(o[0])[:10], o[1]) for o in d.get("obs") or [] if isinstance(o, (list, tuple)) and len(o) > 1 and o[1] is not None]


def ust(pts, dur):
    """a constant-maturity Treasury's total return index from its yield (income plus duration times the change)."""
    out, idx, prev = [], 100.0, None
    for d, y in pts:
        if prev is not None:
            n = max(Q.dn(d) - Q.dn(prev[0]), 1)
            dy = y - prev[1]
            idx *= 1 + prev[1] / 100 * n / 365.0 - dur * dy / 100 + 0.5 * dur * dur * 1.1 * (dy / 100) ** 2
        out.append((d, idx))
        prev = (d, y)
    return out


def splice(new, old):
    """the older stand-in carried up to the first day of the newer series, scaled to meet it."""
    if not new:
        return old
    if not old:
        return new
    first = new[0][0]
    o = [r for r in old if r[0] <= first]
    if not o:
        return new
    k = new[0][1] / o[-1][1]
    return [(d, v * k) for d, v in o if d < first] + new


def clean(pts):
    """days in order, one price a day, a misprint (a day off by over 35% that comes straight back) dropped."""
    d = sorted({str(a)[:10]: float(b) for a, b in pts if b and float(b) > 0}.items())
    out = []
    for i, (a, v) in enumerate(d):
        if 0 < i < len(d) - 1:
            p, n = d[i - 1][1], d[i + 1][1]
            if abs(v / p - 1) > 0.35 and abs(v / n - 1) > 0.35 and abs(n / p - 1) < 0.12:
                continue
        out.append((a, v))
    return out


PLAIN = {"DGS3MO": "3-month Treasury yield", "DGS2": "2-year Treasury yield", "DGS5": "5-year Treasury yield", "DGS10": "10-year Treasury yield", "DGS30": "30-year Treasury yield", "DFII10": "10-year real yield",
         "T10YIE": "Expected inflation, 10 years", "T5YIFR": "Expected inflation, 5 years from now", "DFF": "Fed funds rate", "DTB3": "3-month bill rate", "BAA10Y": "Baa company bond spread", "AAA10Y": "Aaa company bond spread",
         "VIXCLS": "VIX", "VXVCLS": "3-month VIX", "DCPF3M": "Bank commercial paper rate", "DCPN3M": "Company commercial paper rate", "TEDRATE": "TED spread", "SOFR": "Overnight repo rate (SOFR)", "IORB": "Fed's rate on reserves",
         "EFFR": "Effective fed funds rate", "DFEDTAR": "Fed target rate", "DFEDTARU": "Fed target rate, top", "DTWEXBGS": "Broad dollar index", "DTWEXM": "Major currencies dollar index", "DCOILWTICO": "Oil price (WTI)",
         "WALCL": "Fed balance sheet", "WTREGEN": "Treasury's cash at the Fed", "WRESBAL": "Bank reserves", "WLCFLPCL": "Discount window loans", "SWPT": "Fed dollar swap lines", "ICSA": "New jobless claims", "CCSA": "Continued jobless claims",
         "TOTBKCR": "Bank credit", "BUSLOANS": "Business loans", "WCURCIR": "Cash in circulation", "GASREGW": "Gasoline price", "WRMFNS": "Retail money market funds", "DEXJPUS": "The dollar in yen", "DEXCHUS": "The dollar in yuan"}
REPO = {"gap": "Repo rate over the Fed's rate on reserves", "rate": "Repo rate", "target": "Fed's target", "vol": "money behind SOFR", "tri": "Tri-party repo, amount", "dvp": "Cleared bilateral repo, amount", "gcfv": "Dealer to dealer repo, amount",
        "gcf": "Dealer to dealer repo rate", "rrp": "Cash parked at the Fed", "tail": "Repo rate, highest 1% of trades", "bill": "1-month bill rate", "ca": "Canada's repo gap", "uk": "UK repo gap", "effr": "Effective fed funds rate",
        "iorb": "Fed's rate on reserves", "dw": "Discount window loans", "sw": "Fed dollar swap lines", "fed": "Fed repo lending", "sl": "Fed securities lending", "ft": "Failed Treasury deliveries", "fm": "Failed mortgage bond deliveries"}
GOODS = {"GC": "gold", "SI": "silver", "HG": "copper", "CL": "crude oil", "BZ": "Brent oil", "NG": "natural gas", "RB": "gasoline", "HO": "heating oil", "ZR": "rice", "ZC": "corn", "ZS": "soybeans", "ZW": "wheat", "KE": "Kansas wheat",
         "PL": "platinum", "PA": "palladium", "SB": "sugar", "KC": "coffee", "CC": "cocoa", "CT": "cotton", "LE": "live cattle", "HE": "hogs", "GF": "feeder cattle", "ALI": "aluminum", "LB": "lumber", "ZO": "oats", "ZL": "soybean oil",
         "ZM": "soybean meal", "OJ": "orange juice", "DC": "milk", "MGC": "small gold contract", "SIL": "small silver contract"}
NOISE = {"series", "cols", "col", "v", "fields", "history", "data", "values", "spark", "weekly", "daily", "monthly", "blocks", "topics", "rules", "measures", "y"}


def plain(doc, path, label):
    """an engine's column in words: the name the engine itself gives it, else its address with the plumbing taken out."""
    x, nm = doc, None
    for k in path:
        x = x.get(k) if isinstance(x, dict) else None
        if isinstance(x, dict):
            nm = next((x[q] for q in ("name", "label", "title") if isinstance(x.get(q), str) and x[q]), nm)
    if nm:
        return "%s: %s" % (label, nm)
    w = [p for p in path if p not in NOISE and not p.isdigit()]
    t = " ".join(w).replace("_", " ").replace("/", " ")
    t = re.sub(r"\b([A-Z]{2,3})US[DX]\b", lambda m: GOODS.get(m.group(1), m.group(0)), t)
    return "%s: %s" % (label, t or "main line") if t.lower() != label.lower() else label


def load(log=print):
    """-> (series {id: Series}, prices {asset id: [(day, close)]}, notes [what could not be read])."""
    out, notes, prices = {}, [], {}
    key = fred_key()

    def add(sid, group, name, source, pts, lag=0, kind="level"):
        s = Q.Series(sid, group, name, source, pts, lag, kind)
        if len(s.t) >= 60:
            out[sid] = s
        else:
            notes.append("%s: %d readings" % (sid, len(s.t)))

    def one(job):
        t0 = time.time()
        try:
            return job, job[1](), time.time() - t0
        except Exception as ex:  # noqa: BLE001
            return job, ex, time.time() - t0

    fjobs = [(("d", s), lambda s=s: both(s, key)) for s in FRED_DAILY]
    fjobs += [(("w", s), lambda s=s: both(s, key)) for s in FRED_WEEKLY]
    fjobs += [(("v", s), lambda s=s: [(o["date"], o["realtime_start"], o["realtime_end"], float(o["value"])) for o in
                                     fred(s, key, realtime_start="1994-01-01", realtime_end="9999-12-31", observation_start="1992-01-01") if o["value"] != "."])
              for s in list(FRED_VINTAGE) + list(FRED_VINTAGE_LEVEL)]
    ojobs = [(("ice", s), lambda s=s: warehouse(s)) for s in ICE] + [(("eng", k), lambda k=k: S.get(k)) for k in [e[0] for e in ENGINES] + ["data/auction-lab/history.json"]]
    need = {(a[3], a[4]) for a in ASSETS} | {a[5] for a in ASSETS if a[5] and a[5][0] != "ust"}
    ojobs += [(("bank",) + n, lambda n=n: bank(*n)) for n in sorted(need)]
    got = {}
    with ThreadPoolExecutor(3) as a, ThreadPoolExecutor(12) as b:
        for r in list(a.map(one, fjobs)) + list(b.map(one, ojobs)):
            (k, _), v, sec = r
            got[k] = v
            if isinstance(v, Exception) or not v:
                notes.append("%s: %s" % ("/".join(k), type(v).__name__ if isinstance(v, Exception) else "nothing"))
                got[k] = None
    F = {}
    for s, g in FRED_DAILY.items():
        p = got.get(("d", s))
        if p:
            F[s] = p[0]
            add("fred:" + s, g, PLAIN[s], p[1], F[s], 1)
    for s, lag in FRED_WEEKLY.items():
        p = got.get(("w", s))
        if p:
            F[s] = p[0]
            add("fred:" + s, "macro" if s in ("ICSA", "CCSA", "GASREGW") else "rates" if s in ("DEXJPUS", "DEXCHUS") else "money", PLAIN[s], p[1], F[s], lag, "price" if s not in ("SWPT", "WLCFLPCL") else "level")
    for s, name in FRED_VINTAGE.items():
        p = got.get(("v", s))
        if p:
            for m, w in ((3, "3-month change"), (12, "change on a year")):
                add("fred:%s:%dm" % (s, m), "macro", "%s, %s (as first known)" % (name, w), "FRED vintages", Q.vintage_growth(p, m), 1)
    for s, name in FRED_VINTAGE_LEVEL.items():
        p = got.get(("v", s))
        if p:
            add("fred:%s:12m" % s, "macro", name + ", change on a year (as first known)", "FRED vintages", Q.vintage_growth(p, 12, False), 1)
            add("fred:%s:3m" % s, "macro", name + ", 3-month change (as first known)", "FRED vintages", Q.vintage_growth(p, 3, False), 1)
    for s, name in ICE.items():
        if got.get(("ice", s)):
            add("ice:" + s, "credit", name, "ICE BofA (FRED)", got[("ice", s)], 1)
    # spreads the desks watch
    def gap(sid, group, name, a, b, start=None):
        if a in F and b in F:
            y = dict(F[b])
            add(sid, group, name, "FRED", [(d, v - y[d]) for d, v in F[a] if d in y and (not start or d >= start)], 1)
    gap("gap:10y3m", "rates", "10-year minus 3-month Treasury yield", "DGS10", "DGS3MO")
    gap("gap:10y2y", "rates", "10-year minus 2-year Treasury yield", "DGS10", "DGS2")
    gap("gap:30y5y", "rates", "30-year minus 5-year Treasury yield", "DGS30", "DGS5")
    gap("gap:cp_bill", "funding", "3-month bank commercial paper minus the 3-month bill", "DCPF3M", "DTB3")
    gap("gap:vix_term", "volatility", "VIX minus the 3-month VIX", "VIXCLS", "VXVCLS")
    gap("gap:sofr_iorb", "funding", "Overnight repo rate minus the Fed's rate on reserves", "SOFR", "IORB")
    for r in ASSETS:
        p = got.get(("bank", r[3], r[4])) or []
        old = r[5]
        if old:
            o = ust(F[old[1]], DUR[old[1]]) if old[0] == "ust" and old[1] in F else got.get(("bank",) + old) or []
            p = splice(clean(p), clean(o))
        p = clean(p)
        if len(p) > 500:
            prices[r[0]] = p
            add("px:" + r[0], "prices", r[1], "FMP daily closes", p, 0, "price")
        else:
            notes.append("asset %s: %d closes" % (r[0], len(p)))
    if "SPY" in prices and "VIXCLS" in F:                # how the S&P 500 has been swinging: the obvious thing to know before guessing its next swings
        p = prices["SPY"]
        t, lr = [a for a, _ in p], np.append(0, np.diff(np.log([b for _, b in p])))
        c = np.append(0, np.cumsum(lr * lr))
        rv = {n: np.sqrt((c[n + 1:] - c[1:-n]) / n * 252) * 100 for n in (20, 252)}
        s20 = dict(zip(t[20:], rv[20]))
        add("calc:swings", "volatility", "S&P 500 swings, last 20 days", "worked out from daily closes", list(s20.items()))
        add("calc:swings_year", "volatility", "S&P 500 swings, last 20 days against the last year", "worked out from daily closes", [(d, float(np.log(s20[d] / y))) for d, y in zip(t[252:], rv[252]) if s20[d] > 0])
        add("calc:vix_over_swings", "volatility", "VIX against the S&P 500's latest swings", "worked out from daily closes", [(d, float(np.log(v / s20[d]))) for d, v in F["VIXCLS"] if s20.get(d)], 1)
    for k, group, lag, label in ENGINES:
        d = got.get(("eng", k))
        if not d:
            continue
        n = 0
        if "repo-lab" in k:                              # kept as day steps: first day, gaps, values
            for c, x in (d.get("series") or {}).items():
                if c not in ("SPX", "size", "spare") and x.get("v"):
                    t = [x["d0"]]
                    for g in x["gap"]:
                        t.append(t[-1] + g)
                    add("repo:" + c, "funding", REPO.get(c, "Repo: " + c), k, list(zip(t, x["v"])), 2)
            continue
        for path, pts in Q.harvest(d):
            nm = "/".join(path)
            if Q.HINDSIGHT.search(nm) or len(pts) < 150 or any(x in nm for x in SKIP.get(k, ())):
                continue
            first, last = min(p[0] for p in pts), max(p[0] for p in pts)
            if first[:4] > "2009" or last < "2026-06":
                continue
            sid = "eng:%s:%s" % (k.replace("data/", "").replace(".json", "").replace(".gz", ""), nm)
            add(sid[:150], group, plain(d, path, label), k, pts, lag)
            n += 1
        log("%s -> %d columns" % (k, n))
    a = got.get(("eng", "data/auction-lab/history.json"))
    if a and a.get("cols"):
        c = a["cols"]
        for f, name in (("zs", "spread of winning bids against its past"), ("cov", "bids per dollar sold")):
            day = {}
            for d, v in zip(c["d"], c.get(f) or []):
                if isinstance(v, (int, float)):
                    day.setdefault(str(d)[:10] if not isinstance(d, int) else Q.ds(d), []).append(v)
            pts = sorted((d, sum(v) / len(v)) for d, v in day.items())
            run = [(pts[i][0], sum(x[1] for x in pts[max(0, i - 15):i + 1]) / len(pts[max(0, i - 15):i + 1])) for i in range(15, len(pts))]
            add("auction:" + f, "funding", "Treasury auctions: " + name, "data/auction-lab/history.json", run, 1)
    log("%d series, %d assets, %d notes" % (len(out), len(prices), len(notes)))
    return out, prices, notes

"""bc_screen - the screener: every US stock and plain ETF the campaign scan reads, and a list of asset-class markets, through Khalid's
asset rules (bc_rules), with the market gate on top.

Bars: the Polygon EOD bank (every US stock and ETF since 2021-08-26), repaired the way the campaign scan repairs them (the leaders
engine's own tape module: the instrument's own history, splits the bank left unadjusted rebased). The all-time high comes from the FMP
full-history warehouse when it holds the symbol (and from the bank's own history otherwise, said on the row). Sector: the factor book's
sector and its Select Sector SPDR fund; the fund's leaders are the leaders engine's leaders in that sector, largest first. Money in:
the ETF universe engine's look-through flow into each stock (or the fund's own flow). Asset classes: Yahoo's daily history.
"""
from __future__ import annotations

import gzip
import json
import re
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone

import bc_rules as R
import bc_tech as T

BANK = "data/warm/polygon-full/eod/"
MANIFEST = BANK + "manifest.json"
FMP_WH = "data/warm/fmp/historical-price-eod-full/%s.json.gz"
TV_BANK = "data/warm/tv-bars/universe/US__%s.json.gz"
THEME_LOOKUP = "data/theme-heat/lookup.json"
THEME_HIST = "data/theme-heat/history.json"
ATH_CACHE = "data/buy-check/_older-highs.json"
MIN_DV = 2_000_000          # 20-session average dollar volume a name must trade to be screened
MIN_SESSIONS = 220
STALE_DAYS = 6
THREADS = 32
SECTOR_ETF = {"Technology": "XLK", "Financial Services": "XLF", "Healthcare": "XLV", "Energy": "XLE", "Industrials": "XLI", "Consumer Cyclical": "XLY",
              "Consumer Defensive": "XLP", "Utilities": "XLU", "Real Estate": "XLRE", "Basic Materials": "XLB", "Communication Services": "XLC"}
NOT_COMMON_SUFFIX = re.compile(r"-(R|RI|RT|RW|WS|WT|W|U|UN|CVR)$")
GEARED_RX = re.compile(r"\b(\d(\.\d+)?x|ultrapro|ultrashort|inverse|leveraged|bull|bear)\b|\bultra\b(?![\s-]*short)"
                       r"|(?<!long/)(?<!long-)(?<!long )\bshort\b(?![\s-]*(term|duration|maturity|dated|income|bond|treasury|treasuries|muni|municipal|corporate|credit|high yield muni))"
                       r"|\bvix\b|volatility premium|\bdouble (long|short)\b|\btriple\b", re.I)
# funds that pay their price out as income: far under their high by design, so neither the fallen-price rule nor the softer read fits
PAYOUT_RX = re.compile(r"option income|covered call|buy-?write|yieldmax|weekly ?pay|premium income|(enhanced|high|boosted).{0,20}\bincome\b|0dte|superdividend", re.I)
NOT_COMMON_NAME = re.compile(r"\bnotes?\b.{0,12}\bdue\b|\b(senior|subordinated|junior) (sub\w* )?notes?\b|debenture|preferred(?! (bank|apartment))|\bseries \d|\bpfd\b|\d(\.\d+)?\s?%", re.I)
# asset classes: (Yahoo symbol, name, class) - the S&P 500 is always first
ASSETS = [("^GSPC", "S&P 500", "US stocks"), ("^NDX", "Nasdaq 100", "US stocks"), ("^RUT", "Russell 2000", "US stocks"), ("^DJI", "Dow Jones Industrial Average", "US stocks"),
          ("^STOXX50E", "Euro Stoxx 50", "World stocks"), ("^N225", "Nikkei 225", "World stocks"), ("^HSI", "Hang Seng", "World stocks"), ("^BVSP", "Bovespa (Brazil)", "World stocks"),
          ("EEM", "Emerging markets (MSCI EM fund)", "World stocks"),
          ("TLT", "Long US Treasuries (20+ years)", "Bonds"), ("IEF", "US Treasuries 7-10 years", "Bonds"), ("HYG", "US high yield bonds", "Bonds"), ("LQD", "US investment grade bonds", "Bonds"),
          ("EMB", "Emerging market bonds", "Bonds"), ("GC=F", "Gold", "Commodities"), ("SI=F", "Silver", "Commodities"), ("CL=F", "Crude oil (WTI)", "Commodities"),
          ("NG=F", "Natural gas", "Commodities"), ("HG=F", "Copper", "Commodities"), ("ZC=F", "Corn", "Commodities"), ("ZW=F", "Wheat", "Commodities"), ("PL=F", "Platinum", "Commodities"),
          ("EURUSD=X", "Euro in dollars", "Currencies"), ("JPY=X", "Dollar in yen", "Currencies"), ("GBPUSD=X", "Pound in dollars", "Currencies"), ("AUDUSD=X", "Australian dollar in dollars", "Currencies"),
          ("BTC-USD", "Bitcoin", "Crypto"), ("ETH-USD", "Ether", "Crypto"), ("SOL-USD", "Solana", "Crypto"), ("XRP-USD", "XRP", "Crypto"), ("VNQ", "US real estate (REITs)", "Real estate")]
TEST_UNIVERSE = ["AAPL", "MSFT", "AMZN", "NVDA", "GOOGL", "META", "JPM", "JNJ", "XOM", "PG", "KO", "PEP", "WMT", "HD", "MRK", "PFE", "INTC", "CSCO", "ORCL", "IBM",
                 "BAC", "C", "WFC", "GS", "MS", "AXP", "CVX", "COP", "SLB", "HAL", "CAT", "DE", "MMM", "GE", "HON", "BA", "LMT", "RTX", "UNH", "ABT", "AMGN", "BMY",
                 "LLY", "MDT", "TXN", "QCOM", "ADBE", "AMD", "MU", "AMAT", "NKE", "MCD", "SBUX", "DIS", "CMCSA", "T", "VZ", "F", "GM", "UPS", "FDX", "LOW", "TGT",
                 "COST", "CL", "KMB", "MO", "MDLZ", "GIS", "DUK", "SO", "NEE", "D", "AEP", "SPG", "AMT", "BK", "USB", "PNC", "SCHW", "BLK", "MET", "AIG", "ALL",
                 "TRV", "CB", "EMR", "ITW", "ETN", "PH", "NOC", "GD", "DHR", "TMO", "SYK", "BDX", "ADP", "PAYX", "AAPL"]


def get(client, key):
    try:
        raw = client.get_object(Bucket="justhodl-dashboard-live", Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    try:
        return json.loads(raw)
    except Exception:  # noqa: BLE001
        return None


def num(v):
    return float(v) if isinstance(v, (int, float)) and not isinstance(v, bool) and v == v else None


def canon(sym):
    return str(sym or "").upper().strip().replace("-", ".")


def kind_of(r):
    """'stock' for a listed common stock, 'etf' for a plain ETF (the campaign scan's own rule), else None."""
    sym = str(r.get("symbol") or "").upper()
    if not sym or r.get("is_otc"):
        return None
    if r.get("is_etf"):
        return None if GEARED_RX.search(str(r.get("name") or "")) else "etf"
    if r.get("is_common") is not True or r.get("is_fund") or r.get("is_preferred") or r.get("is_warrant_unit") or r.get("is_shell") or r.get("is_debt_or_structured"):
        return None
    return None if NOT_COMMON_SUFFIX.search(sym) or NOT_COMMON_NAME.search(str(r.get("name") or "")) else "stock"


def bank_key(t):
    return BANK + "".join(ch if (ch.isalnum() or ch in "._-^") else "_" for ch in str(t).upper())[:80] + ".json.gz"


def day_of(t):
    """a bank row's New York date (the bank's own rule: polygon_bankfirst._row_date)."""
    if isinstance(t, (int, float)):
        import polygon_bankfirst
        return polygon_bankfirst._row_date(t).isoformat()
    return str(t)[:10]


def bank_bars(client, t, ipo=None):
    """the bank's bars for t, repaired like the campaign scan (own history, unadjusted splits rebased): chart bars, oldest first."""
    import leaders_tape as LT
    doc = get(client, bank_key(t))
    raw = []
    for r in (doc or {}).get("rows") or []:
        if not isinstance(r, list) or len(r) < 6 or r[0] is None or r[4] is None:
            continue
        b = {k: v for k, v in zip(("o", "h", "l", "c", "v"), r[1:6]) if v is not None}
        b["date"] = day_of(r[0])
        raw.append(b)
    if not raw:
        return []
    own, _ = LT.own_history(raw, ipo)
    bars, _ = LT.rebase(own, [], [])
    out = []
    for b in bars:
        try:
            o, h, l, c = float(b.get("o", b["c"])), float(b.get("h", b["c"])), float(b.get("l", b["c"])), float(b["c"])
        except (TypeError, ValueError, KeyError):
            continue
        if not (c > 0 and o > 0 and l > 0 and h >= l):
            continue
        out.append({"time": int(datetime.fromisoformat(b["date"]).replace(tzinfo=timezone.utc).timestamp()), "open": o, "high": max(h, o, c), "low": min(l, o, c),
                    "close": c, "volume": float(b.get("v") or 0)})
    return out


def wh_bars(client, t):
    """the FMP full-history warehouse's bars for t (oldest first), or []."""
    rows = get(client, FMP_WH % urllib.parse.quote(t, safe=""))
    if isinstance(rows, dict):
        rows = rows.get("historical") or rows.get("rows") or rows.get("data") or []
    out = []
    for x in rows or []:
        if not isinstance(x, dict):
            continue
        c = num(x.get("close") if x.get("close") is not None else x.get("price"))
        if not c or c <= 0 or not x.get("date"):
            continue
        o, h, l = num(x.get("open")) or c, num(x.get("high")) or c, num(x.get("low")) or c
        out.append({"time": int(datetime.fromisoformat(str(x["date"])[:10]).replace(tzinfo=timezone.utc).timestamp()), "open": o, "high": max(h, o, c),
                    "low": min(l, o, c) if l > 0 else min(o, c), "close": c, "volume": num(x.get("volume")) or 0})
    out.sort(key=lambda b: b["time"])
    dedup = []
    for b in out:
        if dedup and dedup[-1]["time"] == b["time"]:
            dedup[-1] = b
        else:
            dedup.append(b)
    return dedup


def tv_bars(client, t):
    """the chart bank's daily bars for t (split-adjusted, from the 1990s for many names; oldest first), or []."""
    doc = get(client, TV_BANK % t.replace(".", "-"))
    out = []
    for r in (doc or {}).get("bars") or []:
        if not isinstance(r, (list, tuple)) or len(r) < 5:
            continue
        o, h, l, c = (num(x) for x in r[1:5])
        if not c or c <= 0:
            continue
        o = o or c
        out.append({"time": int(datetime.fromtimestamp(int(r[0]), tz=timezone.utc).replace(hour=0, minute=0, second=0).timestamp()), "open": o,
                    "high": max(h or c, o, c), "low": min(l, o, c) if l and l > 0 else min(o, c), "close": c, "volume": num(r[5]) if len(r) > 5 else 0})
    out.sort(key=lambda b: b["time"])
    dedup = []
    for b in out:
        if dedup and dedup[-1]["time"] == b["time"]:
            dedup[-1] = b
        else:
            dedup.append(b)
    return dedup


def test_universe(client):
    """long daily histories for the asset-rule record: the chart bank's bars of 100 large US companies (often from the
    1990s), else the FMP warehouse's copy (from December 2006)."""
    def best(s):
        a = tv_bars(client, s)
        if len(a) > 4000:
            return a
        b = wh_bars(client, s)
        return a if len(a) >= len(b) else b
    out = {}
    with ThreadPoolExecutor(max_workers=16) as ex:
        for t, b in zip(TEST_UNIVERSE, ex.map(best, TEST_UNIVERSE)):
            if len(b) > 2000:
                out[t] = b
    return out


def flows_index(stocks_doc, funds_doc):
    """{TICKER: (usd, basis)} from the ETF universe engine's stocks table (look-through flow) and funds table (own flow)."""
    out = {}
    for doc, kind in ((stocks_doc, "stock"), (funds_doc, "fund")):
        if not isinstance(doc, dict):
            continue
        cols = doc.get("columns") or []
        rows = doc.get("rows") or []
        ci = {c: i for i, c in enumerate(cols)}
        tk = next((ci[c] for c in ("ticker", "symbol", "fund", "t") if c in ci), None)
        pick = None
        for c in ("lt20", "w20", "flow_1m_usd", "flow_21d_usd", "lookthrough_flow_1m_usd", "look_through_flow_1m", "flow_1m", "net_flow_1m_usd", "flow_month_usd",
                  "flow_20d_usd", "flows_1m", "flow_5d_usd", "flow_1w_usd"):
            if c in ci:
                pick = c
                break
        if tk is None or pick is None:
            continue
        basis = "the last 20 sessions" if pick in ("lt20", "w20") else "the last month" if ("1m" in pick or "21d" in pick or "20d" in pick or "month" in pick) else "the last week"
        for r in rows:
            try:
                v = num(r[ci[pick]])
                if v is not None:
                    out[canon(r[tk])] = (v, basis, kind)
            except (IndexError, TypeError):
                pass
    return out


def theme_index(client):
    """{TICKER: {"heat", "theme_name", "theme_heat", "state"}} from the hottest themes engine's lookup, or {}."""
    doc = get(client, THEME_LOOKUP) or {}
    cols = doc.get("columns") or ["heat", "theme", "theme_heat", "theme_state"]
    ci = {c: i for i, c in enumerate(cols)}
    names = {k: (v[0] if isinstance(v, list) and v else k) for k, v in (doc.get("themes") or {}).items()}
    out = {}
    for t, row in (doc.get("tickers") or {}).items():
        try:
            g = lambda c: row[ci[c]] if c in ci and ci[c] < len(row) else None  # noqa: E731
            out[canon(t)] = {"heat": num(g("heat")), "theme_id": g("theme"), "theme_name": names.get(g("theme")), "theme_heat": num(g("theme_heat")),
                             "state": g("theme_state")}
        except (TypeError, KeyError):
            pass
    return out


def theme_history(client, idx):
    """{TICKER: {"YYYY-MM": theme heat}} for the history test: each ticker's theme today and that theme's monthly heat since 1996
    (price and volume only; today's theme membership, so a stock that joined a theme late reads it back in time)."""
    doc = get(client, THEME_HIST) or {}
    th = doc.get("themes") or {}
    heat = {k: {str(m): v for m, v in (x.get("heat") or [])} for k, x in th.items()}
    names = {k: x.get("name") for k, x in th.items()}
    return {t: {"name": names.get(v["theme_id"]), "heat": heat.get(v["theme_id"]) or {}} for t, v in idx.items() if v.get("theme_id") in heat}


def older_high(client, t, b, ipo, cache, may_read):
    """{"high", "since"}: the highest price before the bank's first bar, on today's share count, or None. Read once from the
    FMP full history and kept as [high, first day, bank's first day, the bank's close that day]: an old high never moves, only its
    share basis does, so a later split rescales it by the bank's own close on that day."""
    day = lambda x: datetime.fromtimestamp(x["time"], tz=timezone.utc).date().isoformat()  # noqa: E731
    d0, held = day(b[0]), cache.get(t)
    if held and held[0] is None and held[2] == d0:
        return None                                    # looked before: nothing older than the bank
    if held and held[0] is not None:
        at = next((x["close"] for x in b[:400] if day(x) == held[2]), None)
        if at:
            return {"high": held[0] * at / held[3], "since": held[1]}
    if not may_read:
        return None
    old = [x for x in wh_bars(client, t) if not ipo or day(x) >= ipo]
    join = next((x for x in old if day(x) == d0), None)
    prior = [x for x in old if day(x) < d0]
    if not join or not prior:
        cache[t] = [None, None, d0, b[0]["close"]]
        return None
    k = b[0]["close"] / join["close"]                  # the history's share basis onto the bank's
    cache[t] = [max(x["high"] for x in prior) * k, day(prior[0]), d0, b[0]["close"]]
    return {"high": cache[t][0], "since": cache[t][1]}


def build(client, M, live_rules, gate, now, deadline=None, lean=None, lean_rules=None, put=None):
    """the screener document and notes. put(client, key, obj) keeps the older highs already read (None: nothing is written)."""
    t0 = time.time()
    spx_b = M.spx.b if M and getattr(M, "spx", None) else []
    deadline = deadline or (t0 + 700)
    notes = []
    try:
        import bank_enrich
        book = bank_enrich.rows(fields=["mcap", "dollar_vol_20d", "ipo_date", "sector", "industry"])
    except Exception as e:  # noqa: BLE001
        book = []
        notes.append("factor book not read (%s)" % type(e).__name__)
    uni = {}
    for r in book or []:
        k = kind_of(r)
        dv = num(r.get("dollar_vol_20d"))
        if not k or dv is None or dv < MIN_DV:
            continue
        t = canon(r.get("symbol"))
        uni.setdefault(t, {"t": t, "name": r.get("name"), "kind": k, "sector": r.get("sector"), "mcap": num(r.get("mcap")), "dv": dv,
                           "ipo": str(r.get("ipo_date"))[:10] if r.get("ipo_date") else None})
    # one line per company: of two share classes with the same name, the one that trades more
    by_name = {}
    for m in uni.values():
        if m["kind"] == "stock" and m.get("name"):
            by_name.setdefault(" ".join(str(m["name"]).lower().split()), []).append(m)
    for ms in by_name.values():
        for m in sorted(ms, key=lambda m: -m["dv"])[1:]:
            uni.pop(m["t"], None)
    order = get(client, "data/stock-order.json") or {}
    leaders = {canon(x) for x in order.get("leaders") or []}
    themes = theme_index(client)
    if not themes:
        notes.append("theme heat not read: the theme rule is left unanswered")
    funds_doc = get(client, "data/etf-universe/funds.json")
    fl = flows_index(get(client, "data/etf-universe/stocks.json"), funds_doc)
    # a fund's own focus (Information Technology, US large caps...) in place of the company sector the factor book gives it
    try:
        fc = funds_doc["columns"]
        ti, fi, ci_ = fc.index("t"), fc.index("focus"), fc.index("cat")
        focus = {canon(r[ti]): (r[fi] or r[ci_]) for r in funds_doc["rows"] if r[ti]}
    except Exception:  # noqa: BLE001
        focus = {}
    for m in uni.values():
        if m["kind"] == "etf":
            m["sector"] = focus.get(m["t"]) or "Fund"
    if not fl:
        notes.append("ETF universe flows not read: the money-in rule is left unanswered")
    # sector funds and their leaders, from the bank
    sec_info = {}
    for sec, etf in SECTOR_ETF.items():
        b = bank_bars(client, etf)
        tr = R.big_trend(b)["dir"] if len(b) > 300 else None
        lead = sorted([m for m in uni.values() if m["kind"] == "stock" and m["sector"] == sec and m["t"] in leaders], key=lambda m: -(m["mcap"] or 0))[:5]
        L = []
        for m in lead:
            lb = bank_bars(client, m["t"], m["ipo"])
            if len(lb) > 300:
                L.append([m["t"], R.big_trend(lb)["dir"]])
        sec_info[sec] = {"etf": etf, "dir": tr, "leaders": L}
    cache = dict(get(client, ATH_CACHE) or {})
    n_cache = len(cache)
    rows, status = [], {}
    cols = R.REQUIRED + R.PREFERRED

    def one(t):
        if time.time() > deadline:
            return t, "timeout", None
        m = uni[t]
        try:
            b = bank_bars(client, t, m["ipo"])
        except Exception as e:  # noqa: BLE001
            return t, "error:" + type(e).__name__, None
        if len(b) < MIN_SESSIONS:
            return t, "short", None
        age = (now.date() - datetime.fromtimestamp(b[-1]["time"], tz=timezone.utc).date()).days
        if age > STALE_DAYS:
            return t, "stale", None
        ctx = {"sector": sec_info.get(m["sector"]) if m["kind"] == "stock" else None, "spx": spx_b, "theme": themes.get(t)}
        if m["kind"] == "etf":
            ctx["sector"] = {"etf": t, "dir": R.big_trend(b)["dir"], "leaders": []}
        f = fl.get(t)
        ctx["flow"] = {"usd": f[0], "basis": f[1], "via": f[2]} if f else None
        rules = R.asset_rules(b, ctx)
        ok = {x["id"]: x["ok"] for x in rules}
        # the all-time high over the whole listed history, not the bank's own five years
        hi = older_high(client, t, b, m["ipo"], cache, time.time() < deadline - 150 or all(ok.get(k) is not False for k in ("own", "base", "tech")))
        if hi:
            ctx["ath"] = hi
            rules = R.asset_rules(b, ctx)
            ok = {x["id"]: x["ok"] for x in rules}
        return t, "read", (m, b, rules, ok)

    with ThreadPoolExecutor(max_workers=THREADS) as ex:
        for t, st, got in ex.map(one, sorted(uni)):
            status[st] = status.get(st, 0) + 1
            if not got:
                continue
            m, b, rules, ok = got
            v = R.verdict(rules)
            rows.append(row_of(m["t"], m.get("name"), m["kind"], m.get("sector"), m.get("mcap"), m["t"] in leaders, b, rules, ok, v))
    if put and len(cache) != n_cache:
        put(client, ATH_CACHE, cache)
    if status.get("timeout"):
        notes.append("%d symbols not read before the time limit" % status["timeout"])
    # asset classes
    for sym, name, cls in ASSETS:
        if time.time() > deadline:
            notes.append("asset classes cut short by the time limit")
            break
        try:
            from lambda_function import yahoo_bars
            b = yahoo_bars(sym)
        except Exception as e:  # noqa: BLE001
            notes.append("Yahoo %s not read (%s)" % (sym, type(e).__name__))
            continue
        if len(b) < MIN_SESSIONS:
            continue
        if (now.date() - datetime.fromtimestamp(b[-1]["time"], tz=timezone.utc).date()).days > STALE_DAYS + 4:    # long holidays abroad
            notes.append("%s stopped trading on %s: left out" % (name, datetime.fromtimestamp(b[-1]["time"], tz=timezone.utc).date().isoformat()))
            continue
        ctx = {"sector": {"etf": sym, "dir": R.big_trend(b)["dir"], "leaders": []}, "flow": None, "spx": spx_b, "theme": themes.get(canon(sym))}
        rules = R.asset_rules(b, ctx)
        ok = {x["id"]: x["ok"] for x in rules}
        rows.append(row_of(sym, name, "asset", cls, None, sym == "^GSPC", b, rules, ok, R.verdict(rules)))
    # leaders and the S&P 500 first: the S&P 500, then names that fit every rule, then by rules passed, leaders first, largest first
    def key(r):
        return (0 if r["sym"] in ("^GSPC", "SPY") else 1, 0 if r["fits"] else 1, -r["pass"], 0 if r["leader"] else 1, -(r["mcap"] or 0))
    rows.sort(key=key)
    # the softer read: the asset leans good when at least half of the asset rules that beat the test stocks in 1996-2010 pass;
    # a lean buy also needs the market's lean score on
    lr = [k for k in (lean_rules or []) if k in R.REQUIRED + R.PREFERRED]
    mkt_on = bool((lean or {}).get("on"))
    for r in rows:
        rd = [r["ok"].get(k) for k in lr if r["ok"].get(k) is not None]
        good = bool(rd) and sum(1 for v in rd if v) * 2 >= len(rd)
        if r["kind"] != "stock":                       # the record is on stocks: a fund or market needs two passes, never one alone
            good = good and sum(1 for v in rd if v) >= 2 and not PAYOUT_RX.search(str(r.get("name") or ""))
        r["lean"] = "lean buy" if good and mkt_on else ("good, market leans wait" if good else "lean wait")
    fits = [r for r in rows if r["fits"]]
    one_away = [r for r in rows if not r["fits"] and r["fail"] == 1]
    head = {"as_of": now.date().isoformat(), "screened": len(rows), "stocks": sum(1 for r in rows if r["kind"] == "stock"), "etfs": sum(1 for r in rows if r["kind"] == "etf"),
            "assets": sum(1 for r in rows if r["kind"] == "asset"), "fits": len(fits), "one_away": len(one_away), "gate_open": gate["open"],
            "gate_failed": gate["failed"], "buy_now": len(fits) if gate["open"] else 0, "top": [r["sym"] for r in fits[:12]],
            "near": [r["sym"] for r in one_away[:12]], "status": status, "seconds": round(time.time() - t0, 1),
            "pass_counts": {c: sum(1 for r in rows if r["ok"].get(c) is True) for c in cols},
            "lean": {"market": lean, "asset_rules": lr, "lean_buy": sum(1 for r in rows if r["lean"] == "lean buy"),
                     "asset_good": sum(1 for r in rows if r["lean"] != "lean wait"),
                     "top": [r["sym"] for r in rows if r["lean"] != "lean wait"][:12]}}
    return {"schema": "buy-screener.v1", "generated_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "head": head, "rules": cols,
            "labels": {c: R.LABELS[c] for c in cols}, "sectors": sec_info, "rows": rows, "notes": notes}, notes


def row_of(sym, name, kind, sector, mcap, leader, b, rules, ok, v):
    by = {x["id"]: x for x in rules}
    keep_why = v["fail"] <= 2 or sym in ("^GSPC", "SPY") or leader
    return {"sym": sym, "name": name, "kind": kind, "sector": sector, "mcap": mcap, "leader": bool(leader), "px": round(b[-1]["close"], 4),
            "date": datetime.fromtimestamp(b[-1]["time"], tz=timezone.utc).date().isoformat(),
            "ok": {k: ok.get(k) for k in R.REQUIRED + R.PREFERRED}, "pass": v["pass"], "fail": v["fail"], "unknown": v["unknown"], "fits": v["ok"] and v["unknown"] == 0,
            "fits_known": v["ok"], "from_ath": round(by["ath"]["data"].get("from_high"), 4) if T.fin(by["ath"]["data"].get("from_high")) else None,
            "ath_since": by["ath"]["data"].get("since"), "rsi": round(by["tech"]["data"].get("rsi"), 1) if T.fin(by["tech"]["data"].get("rsi")) else None,
            "patterns": [p["tf"][0] + ":" + p["name"] for p in by["tech"]["data"].get("patterns") or []],
            "why": {k: by[k]["why"] for k in by} if keep_why else None}

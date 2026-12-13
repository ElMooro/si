"""justhodl-stock-compare 1.0.0: every stock against its industry, its industry fund and the S&P 500, with its share
count change, its key figures beside the industry's, a plain stock / fund / S&P 500 scorecard and a read of retail
attention.

Khalid, 2026-12-13 (the "This stock" section of the desktop app): share count change over 1 week, 1 month, 1
quarter, 6 months and 1 year; market value, P/E, P/S and other figures beside the industry fund's average; the fund
against the S&P 500; leader or small cap in its industry; growth against peers, by how much; "whether its smarter to
hold that stock, its etf or just the sp500"; retail buying or selling read from mentions.

Reads only what the platform already keeps, plus Wikipedia page views (free, Wikimedia's public API):
  data/smart-money-footprints/stocks.json        universe, sector, industry, market value, smart money verdict
  the fundamentals history bank (fundamentals_read) the company's filed quarters (shares, revenue, EPS, cash flow)
  data/warm/polygon-full/eod/<T>.json.gz          daily closes, split-adjusted (stocks, the funds and SPY)
  data/share-flows-desk/table.json                share count change (fallback), buybacks
  data/sp500.json                                 S&P 500 combined P/E, P/S, growth
  data/stock-order.json                           the platform's leaders list
  data/retail-sentiment.json                      Reddit mentions (ApeWisdom), StockTwits tagged posts
No SEC request is made here.

Writes data/stock-compare.json, data/stock-compare/industries.json, data/stock-compare/t/<T>.json (all public),
data/stock-compare/verdicts/<day>.json.gz (each day's scorecard, kept so it can be graded later) and
data/stock-compare/_wiki.json.gz (the page-view bank).
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import gzip
import json
import os
import time
import urllib.parse
import urllib.request

import fundamentals_read
import sc_core as C
from price_bank import bank_symbol

ENGINE = "justhodl-stock-compare"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
ROOT = "data/stock-compare"
DOCUMENT = "data/stock-compare.json"
INDUSTRIES = ROOT + "/industries.json"
WIKI_BANK = ROOT + "/_wiki.json.gz"
STATE = ROOT + "/_state.json"
SMART = "data/smart-money-footprints/stocks.json"
FH = fundamentals_read.COMPANY
EOD = "data/warm/polygon-full/eod/%s.json.gz"
FLOWS = "data/share-flows-desk/table.json"
SP500 = "data/sp500.json"
ORDER = "data/stock-order.json"
RETAIL = "data/retail-sentiment.json"
UA = "JustHodlResearch/1.0 (https://justhodl.ai)"
WIKI_MIN_CAP = 1e9                   # page views for companies worth $1 billion or more
WIKI_MAP_DAYS = 7                    # refresh the ticker -> article list once a week
KEEP_CLOSES = 420


def _get(s3, key, gz=None):
    try:
        raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception as e:  # noqa: BLE001
        code = getattr(e, "response", {}).get("Error", {}).get("Code", "")
        if code in ("NoSuchKey", "404", "AccessDenied"):
            return None
        raise
    if gz or (gz is None and raw[:2] == b"\x1f\x8b"):
        raw = gzip.decompress(raw)
    return json.loads(raw)


def _put(s3, key, obj, cache="max-age=900", gz=False):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    kw = {"ContentType": "application/json", "CacheControl": cache}
    if gz:
        body = gzip.compress(body, 6)
        kw = {"ContentType": "application/gzip", "CacheControl": cache}
    s3.put_object(Bucket=BUCKET, Key=key, Body=body, **kw)


def http_json(url, timeout=40, tries=3, headers=None):
    last = None
    for k in range(tries):
        try:
            h = {"User-Agent": UA, "Accept": "application/json"}
            h.update(headers or {})
            with urllib.request.urlopen(urllib.request.Request(url, headers=h), timeout=timeout) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return None
            last = e
        except Exception as e:  # noqa: BLE001
            last = e
        time.sleep(1.5 * (k + 1))
    raise last


# ------------------------------------------------------------------------------------------------ prices
def load_closes(s3, sym):
    """-> ([YYYY-MM-DD], [close]) on one share basis, newest last, or None."""
    doc = _get(s3, EOD % bank_symbol(sym))
    if not doc or doc.get("adjusted") is not True:
        return None
    f = doc.get("fields") or []
    if "t" not in f or "c" not in f:
        return None
    it, ic = f.index("t"), f.index("c")
    rows = sorted((r for r in doc.get("rows") or [] if isinstance(r, list) and len(r) > max(it, ic)), key=lambda r: r[it])
    days, cl = [], []
    for r in rows[-KEEP_CLOSES:]:
        c = C.num(r[ic])
        if not c or c <= 0:
            continue
        d = datetime.fromtimestamp(int(r[it]) / 1000, timezone.utc) - timedelta(hours=5)    # New York date of the session
        dd = d.date().isoformat()
        if days and dd <= days[-1]:
            continue
        days.append(dd)
        cl.append(c)
    return (days, cl) if cl else None


def closes_at_fn(days, cl):
    """closes_at(days_back) -> (entry, exit) closes, None if the window has no close or a jump that looks like a
    split the bank has not taken in (a close more than doubling or halving in one day)."""
    if not cl:
        return lambda n: None
    end = date.fromisoformat(days[-1])

    def at(n):
        cut = (end - timedelta(days=n)).isoformat()
        i = None
        lo, hi = 0, len(days) - 1
        while lo <= hi:
            mid = (lo + hi) // 2
            if days[mid] <= cut:
                i, lo = mid, mid + 1
            else:
                hi = mid - 1
        if i is None or (date.fromisoformat(cut) - date.fromisoformat(days[i])).days > 6:
            return None
        for k in range(i + 1, len(cl)):
            q = cl[k] / cl[k - 1]
            if q > 1.9 or q < 0.52:
                return None
        return cl[i], cl[-1]
    return at


def price_read(series):
    if not series:
        return None
    days, cl = series
    return {"day": days[-1], "close": cl[-1], "ret": C.returns(closes_at_fn(days, cl)), "trend": C.trend(cl)}


# ------------------------------------------------------------------------------------------------ Wikipedia
WIKIDATA_SPARQL = (
    "SELECT ?ticker ?article WHERE { ?item p:P414 ?st . ?st pq:P249 ?ticker ; ps:P414 ?ex . "
    "VALUES ?ex { wd:Q13677 wd:Q82059 wd:Q846626 } "
    "?article schema:about ?item ; schema:isPartOf <https://en.wikipedia.org/> . }")


def wiki_map():
    """ticker -> English Wikipedia article title, from Wikidata's stock exchange listings (NYSE, Nasdaq, NYSE
    American). A ticker that points to two different articles is left out."""
    url = "https://query.wikidata.org/sparql?format=json&query=" + urllib.parse.quote(WIKIDATA_SPARQL)
    doc = http_json(url, timeout=120, headers={"Accept": "application/sparql-results+json"})
    out, bad = {}, set()
    for b in ((doc or {}).get("results") or {}).get("bindings") or []:
        t = str((b.get("ticker") or {}).get("value") or "").strip().upper().replace("-", ".").replace("/", ".")
        a = str((b.get("article") or {}).get("value") or "")
        if not t or "/wiki/" not in a or len(t) > 8:
            continue
        title = urllib.parse.unquote(a.split("/wiki/", 1)[1])
        if t in out and out[t] != title:
            bad.add(t)
        out[t] = title
    for t in bad:
        out.pop(t, None)
    return out, len(bad)


def wiki_views(title, start, end):
    """Daily views of one article (people, not bots) -> {YYYY-MM-DD: n}"""
    url = ("https://wikimedia.org/api/rest_v1/metrics/pageviews/per-article/en.wikipedia/all-access/user/%s/daily/%s00/%s00"
           % (urllib.parse.quote(title.replace(" ", "_"), safe=""), start.replace("-", ""), end.replace("-", "")))
    doc = http_json(url, timeout=30)
    out = {}
    for it in (doc or {}).get("items") or []:
        ts = str(it.get("timestamp") or "")
        if len(ts) >= 8:
            out["%s-%s-%s" % (ts[:4], ts[4:6], ts[6:8])] = int(it.get("views") or 0)
    return out


def update_wiki(s3, tickers, today, log=print, threads=10):
    """Keep a bank of daily views per ticker; fetch 400 days for a new ticker, the last 10 days otherwise."""
    bank = _get(s3, WIKI_BANK, gz=True) or {}
    mp = bank.get("map") or {}
    stats = {"mapped": 0, "fetched": 0, "errors": 0, "map_refreshed": False}
    if not mp or (date.fromisoformat(today) - date.fromisoformat(bank.get("map_day") or "2000-01-01")).days >= WIKI_MAP_DAYS:
        try:
            mp, amb = wiki_map()
            bank["map"], bank["map_day"], bank["map_ambiguous"] = mp, today, amb
            stats["map_refreshed"] = True
        except Exception as e:  # noqa: BLE001
            log("[wiki] map refresh failed: %s" % e)
            mp = bank.get("map") or {}
    views = bank.get("views") or {}
    end = (date.fromisoformat(today) - timedelta(days=1)).isoformat()
    todo = [t for t in tickers if t in mp]
    stats["mapped"] = len(todo)

    def one(t):
        cur = views.get(t)
        if cur and cur.get("a") == mp[t] and cur.get("end"):
            start = (date.fromisoformat(cur["end"]) - timedelta(days=9)).isoformat()
            if cur["end"] >= end:
                return t, None
        else:
            cur, start = None, (date.fromisoformat(end) - timedelta(days=399)).isoformat()
        try:
            got = wiki_views(mp[t], start, end)
        except Exception:  # noqa: BLE001
            return t, "error"
        return t, (cur, start, got)

    with ThreadPoolExecutor(threads) as ex:
        for t, res in ex.map(one, todo):
            if res is None:
                continue
            if res == "error":
                stats["errors"] += 1
                continue
            cur, start, got = res
            stats["fetched"] += 1
            old = {}
            if cur:
                d0 = date.fromisoformat(cur["start"])
                old = {(d0 + timedelta(days=i)).isoformat(): v for i, v in enumerate(cur["v"])}
            old.update(got)
            first = min(old) if old else start
            span = (date.fromisoformat(end) - date.fromisoformat(first)).days + 1
            seq = [old.get((date.fromisoformat(first) + timedelta(days=i)).isoformat(), 0) for i in range(span)]
            seq = seq[-400:]
            views[t] = {"a": mp[t], "start": (date.fromisoformat(end) - timedelta(days=len(seq) - 1)).isoformat(),
                        "end": end, "v": seq}
    bank["views"] = views
    return bank, stats


def wiki_series(bank, t):
    v = ((bank or {}).get("views") or {}).get(t)
    if not v:
        return None
    d0 = date.fromisoformat(v["start"])
    return [[(d0 + timedelta(days=i)).isoformat(), n] for i, n in enumerate(v["v"])]


# ------------------------------------------------------------------------------------------------ inputs
def table_rows(doc, key_cols=("cols", "columns")):
    if not doc:
        return []
    cols = next((doc[k] for k in key_cols if isinstance(doc.get(k), list)), None)
    rows = doc.get("rows") or doc.get("table") or []
    if not cols:
        return [r for r in rows if isinstance(r, dict)]
    return [dict(zip(cols, r)) for r in rows if isinstance(r, list)]


def retail_maps(doc):
    reddit, twits = {}, {}
    rows = ((((doc or {}).get("communities") or {}).get("all-stocks") or {}).get("rows")) or []
    for r in rows:
        s = str(r.get("symbol") or "").upper()
        if s:
            reddit[s] = {"mentions": r.get("mentions"), "before": r.get("mentions_24h_ago"),
                         "change_pct": C.rnd(C.num(r.get("mention_change_pct")), 0), "rank": r.get("provider_rank"),
                         "upvotes": r.get("upvotes")}
    for s in ((doc or {}).get("stocktwits") or {}).get("streams") or []:
        sym = str(s.get("identity") or "").upper()
        if sym and s.get("available") and s.get("classified_messages"):
            twits[sym] = {"bull_pct": C.rnd(C.num(s.get("bullish_share_of_classified_pct")), 0),
                          "classified": s.get("classified_messages"), "bullish": s.get("bullish"), "bearish": s.get("bearish")}
    return reddit, twits, str((doc or {}).get("as_of") or (doc or {}).get("generated_at") or "")[:10]


def sp500_agg(doc):
    v, g = (doc or {}).get("valuation") or {}, (doc or {}).get("growth") or {}
    q = (doc or {}).get("quality") or {}
    pick = lambda d, k: C.num((d.get(k) or {}).get("agg"))
    return {"pe": pick(v, "pe_ttm"), "ps": pick(v, "ps_ttm"), "rev_growth": pick(g, "revenue_yoy_pct"),
            "eps_growth": pick(g, "eps_yoy_pct"), "net": pick(q, "net_margin_pct"),
            "med": {"pe": C.num((v.get("pe_ttm") or {}).get("median")), "rev_growth": C.num((g.get("revenue_yoy_pct") or {}).get("median"))},
            "as_of": str((doc or {}).get("as_of") or "")[:10]}


# ------------------------------------------------------------------------------------------------ build
def build(inputs, today, log=print):
    """inputs: {stocks: [smart rows as dicts], fh: {T: doc}, px: {T: price_read}, flows: {T: row}, sp500: doc,
    leaders: set, reddit, twits, wiki: bank}. -> (summary, industries, per_ticker {T: doc}, verdict rows)"""
    px, fh, flows = inputs["px"], inputs["fh"], inputs["flows"]
    leaders = inputs.get("leaders") or set()
    stocks = {}
    for r in inputs["stocks"]:
        t = str(r.get("t") or "").upper()
        if not t or t not in px or not px[t]:
            continue
        p = px[t]
        flow = flows.get(t) or {}
        sc = C.share_counts(fh.get(t), today)
        shares = (sc or {}).get("newest", {}).get("count") or C.num(flow.get("shares_outstanding"))
        f = C.fundamentals(fh.get(t), p["close"], shares) or {}
        mcap = f.get("mcap") or C.num(r.get("mcap"))
        sh_y1 = (sc or {}).get("chg", {}).get("y1")
        if sh_y1 is None:
            sh_y1 = C.num(flow.get("sh_yoy_pct"))
        stocks[t] = {
            "t": t, "n": r.get("n") or "", "sec": r.get("sec") or "", "ind": r.get("ind") or "", "mcap": mcap,
            "smart": r.get("verdict"), "smart_score": r.get("score"), "price": p["close"], "day": p["day"],
            "ret": p["ret"], "trend": p["trend"], "sc": sc, "flow": flow, "sh_y1": sh_y1,
            "pe": f.get("pe"), "ps": f.get("ps"), "pfcf": f.get("pfcf"), "eps_ttm": f.get("eps_ttm"), "loss": f.get("loss", False),
            "rev_ttm": f.get("rev_ttm"), "rev_before": f.get("rev_before"), "rev_ttm_yoy": f.get("rev_ttm_yoy"),
            "rev_q_yoy": f.get("rev_q_yoy"), "eps_q_yoy": f.get("eps_q_yoy"), "ni_ttm": f.get("ni_ttm"), "fcf_ttm": f.get("fcf_ttm"),
            "gross": f.get("gross"), "operating": f.get("operating"), "net": f.get("net"),
            "quarter": f.get("quarter"), "quarter_end": f.get("quarter_end"), "filed": f.get("filed"),
        }
    by_ind, by_sec = {}, {}
    for s in stocks.values():
        by_ind.setdefault((s["sec"], s["ind"]), []).append(s)
        by_sec.setdefault(s["sec"], []).append(s)
    agg_ind = {k: C.aggregate(v) for k, v in by_ind.items()}
    agg_sec = {k: C.aggregate(v) for k, v in by_sec.items()}
    bench = {"t": C.BENCH, **(px.get(C.BENCH) or {}), "agg": sp500_agg(inputs.get("sp500"))}
    reddit, twits, wiki = inputs.get("reddit") or {}, inputs.get("twits") or {}, inputs.get("wiki")
    per, vrows, choice_n = {}, [], {"stock": 0, "fund": 0, "sp500": 0}
    for t, s in stocks.items():
        ind_members = by_ind.get((s["sec"], s["ind"])) or []
        if len(ind_members) >= C.MIN_PEERS:
            members, agg, level, gname = ind_members, agg_ind[(s["sec"], s["ind"])], "industry", s["ind"]
        else:
            members, agg, level, gname = by_sec.get(s["sec"]) or [], agg_sec.get(s["sec"]), "sector", s["sec"]
        rk = C.rank_in(t, members) or {}
        rk["leader"] = bool(rk.get("leader") or t in leaders)
        fd = C.fund_for(s["sec"], s["ind"], t)
        fpx = px.get(fd["t"]) if fd else None
        fund = None
        if fd and fpx:
            fagg = agg if fd["level"] == level or fd["level"] == "industry" else agg_sec.get(s["sec"])
            fund = {**fd, "close": fpx["close"], "day": fpx["day"], "ret": fpx["ret"], "trend": fpx["trend"],
                    "agg": fagg, "vs_sp500": C.relative(fpx["ret"], bench.get("ret") or {})}
        vs = C.versus(s, agg)
        v = C.verdict(s, vs, fund, bench)
        choice_n[v["choice"]] += 1
        att = C.attention(wiki_series(wiki, t), today) if wiki else None
        rd = reddit.get(t)
        rr = C.retail_read(att, rd, twits.get(t), None, (s["ret"] or {}).get("w1"))
        peers = sorted((m for m in members if m["t"] != t and m.get("mcap")), key=lambda m: -m["mcap"])[:5]
        sw, sy = C.share_read(s["sc"], s["flow"])
        flow = s["flow"]
        doc = {
            "engine": ENGINE, "version": VERSION, "t": t, "name": s["n"], "sector": s["sec"], "industry": s["ind"],
            "as_of": s["day"], "price": s["price"],
            "mcap": s["mcap"], "size": C.size_class(s["mcap"]), "rank": rk, "group": {"level": level, "name": gname},
            "metrics": {k: s[k] for k in ("pe", "ps", "pfcf", "eps_ttm", "loss", "rev_ttm", "rev_ttm_yoy", "rev_q_yoy",
                                          "eps_q_yoy", "gross", "operating", "net", "fcf_ttm", "ni_ttm", "quarter", "quarter_end", "filed")},
            "ret": s["ret"], "trend": s["trend"],
            "shares": {"windows": (s["sc"] or {}).get("chg"), "base": (s["sc"] or {}).get("base"),
                       "new_count_in": (s["sc"] or {}).get("new_count_in"), "newest": (s["sc"] or {}).get("newest"),
                       "points": (s["sc"] or {}).get("points"), "read": sw, "y1": C.rnd(sy, 2),
                       "q_pct_flows": C.num(flow.get("sh_qoq_pct")), "y3_cagr_pct": C.num(flow.get("sh_3y_cagr_pct")),
                       "note": "Counts are the company's own filed share counts. Companies report them about every three months, so the 1 week and 1 month changes move only when a newer count was filed in that time. A jump can come from a merger paid in shares as well as from selling new stock."},
            "industry_avg": _agg_out(agg), "vs_industry": vs,
            "peers": [{"t": m["t"], "n": m["n"], "mcap": m["mcap"], "pe": m["pe"], "ps": m["ps"], "rev_growth": m["rev_ttm_yoy"],
                       "net": m["net"], "y1": (m["ret"] or {}).get("y1"), "sh_y1": C.rnd(m["sh_y1"], 2)} for m in peers],
            "fund": _fund_out(fund), "sp500": {"ret": bench.get("ret"), "trend": bench.get("trend"), "agg": bench["agg"]},
            "vs_fund": C.relative(s["ret"] or {}, (fund or {}).get("ret") or {}) if fund else None,
            "vs_sp500": C.relative(s["ret"] or {}, bench.get("ret") or {}),
            "verdict": v, "smart_money": s["smart"],
            "retail": {"read": rr, "wikipedia": att, "reddit": rd, "stocktwits": twits.get(t),
                       "sources": "Wikipedia page views (Wikimedia, people only), Reddit mentions across stock communities (ApeWisdom), StockTwits self-tagged posts where the stock was among the most discussed."},
        }
        per[t] = doc
        vrows.append([t, v["choice"], v["stock_score"], v["fund_score"], (fund or {}).get("t"), s["price"],
                      (fund or {}).get("close"), (bench or {}).get("close")])
    industries = []
    for (sec, ind), ms in by_ind.items():
        a = agg_ind[(sec, ind)]
        fd = C.fund_for(sec, ind)
        fpx = px.get(fd["t"]) if fd else None
        top = sorted((m for m in ms if m.get("mcap")), key=lambda m: -m["mcap"])[:5]
        industries.append({"sector": sec, "industry": ind, **_agg_out(a),
                           "fund": fd["t"] if fd else None, "fund_level": fd["level"] if fd else None,
                           "fund_ret": (fpx or {}).get("ret"), "fund_trend": ((fpx or {}).get("trend") or {}).get("label"),
                           "fund_vs_sp500": C.relative((fpx or {}).get("ret") or {}, bench.get("ret") or {}) if fpx else None,
                           "leaders": [m["t"] for m in top]})
    industries.sort(key=lambda r: -(r.get("cap") or 0))
    summary = {
        "engine": ENGINE, "version": VERSION, "as_of": max((s["day"] for s in stocks.values()), default=""),
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "n_stocks": len(per), "n_industries": len(industries), "choices": choice_n,
        "sp500": {"ret": bench.get("ret"), "trend": bench.get("trend"), "agg": bench["agg"]},
        "with_shares": sum(1 for d in per.values() if (d["shares"]["windows"] or {}).get("y1") is not None),
        "with_wikipedia": sum(1 for d in per.values() if d["retail"]["wikipedia"]),
        "with_reddit": sum(1 for d in per.values() if d["retail"]["reddit"]),
        "method": {
            "industry_average": "The industry's stocks combined: total market value over total earnings (P/E) or total sales (P/S), the way a fund that holds them by size adds up, with the median stock beside it. An industry with fewer than %d stocks is compared with its sector." % C.MIN_PEERS,
            "fund": "The fund that follows the industry where a widely traded one exists, else the SPDR sector fund.",
            "verdict": "Stock against its fund: returns over 6 months and a year, trend, value and growth against the industry, profit margin, share count change, smart money. Fund against the S&P 500: returns, trend, growth and price against the S&P 500. A scorecard of where things stand today, not a forecast.",
            "retail": "No free source shows retail buying or selling. Attention is read from Wikipedia page views, Reddit mentions and StockTwits tagged posts. X (Twitter) has no free feed, and Google Trends has no free feed for thousands of tickers.",
        },
        "top": {
            "stock": _top(per, "stock"), "fund": _top(per, "fund"),
            "attention": sorted(([t, d["retail"]["wikipedia"]["ratio"]] for t, d in per.items() if d["retail"]["wikipedia"] and (d["mcap"] or 0) >= 2e9),
                                key=lambda r: -r[1])[:25],
            "diluting": sorted(([t, d["shares"]["y1"]] for t, d in per.items() if d["shares"]["y1"] is not None and (d["mcap"] or 0) >= 2e9),
                               key=lambda r: -r[1])[:25],
            "buying_back": sorted(([t, d["shares"]["y1"]] for t, d in per.items() if d["shares"]["y1"] is not None and (d["mcap"] or 0) >= 2e9),
                                  key=lambda r: r[1])[:25],
        },
    }
    return summary, industries, per, vrows


def _agg_out(a):
    if not a:
        return None
    return {"n": a["n"], "cap": a["cap"], "pe": a["pe"], "ps": a["ps"], "pfcf": a["pfcf"], "rev_growth": a["rev_growth"],
            "net": a["net"], "med": a["med"], "ret": a["ret"], "ret_med": a["ret_med"]}


def _fund_out(f):
    if not f:
        return None
    return {"t": f["t"], "what": f["what"], "level": f["level"], "close": f["close"], "day": f["day"], "ret": f["ret"],
            "trend": f["trend"], "vs_sp500": f["vs_sp500"]}


def _top(per, choice):
    rows = [d for d in per.values() if d["verdict"]["choice"] == choice and (d["mcap"] or 0) >= 10e9]
    rows.sort(key=lambda d: -(d["mcap"] or 0))
    return [[d["t"], d["name"], d["verdict"]["stock_score"], d["verdict"]["fund_score"]] for d in rows[:30]]


# ------------------------------------------------------------------------------------------------ run
FH_KEEP = ("revenue", "eps_diluted", "net_income", "operating_cash_flow", "capex", "shares_outstanding")
FH_METRICS = ("gross_margin_pct", "operating_margin_pct", "net_margin_pct")
FH_QUARTERS = 24


def slim_fh(doc, keep=FH_QUARTERS):
    """Only the quarterly lines this engine reads, last `keep` quarters: a whole bank file per stock for 4,000+
    stocks does not fit in the function's memory."""
    if not isinstance(doc, dict) or not isinstance(doc.get("quarters"), list):
        return None
    qs = doc["quarters"]
    n = len(qs)
    cut = max(0, n - keep)
    items = {}
    for k in FH_KEEP:
        it = (doc.get("items") or {}).get(k)
        if not isinstance(it, dict):
            continue
        row = {}
        for axis in ("q", "qa"):
            arr = it.get(axis)
            if isinstance(arr, list):
                row[axis] = arr[cut:] if len(arr) == n else arr
        items[k] = row
    mq = ((doc.get("metrics") or {}).get("q") or {})
    metrics = {k: (mq[k][cut:] if len(mq[k]) == n else mq[k]) for k in FH_METRICS if isinstance(mq.get(k), list)}
    return {"quarters": qs[cut:], "items": items, "metrics": {"q": metrics}}


def gather(s3, today, limit=None, wiki=True, log=print, threads=48):
    t0 = time.time()
    smart = table_rows(_get(s3, SMART), ("columns", "cols"))
    if limit:
        smart = sorted(smart, key=lambda r: -(C.num(r.get("mcap")) or 0))[:limit]
    flows = {str(r.get("ticker") or r.get("t") or "").upper(): r for r in table_rows(_get(s3, FLOWS))}
    order = _get(s3, ORDER) or {}
    tickers = [str(r.get("t") or "").upper() for r in smart if r.get("t")]
    funds = sorted({C.BENCH} | set(C.SECTOR_ETF.values()) | {v[0] for v in C.INDUSTRY_ETF.values()})
    log("[gather] %d stocks, %d funds, %d share rows" % (len(tickers), len(funds), len(flows)))

    def one(t):
        out = {"px": None, "fh": None}
        try:
            out["px"] = price_read(load_closes(s3, t))
        except Exception as e:  # noqa: BLE001
            out["err"] = "px %s" % e
        if t not in funds:
            try:
                out["fh"] = slim_fh(fundamentals_read.load(s3, BUCKET, t))
            except Exception as e:  # noqa: BLE001
                out["err"] = "fh %s" % e
        return t, out

    px, fh, errs = {}, {}, []
    with ThreadPoolExecutor(threads) as ex:
        for t, o in ex.map(one, list(dict.fromkeys(tickers + funds))):
            if o["px"]:
                px[t] = o["px"]
            if o["fh"]:
                fh[t] = o["fh"]
            if o.get("err"):
                errs.append([t, o["err"][:120]])
    log("[gather] prices %d, filings %d, errors %d in %.0fs" % (len(px), len(fh), len(errs), time.time() - t0))
    reddit, twits, rday = retail_maps(_get(s3, RETAIL))
    bank, wstats = None, {}
    if wiki:
        big = [str(r.get("t")).upper() for r in smart if (C.num(r.get("mcap")) or 0) >= WIKI_MIN_CAP]
        try:
            bank, wstats = update_wiki(s3, big, today, log)
        except Exception as e:  # noqa: BLE001
            log("[wiki] failed: %s" % e)
            bank, wstats = _get(s3, WIKI_BANK, gz=True), {"error": str(e)[:200]}
    return {"stocks": smart, "px": px, "fh": fh, "flows": flows, "sp500": _get(s3, SP500),
            "leaders": set(order.get("leaders") or []), "reddit": reddit, "twits": twits, "retail_day": rday,
            "wiki": bank, "wiki_stats": wstats, "errors": errs}


def run(s3, now=None, limit=None, dry=False, wiki=True, log=print):
    t0 = time.time()
    now = now or datetime.now(timezone.utc)
    today = now.date().isoformat()
    inp = gather(s3, today, limit=limit, wiki=wiki, log=log)
    if C.BENCH not in inp["px"]:
        raise RuntimeError("no S&P 500 fund prices")
    summary, industries, per, vrows = build(inp, today, log)
    if len(per) < (min(20, limit) if limit else 1500):
        raise RuntimeError("only %d stocks built" % len(per))
    summary["wiki"] = inp["wiki_stats"]
    summary["retail_day"] = inp["retail_day"]
    summary["errors"] = len(inp["errors"])
    summary["took_seconds"] = round(time.time() - t0, 1)
    if dry:
        return summary, industries, per
    with ThreadPoolExecutor(48) as ex:
        list(ex.map(lambda kv: _put(s3, ROOT + "/t/%s.json" % kv[0], kv[1], cache="max-age=1800"), per.items()))
    _put(s3, INDUSTRIES, {"engine": ENGINE, "version": VERSION, "as_of": summary["as_of"], "industries": industries})
    _put(s3, ROOT + "/verdicts/%s.json.gz" % summary["as_of"],
         {"as_of": summary["as_of"], "cols": ["t", "choice", "stock_score", "fund_score", "fund", "price", "fund_price", "spy"], "rows": vrows},
         cache="max-age=86400", gz=True)
    if inp["wiki"] and wiki:
        _put(s3, WIKI_BANK, inp["wiki"], cache="no-cache", gz=True)
    summary["took_seconds"] = round(time.time() - t0, 1)
    _put(s3, DOCUMENT, summary, cache="max-age=900")
    _put(s3, STATE, {"last_run": now.isoformat(), "as_of": summary["as_of"], "n": len(per), "errors": inp["errors"][:50]}, cache="no-cache")
    log("[done] %d stocks, %d industries, %.0fs" % (len(per), len(industries), summary["took_seconds"]))
    return summary, industries, per


def lambda_handler(event=None, context=None):
    import boto3
    event = event or {}
    from botocore.config import Config
    s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=64))
    if event.get("wiki_probe"):
        mp, amb = wiki_map()
        t = event.get("ticker") or "AAPL"
        end = (date.today() - timedelta(days=1)).isoformat()
        got = wiki_views(mp.get(t, ""), (date.today() - timedelta(days=15)).isoformat(), end) if mp.get(t) else {}
        return {"ok": True, "mapped": len(mp), "ambiguous": amb, "ticker": t, "article": mp.get(t), "days": len(got),
                "last": sorted(got.items())[-3:]}
    summary, industries, per = run(s3, limit=event.get("limit"), dry=bool(event.get("dry")), wiki=event.get("wiki", True))
    sample = {t: {"verdict": per[t]["verdict"]["choice"], "line": per[t]["verdict"]["line"], "shares": per[t]["shares"]["windows"],
                  "pe": per[t]["metrics"]["pe"], "ind_pe": (per[t]["industry_avg"] or {}).get("pe"),
                  "fund": (per[t]["fund"] or {}).get("t"), "retail": (per[t]["retail"]["read"] or {}).get("line")}
              for t in (event.get("sample") or ["AAPL", "NVDA", "JPM"]) if t in per}
    return {"ok": True, "as_of": summary["as_of"], "n": summary["n_stocks"], "industries": summary["n_industries"],
            "choices": summary["choices"], "with_shares": summary["with_shares"], "with_wikipedia": summary["with_wikipedia"],
            "with_reddit": summary["with_reddit"], "wiki": summary.get("wiki"), "errors": summary.get("errors"),
            "took": summary["took_seconds"], "sample": sample}

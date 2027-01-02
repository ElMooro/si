"""justhodl-top-band - the moving market band across the top of the chart (chart.html, and the Windows app's chart).

Khalid, 2026-12-16 18:02 UTC: "add a small moving band at the top of the chart that shows: sp500, hang seng, japan, uk,
france, spain, netherland, emerging markets, frontier markets indices, dxy, btp bund, ice boa smiworst, Total fails to
deliver, faile to receive, top stocks and etf that pumped and dumped that day. Biggest etf inflows and outflows. US
treasury Auctions Grade for that day ... 4 week treasury second market price, sofr and its 24 hours percentage change,
feds balance sheet percentage change, day, month, quarter, half year, year. US30y, us02y, us10y, fed buyback ... amount
for the day, total so far and percentage change so that we can determine if fed accelerating or decelerating"
18:03 UTC: "Also add to that band top indices such kbw for banks. The indices pumping or dumping the most in pattern
should flash red or green"

One compact file, data/top-band.json, rewritten on the 5-minute market-hours lane (and once a day after the US close).
Live quotes: Financial Modeling Prep batch quote, Yahoo Finance chart as the fallback. Daily closes for each index's usual
move and its run of up/down days: once per New York day (Yahoo, FMP fallback). FRED lines (SOFR, 4-week bill, US
yields fallback, ICE BofA US high yield yield to worst, Fed total assets) through the site's resolver at most hourly.
Everything else is read from documents other engines already publish; the big ones only when their ETag changes.
"""
from __future__ import annotations
try:  # the site's sign-in door (aws/shared/jh_pass): our own addresses are told who is asking
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001 - never blocks the engine
    pass

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import gzip
import json
import os
import time
import urllib.parse
import urllib.request
from zoneinfo import ZoneInfo

import chain_guard          # the fleet-wide trigger cap: every engine start is admitted, counted and stamped
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)
import tb_build as B

ENGINE = "justhodl-top-band"
VERSION = "1.0.2"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/top-band.json"
STATE = "data/top-band/_state.json"
RESOLVER = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = "Mozilla/5.0 (JustHodl top band)"
NY = ZoneInfo("America/New_York")
FRED = {"SOFR": "SOFR", "DTB4WK": "DTB4WK", "WALCL": "WALCL", "HYYTW": "BAMLH0A0HYM2SYTW",
        "DGS2": "DGS2", "DGS10": "DGS10", "DGS30": "DGS30"}
DOCS = {  # key -> (S3 key, how long its derived items stay good without a new ETag check, seconds)
    "market_map": "data/market-map.json",
    "etf_map": "data/etf-map.json",
    "funds": "data/etf-universe/funds.json",
    "fails": "data/fails-to-deliver.json",
    "auction": "data/auction-desk.json",
    "buyers": "data/treasury-buyers.json",
    "global": "data/global-markets-desk.json",
    "world": "data/world-indices.json",
}
SOURCE = [
    {"name": "Financial Modeling Prep", "url": "https://site.financialmodelingprep.com/", "note": "Live index, fund and dollar quotes."},
    {"name": "Yahoo Finance", "url": "https://finance.yahoo.com/", "note": "Quotes FMP does not carry, and daily closes for each index's usual daily move."},
    {"name": "FRED, Federal Reserve Bank of St. Louis", "url": "https://fred.stlouisfed.org/",
     "note": "SOFR, 4-week Treasury bill secondary market rate, US yields when no live quote, ICE BofA US High Yield Index semi-annual yield to worst (BAMLH0A0HYM2SYTW), Fed total assets (WALCL)."},
    {"name": "Federal Reserve Bank of New York", "url": "https://www.newyorkfed.org/markets/reference-rates/sofr",
     "note": "SOFR from the New York Fed's own daily release (a day ahead of FRED's copy)."},
    {"name": "ICE Data Indices via FRED", "url": "https://fred.stlouisfed.org/series/BAMLH0A0HYM2SYTW",
     "note": "ICE BofA index values are ICE's; FRED shows them with ICE's permission."},
    {"name": "JustHodl engines", "url": "https://justhodl.ai/", "note": "S&P 500 market map, ETF map, ETF universe (daily creations and redemptions), "
     "fails to deliver (SEC + NY Fed primary dealers), auction desk grades, treasury buyers (NY Fed operations, Fed auction add-ons), bond war room, world indices."},
]


def s3():
    import boto3
    return boto3.client("s3")


def fmp_key():
    from managed_secret import managed_secret
    return managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))


def http_json(url, timeout=20, tries=2):
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read())
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1.0 * (k + 1))
    raise last


def get_json(client, key):
    try:
        o = client.get_object(Bucket=BUCKET, Key=key)
    except Exception:  # noqa: BLE001
        return None, None
    raw = o["Body"].read()
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return json.loads(raw), o.get("ETag")


def head_etag(client, key):
    try:
        return client.head_object(Bucket=BUCKET, Key=key).get("ETag")
    except Exception:  # noqa: BLE001
        return None


def put_json(client, key, obj, max_age=60):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    client.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json", CacheControl="max-age=%d" % max_age)


def iso_from_unix(ts):
    try:
        return datetime.fromtimestamp(int(ts), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    except (TypeError, ValueError, OSError):
        return None


# ---------------------------------------------------------------------------------------------------------------- quotes
def fmp_quotes(key, syms):
    out = {}
    if not key:
        return out
    url = "https://financialmodelingprep.com/stable/batch-quote?symbols=%s&apikey=%s" % (
        urllib.parse.quote(",".join(syms), safe=",^"), urllib.parse.quote(key))
    try:
        data = http_json(url)
    except Exception as e:  # noqa: BLE001
        print("[fmp] batch quote failed: %s" % type(e).__name__)
        return out
    for q in data if isinstance(data, list) else []:
        s, p = q.get("symbol"), B.num(q.get("price"))
        if s in syms and p:
            out[s] = {"price": p, "chg_pct": B.num(q.get("changePercentage", q.get("changesPercentage"))),
                      "prev": B.num(q.get("previousClose")), "time": iso_from_unix(q.get("timestamp")), "src": "FMP"}
    return out


def yahoo_quote(sym):
    url = "https://query1.finance.yahoo.com/v8/finance/chart/%s?range=1d&interval=5m" % urllib.parse.quote(sym, safe="")
    j = http_json(url, timeout=15)
    m = (((j or {}).get("chart") or {}).get("result") or [{}])[0].get("meta") or {}
    p, prev = B.num(m.get("regularMarketPrice")), B.num(m.get("chartPreviousClose", m.get("previousClose")))
    if not p:
        return None
    return {"price": p, "prev": prev, "chg_pct": B.pct(p, prev), "time": iso_from_unix(m.get("regularMarketTime")), "src": "Yahoo"}


def yahoo_daily(sym):
    url = "https://query1.finance.yahoo.com/v8/finance/chart/%s?range=6mo&interval=1d" % urllib.parse.quote(sym, safe="")
    j = http_json(url, timeout=20)
    res = (((j or {}).get("chart") or {}).get("result") or [{}])[0]
    ts = res.get("timestamp") or []
    cl = (((res.get("indicators") or {}).get("quote") or [{}])[0]).get("close") or []
    rows = [[datetime.fromtimestamp(t, timezone.utc).date().isoformat(), c] for t, c in zip(ts, cl) if c]
    return rows if len(rows) >= 60 else []


def fmp_daily(key, sym, since):
    url = "https://financialmodelingprep.com/stable/historical-price-eod/light?symbol=%s&from=%s&apikey=%s" % (
        urllib.parse.quote(sym), since, urllib.parse.quote(key))
    data = http_json(url, timeout=25)
    rows = [[x.get("date"), x.get("price", x.get("close"))] for x in data if isinstance(x, dict)] if isinstance(data, list) else []
    rows = sorted(r for r in rows if r[0] and B.num(r[1]))
    return rows if len(rows) >= 60 else []


def treasury_curve(state, key, now):
    """Treasury's daily par yields (FMP's copy of the Treasury table), refreshed hourly. Often a day newer than FRED's DGS
    series, which the band uses for the 2-year when no live 2-year quote answers."""
    cur = state.get("curve") or {}
    if cur.get("rows") and now.timestamp() - (cur.get("at") or 0) < 3600:
        return cur["rows"]
    rows = cur.get("rows") or []
    if key:
        try:
            since = (now - timedelta(days=14)).date().isoformat()
            url = "https://financialmodelingprep.com/stable/treasury-rates?from=%s&to=%s&apikey=%s" % (
                since, now.date().isoformat(), urllib.parse.quote(key))
            data = http_json(url, timeout=25)
            got = [{"date": x.get("date"), "year2": B.num(x.get("year2")), "year10": B.num(x.get("year10")),
                    "year30": B.num(x.get("year30"))} for x in (data if isinstance(data, list) else []) if isinstance(x, dict) and x.get("date")]
            if got:
                rows = sorted(got, key=lambda r: r["date"])
        except Exception as e:  # noqa: BLE001
            print("[curve] %s" % type(e).__name__)
    state["curve"] = {"rows": rows, "at": now.timestamp()}
    return rows


def yield_rows(fred, curve, sid, field):
    """FRED's rows, with the Treasury table's newer days added after them."""
    rows = [list(r[:2]) for r in (fred.get(sid) or [])]
    last = rows[-1][0] if rows else ""
    for r in curve or []:
        if r["date"] > last and r.get(field) is not None:
            rows.append([r["date"], r[field], "U.S. Treasury par yield"])
    return rows


def nyfed_sofr(state, now):
    """SOFR straight from the New York Fed's release (published about 8:00 ET for the business day before), refreshed
    hourly. FRED's copy often trails it by a day."""
    cur = state.get("nyfed_sofr") or {}
    if cur.get("rows") is not None and now.timestamp() - (cur.get("at") or 0) < 3600:
        return cur["rows"]
    rows = cur.get("rows") or []
    try:
        doc = http_json("https://markets.newyorkfed.org/api/rates/secured/sofr/last/5.json", timeout=20)
        got = [[r.get("effectiveDate"), B.num(r.get("percentRate")), "New York Fed SOFR release"]
               for r in (doc.get("refRates") or []) if isinstance(r, dict) and r.get("effectiveDate") and B.num(r.get("percentRate")) is not None]
        if got:
            rows = sorted(got)
    except Exception as e:  # noqa: BLE001
        print("[nyfed sofr] %s" % type(e).__name__)
    state["nyfed_sofr"] = {"rows": rows, "at": now.timestamp()}
    return rows


def merged(fred_rows, newer):
    """FRED rows with an official source's newer days (and its value on shared days) laid over them."""
    by = {r[0]: list(r[:2]) for r in (fred_rows or [])}
    for r in newer or []:
        by[r[0]] = list(r)
    return [by[d] for d in sorted(by)]


def all_symbols():
    syms = []
    for _i, _l, _g, ss, _c in B.INDEXES:
        syms += ss
    for _i, _l, ss, _sid, _c in B.YIELDS:
        syms += ss
    return list(dict.fromkeys(syms))


def live_quotes(key):
    syms = all_symbols()
    q = fmp_quotes(key, syms)
    miss = [s for s in syms if s not in q]
    if miss:
        with ThreadPoolExecutor(8) as ex:
            for s, r in zip(miss, ex.map(lambda s: _safe(yahoo_quote, s), miss)):
                if r:
                    q[s] = r
    return q


def _safe(fn, *a):
    try:
        return fn(*a)
    except Exception as e:  # noqa: BLE001
        print("[%s] %s: %s" % (fn.__name__, a[-1] if a else "", type(e).__name__))
        return None


def refresh_stats(state, key, ny_day):
    """Usual daily move and run of up/down days for each index, rebuilt once per New York day."""
    if state.get("stats_day") == ny_day and state.get("stats"):
        return state["stats"]
    syms = [ss[0] for _i, _l, g, ss, _c in B.INDEXES if g in B.FLASH_GROUPS]
    since = (datetime.now(timezone.utc) - timedelta(days=200)).date().isoformat()

    def one(s):
        rows = _safe(yahoo_daily, s) or (key and _safe(fmp_daily, key, s, since)) or []
        return s, rows

    stats = dict(state.get("stats") or {})
    with ThreadPoolExecutor(8) as ex:
        for s, rows in ex.map(one, syms):
            if rows:
                # the newest close may be today's session in progress; the usual move is measured on finished days
                done = [r for r in rows if r[0] < ny_day]
                stats[s] = B.daily_stats(done)
    state["stats"], state["stats_day"] = stats, ny_day
    return stats


def refresh_fred(state, now):
    fr = state.setdefault("fred", {})
    if fr and now.timestamp() - (state.get("fred_at") or 0) < 3600:
        return fr
    for k, sid in FRED.items():
        try:
            doc = http_json(RESOLVER + "/series?id=" + urllib.parse.quote("FRED:" + sid), timeout=40)
            rows = [[r[0], r[1]] for r in doc.get("obs") or [] if isinstance(r, (list, tuple)) and len(r) >= 2 and B.num(r[1]) is not None]
            if rows:
                fr[k] = rows[-70:]
        except Exception as e:  # noqa: BLE001
            print("[fred] %s: %s" % (sid, type(e).__name__))
    state["fred_at"] = now.timestamp()
    return fr


def derived(client, state, name, fn):
    """Items from another engine's document, recomputed only when its ETag changes."""
    cache = state.setdefault("docs", {})
    key = DOCS[name]
    et = head_etag(client, key)
    c = cache.get(name) or {}
    if et and c.get("etag") == et and "items" in c:
        return c["items"]
    doc, et2 = get_json(client, key)
    if doc is None:
        return c.get("items") or []
    try:
        items = fn(doc) or []
    except Exception as e:  # noqa: BLE001
        print("[doc] %s: %s %s" % (name, type(e).__name__, str(e)[:120]))
        return c.get("items") or []
    if not isinstance(items, list):
        items = [items]
    cache[name] = {"etag": et2 or et, "items": items}
    return items


def lambda_handler(event, context=None, now=None):
    chain_guard.begin(event, context)
    t0 = time.time()
    now = now or datetime.now(timezone.utc)
    ny_day = now.astimezone(NY).date().isoformat()
    client = s3()
    state, _ = get_json(client, STATE)
    state = state if isinstance(state, dict) and state.get("v") == 1 else {"v": 1}
    try:
        key = fmp_key()
    except Exception:  # noqa: BLE001
        key = None
    quotes = live_quotes(key)
    stats = refresh_stats(state, key, ny_day)
    fred = refresh_fred(state, now)

    hy = B.fred_level_item("hy_ytw", "ICE BofA US HY yield to worst", fred.get("HYYTW"), "BAMLH0A0HYM2SYTW", "/credit-desk.html")
    if hy:
        hy["tip"] += ". ICE BofA US High Yield Index, semi-annual yield to worst."
    curve = treasury_curve(state, key, now)
    rates = B.yield_items(quotes, {sid: yield_rows(fred, curve, sid, f) for sid, f in
                                   (("DGS2", "year2"), ("DGS10", "year10"), ("DGS30", "year30"))}, now=now.isoformat())
    dxy = [x for x in B.index_items(quotes, stats) if x["id"] == "dxy"]
    parts = {
        "indexes": [x for x in B.index_items(quotes, stats) if x["id"] != "dxy"],
        "frontier": derived(client, state, "world", B.frontier_item),
        "rates": dxy + rates + [
            B.fred_level_item("bill4w", "4-week T-bill (secondary)", fred.get("DTB4WK"), "DTB4WK", "/treasury-auctions.html"),
            B.fred_level_item("sofr", "SOFR", merged(fred.get("SOFR"), nyfed_sofr(state, now)), "SOFR", "/repo.html", rel=True,
                              tip_extra=" (24 hours: SOFR is published each business morning for the day before)"),
        ] + derived(client, state, "global", B.btp_bund_item) + [hy],
        "fed": B.fed_balance_items(fred.get("WALCL")) + derived(client, state, "buyers", B.fed_buying_items)
               + derived(client, state, "auction", lambda d: B.auction_item(d, ny_day)),
        "plumbing": derived(client, state, "fails", B.fails_items),
        "flows": derived(client, state, "funds", B.etf_flow_items),
        "movers": derived(client, state, "market_map", lambda d: B.movers_items(d.get("tiles"), "stock"))
                  + derived(client, state, "etf_map", lambda d: B.movers_items(d.get("tiles"), "etf")),
    }
    doc = B.build(parts, now)
    doc.update({"engine": ENGINE, "version": VERSION, "ny_day": ny_day, "source": SOURCE,
                "quotes": {"fmp": sum(1 for q in quotes.values() if q.get("src") == "FMP"),
                           "yahoo": sum(1 for q in quotes.values() if q.get("src") == "Yahoo"),
                           "missing": [s for s in all_symbols() if s not in quotes]},
                "how_flash_works": "An index flashes green or red when today's move is at least twice its usual daily move "
                                   "(the spread of its daily changes over the last 60 days), or at least 1.25 times it and among "
                                   "the band's three biggest moves, or when it keeps a run of 3+ days the same way going with a "
                                   "bigger than usual move.",
                "elapsed_seconds": round(time.time() - t0, 2)})
    put_json(client, DOC, doc, max_age=60)
    state["last_run"] = doc["generated_at"]
    put_json(client, STATE, state, max_age=0)
    print("[top-band] %d items, %d flashing, quotes %s, %.1fs" % (doc["n"], len(doc["flashing"]), doc["quotes"], doc["elapsed_seconds"]))
    return {"ok": True, "n": doc["n"], "flashing": doc["flashing"], "missing": doc["quotes"]["missing"]}

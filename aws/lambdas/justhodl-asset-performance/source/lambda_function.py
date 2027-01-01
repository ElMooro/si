"""justhodl-asset-performance -- how every asset class performed over the day, week, month, quarter, half year and year.

Khalid, 2026-12-16: "Create an engine that tracks all the different asset class such as gold, bitcoin, ethereum, sp500,
top stocks and etfs performance for the day, week, month, quarter, half year and year. Make sure you use heatmaps for
visuals."

Groups: key assets, the largest S&P 500 members (from the site's S&P 500 market map, data/market-map.json), the largest
plain ETFs (from the site's fund universe, data/etf-universe/funds.json), crypto, metals, energy and farm, US indexes and
styles, world stock markets, US sectors and industries, bonds and currencies against the dollar.

Source: Financial Modeling Prep daily closes (prices, not dividends), banked privately per symbol
(asset-performance-bank/<symbol>.json.gz): the first run takes each symbol's whole history from 1990, later runs the
last two weeks. A symbol FMP does not serve falls back to the site's price warehouse, else it is left out and named.

Writes data/asset-performance.json (returns over every window, 52-week high and low, the last 21 sessions' closes,
group medians and breadth, leaders and laggards) and data/asset-performance/history.json (month-end closes since
December 1995 for the year, half-year, quarter and year-over-year heat maps). Descriptive: no signal is logged, nothing
is started.
"""
from __future__ import annotations

# No bank-first FMP shim here: the engine keeps its own per-symbol bank, and the shim answers a from/to window from the
# warehouse's shorter histories (1.0.0's first run got 2007 starts instead of the 1990s), so every call goes to FMP.

from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import gzip
import json
import os
import time
import urllib.parse
import urllib.request

import ap_build as B
import ap_universe as U
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE = "justhodl-asset-performance"
VERSION = "1.0.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/asset-performance.json"
HIST = "data/asset-performance/history.json"
STATE = "data/asset-performance/_state.json"
BANK = "asset-performance-bank/v2/"   # v1 held warehouse-length histories; v2 refills from FMP
WAREHOUSE = "data/warm/fmp/historical-price-eod-full/%s.json.gz"
MARKET_MAP = "data/market-map.json"
ETF_FUNDS = "data/etf-universe/funds.json"
UA = "JustHodl-AssetPerformance/1.0"
WINDOWS = [("1990-01-01", "2001-12-31"), ("2002-01-01", "2013-12-31"), ("2014-01-01", None)]
SOURCE = {"name": "Financial Modeling Prep", "url": "https://site.financialmodelingprep.com/",
          "note": "Daily closes (price change, dividends not added). Currencies as their value in dollars."}


def fmp_key():
    from managed_secret import managed_secret
    return managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))


def s3():
    import boto3
    return boto3.client("s3")


def http_json(url, timeout=60, tries=3):
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read())
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1.5 * (k + 1))
    raise last


def get_json(client, key):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return json.loads(raw)


def put_json(client, key, obj, gz=False, max_age=300):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body, 6)
        extra["ContentEncoding"] = "gzip"
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)


def bank_key(sym):
    return BANK + urllib.parse.quote(sym, safe="") + ".json.gz"


def fmp_rows(key, sym, since, to=None):
    url = "https://financialmodelingprep.com/stable/historical-price-eod/light?symbol=%s&from=%s%s&apikey=%s" % (
        urllib.parse.quote(sym), since, ("&to=" + to) if to else "", urllib.parse.quote(key))
    data = http_json(url)
    if not isinstance(data, list):
        return []
    return B.clean([(x.get("date"), x.get("price", x.get("close"))) for x in data if isinstance(x, dict)])


def warehouse_rows(client, sym):
    rows = get_json(client, WAREHOUSE % urllib.parse.quote(sym, safe=""))
    if not isinstance(rows, list):
        return []
    return B.clean([(x.get("date"), x.get("close")) for x in rows if isinstance(x, dict)])


def refresh(client, key, sym, today, retry_missing):
    """(sym, series, note): the bank brought up to date; a symbol FMP does not serve falls back to the warehouse."""
    held = get_json(client, bank_key(sym))
    rows = B.clean(held.get("rows")) if isinstance(held, dict) else []
    if held and held.get("missing") and not retry_missing:
        return sym, [], "not served (asked again on Mondays)"
    def whole():
        out = []
        for a, b in WINDOWS:              # FMP answers at most 5,000 rows a call
            out += fmp_rows(key, sym, a, b)
        return B.clean(out)
    note = "fmp"
    try:
        if rows:
            new = fmp_rows(key, sym, (date.fromisoformat(rows[-1][0]) - timedelta(days=14)).isoformat())
            if B.rebased(rows, new):      # a split or a revised history: the banked closes no longer match FMP's
                new, rows, note = whole(), [], "history read again (FMP's closes changed, e.g. a split)"
        else:
            new = whole()
    except Exception as e:  # noqa: BLE001
        return sym, rows, "kept the bank (%s)" % type(e).__name__
    if not rows and not new:
        wh = warehouse_rows(client, sym)
        if wh:
            put_json(client, bank_key(sym), {"sym": sym, "rows": wh, "src": "warehouse", "at": today}, gz=True)
            return sym, wh, "from the site's price warehouse"
        put_json(client, bank_key(sym), {"sym": sym, "rows": [], "missing": True, "at": today}, gz=True)
        return sym, [], "not served"
    merged = dict(rows)
    merged.update(dict(new))
    series = sorted(merged.items())
    if new or not held:
        put_json(client, bank_key(sym), {"sym": sym, "rows": series, "src": "fmp", "at": today}, gz=True)
    return sym, series, note


def fmp_sym(t):
    return str(t).replace(".", "-").upper()


def top_stocks(client, notes):
    """the largest S&P 500 members by market value, from the site's S&P 500 market map."""
    doc = get_json(client, MARKET_MAP)
    tiles = (doc or {}).get("tiles") or []
    caps = {}
    for t in tiles:
        s, mc = fmp_sym(t.get("t")), t.get("mc")
        if not s or not isinstance(mc, (int, float)) or mc <= 0:
            continue
        s = U.DUAL.get(s, s)
        caps[s] = max(caps.get(s, 0), float(mc))
    if len(caps) < U.N_STOCKS:
        notes["_stocks"] = "S&P 500 market map not read; the fallback list of the largest members is used"
        return [(s, None) for s in U.FALLBACK_STOCKS[:U.N_STOCKS]]
    best = sorted(caps.items(), key=lambda kv: -kv[1])[:U.N_STOCKS]
    return best


def top_funds(client, notes):
    """the largest plain (not leveraged, not inverse) ETFs by assets, from the site's fund universe."""
    doc = get_json(client, ETF_FUNDS) or {}
    cols, rows = doc.get("columns") or [], doc.get("rows") or []
    if not cols or not rows:
        notes["_etfs"] = "fund universe not read; the fallback list of the largest funds is used"
        return [(s, None) for s in U.FALLBACK_ETFS[:U.N_ETFS]]
    ix = {c: i for i, c in enumerate(cols)}
    out = []
    for r in rows:
        try:
            t, aum, lev = r[ix["t"]], r[ix["aum"]], r[ix["lev"]]
        except (KeyError, IndexError):
            continue
        if not t or lev or not isinstance(aum, (int, float)) or aum <= 0:
            continue
        out.append((fmp_sym(t), float(aum)))
    out.sort(key=lambda kv: -kv[1])
    seen, pick = set(), []
    for t, aum in out:
        if t not in seen:
            seen.add(t)
            pick.append((t, aum))
        if len(pick) >= U.N_ETFS:
            break
    return pick


def names_and_caps(key, syms):
    """company and fund names (and market values) from one FMP batch quote per 50 symbols."""
    out = {}
    for i in range(0, len(syms), 50):
        part = syms[i:i + 50]
        try:
            data = http_json("https://financialmodelingprep.com/stable/batch-quote?symbols=%s&apikey=%s" % (
                urllib.parse.quote(",".join(part)), urllib.parse.quote(key)))
        except Exception:  # noqa: BLE001
            continue
        for q in data if isinstance(data, list) else []:
            if isinstance(q, dict) and q.get("symbol"):
                out[q["symbol"]] = {"name": q.get("name"), "cap": q.get("marketCap")}
    return out


def run(event=None):
    event = event or {}
    t0 = time.time()
    client = s3()
    key = fmp_key()
    if not key:
        raise RuntimeError("no FMP key")
    today = date.today().isoformat()
    retry = bool(event.get("retry_missing")) or date.today().weekday() == 0
    notes = {}
    stocks = top_stocks(client, notes)
    funds = top_funds(client, notes)
    q = names_and_caps(key, [s for s, _ in stocks] + [s for s, _ in funds])
    meta = {}
    for s, cap in stocks:
        meta[s] = {"cap": cap or (q.get(s) or {}).get("cap")}
    for s, aum in funds:
        meta[s] = {"aum": aum or (q.get(s) or {}).get("cap")}
    groups = []
    for g in U.GROUPS:
        g = dict(g)
        if g["id"] == "stocks":
            g["rows"] = [(s, (q.get(s) or {}).get("name") or s, "stock") for s, _ in stocks]
        elif g["id"] == "etfs":
            g["rows"] = [(s, (q.get(s) or {}).get("name") or s, "fund") for s, _ in funds]
        groups.append(g)
    syms = []
    for g in groups:
        for s, _, _ in g["rows"]:
            if s not in syms:
                syms.append(s)
    series = {}
    with ThreadPoolExecutor(max_workers=8) as pool:
        for sym, ser, note in pool.map(lambda s: refresh(client, key, s, today, retry), syms):
            series[sym] = ser
            if note != "fmp":
                notes[sym] = note
    kinds = {s: k for g in groups for s, _, k in g["rows"]}
    for s in list(series):
        if kinds.get(s) == "fx" and s.startswith("USD"):
            series[s] = B.invert(series[s])            # the currency's value in dollars
    spx = series.get(U.SPX) or []
    market_day = spx[-1][0] if spx else today
    sessions = [d for d, _ in spx[-21:]]
    assets, gdocs, leaders, hist = B.build(groups, series, meta, market_day, sessions)
    left_out = sorted(s for s in syms if not any(a["s"] == s for a in assets))
    generated = datetime.now(timezone.utc).isoformat(timespec="seconds")
    doc = {"engine": ENGINE, "version": VERSION, "generated_at": generated, "as_of": market_day,
           "windows": [{"k": k, "label": lab} for k, lab in U.WINDOWS], "benchmark": U.SPX,
           "sessions": sessions, "groups": gdocs, "assets": assets, "leaders": leaders,
           "coverage": {"symbols": len(syms), "read": len(assets), "left_out": left_out,
                        "stale": [a["s"] for a in assets if a.get("stale")],
                        "notes": {k: v for k, v in notes.items()}},
           "source": SOURCE,
           "method": ["Each asset is read on its own last close: a week is the last close against the last close on or before "
                      "the same day a week earlier; a month, quarter, half year and year are the same day 1, 3, 6 and 12 months "
                      "earlier; the day is the last close against the one before; year to date is against the last close of "
                      "the previous year.",
                      "Prices only: a fund's dividends are not added, so a bond fund's return here is lower than its total "
                      "return (the cross-asset returns page shows total returns).",
                      "Currencies are their value in dollars, so green means the currency gained against the dollar; the "
                      "dollar index is the dollar against six major currencies.",
                      "Top stocks are the %d largest S&P 500 members by market value; top ETFs the %d largest plain funds by "
                      "assets (leveraged and inverse funds left out). Both lists are picked again every run." % (U.N_STOCKS, U.N_ETFS),
                      "World indexes are in their own currencies. A row whose last close is more than %d days older than the "
                      "S&P 500's is marked stale and kept out of the leaders." % B.STALE_DAYS]}
    histdoc = {"engine": ENGINE, "version": VERSION, "generated_at": generated, "as_of": market_day,
               "from": B.HIST_FROM, "note": "Month-end closes; the last value of each row is the latest close.", "rows": hist}
    doc["elapsed_seconds"] = round(time.time() - t0, 1)
    head = {k: (leaders[k]["best"][0]["s"] if leaders[k]["best"] else None) for k in B.WIN_KEYS}
    if event.get("dry"):
        return {"dry": True, "as_of": market_day, "read": len(assets), "left_out": left_out, "best": head}
    put_json(client, DOC, doc)
    put_json(client, HIST, histdoc, max_age=3600)
    put_json(client, STATE, {"engine": ENGINE, "version": VERSION, "at": generated, "as_of": market_day, "read": len(assets),
                             "left_out": left_out, "elapsed_seconds": doc["elapsed_seconds"]})
    return {"ok": True, "as_of": market_day, "read": len(assets), "left_out": left_out, "best": head,
            "elapsed_seconds": doc["elapsed_seconds"]}


def lambda_handler(event, context):
    return run(event)

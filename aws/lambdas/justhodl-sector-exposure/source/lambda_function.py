"""justhodl-sector-exposure - heat maps and charts for the Sector Exposure Research page (sector-tilt.html).

Khalid, 2026-12-16: "Sector exposure Research needs visuals and heatmaps."

Reads, all already in the system:
  * daily closes of SPY and the 11 SPDR sector funds from justhodl-asset-performance's bank (asset-performance-bank/v2/,
    refreshed 22:45 UTC from Financial Modeling Prep); a fund missing there or older than 4 days is topped up from FMP;
  * the S&P 500 sector indexes before the funds began (FMP, from 1990; real estate from Yahoo, from 2001), banked once
    under sector-exposure-bank/v1/ (that history does not change);
  * sector weights, advancers/decliners and the largest members from the S&P 500 market map (data/market-map.json).
Writes data/sector-exposure.json (page), data/sector-exposure/weights.json (each day's sector weights, kept 3 years),
data/sector-exposure/_state.json.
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

import sx_build as B
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE = "justhodl-sector-exposure"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/sector-exposure.json"
WEIGHTS = "data/sector-exposure/weights.json"
STATE = "data/sector-exposure/_state.json"
AP_BANK = "asset-performance-bank/v2/"
IDX_BANK = "sector-exposure-bank/v1/"
MARKET_MAP = "data/market-map.json"
UA = "JustHodl-SectorExposure/1.0"
# where a sector's history before its fund comes from, tried in order; the first with closes before the fund wins.
# Communication services has none: the old telecom sector it replaced in 2018 held other companies.
PRE = {
    "XLK": [("fmp", "^SP500-45")], "XLF": [("fmp", "^SP500-40")], "XLV": [("fmp", "^SP500-35")],
    "XLY": [("fmp", "^SP500-25")], "XLI": [("fmp", "^SP500-20")], "XLP": [("fmp", "^SP500-30")],
    "XLE": [("fmp", "^SP500-10"), ("fmp", "^GSPE"), ("yahoo", "^GSPE")], "XLU": [("fmp", "^SP500-55")],
    "XLB": [("fmp", "^SP500-15")], "XLRE": [("yahoo", "^SP500-60"), ("fmp", "^SP500-60")],
}
SOURCE = [
    {"name": "Financial Modeling Prep", "url": "https://site.financialmodelingprep.com/",
     "note": "Daily closes of SPY and the SPDR sector funds (prices, dividends not added) and the S&P 500 sector indexes before the funds began."},
    {"name": "Yahoo Finance", "url": "https://finance.yahoo.com/", "note": "S&P 500 real estate sector index, 2001 to 2015."},
    {"name": "JustHodl S&P 500 market map", "url": "https://justhodl.ai/market-map.html",
     "note": "Sector weights, advancers and decliners and the largest members, from members' market values."},
]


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


def qsym(sym):
    return urllib.parse.quote(sym, safe="")


def fmp_rows(key, sym, since, to=None):
    url = "https://financialmodelingprep.com/stable/historical-price-eod/light?symbol=%s&from=%s%s&apikey=%s" % (
        urllib.parse.quote(sym), since, ("&to=" + to) if to else "", urllib.parse.quote(key))
    data = http_json(url)
    if not isinstance(data, list):
        return []
    return B.clean([(x.get("date"), x.get("price", x.get("close"))) for x in data if isinstance(x, dict)])


def yahoo_rows(sym, since, to):
    p1 = int(datetime.fromisoformat(since).replace(tzinfo=timezone.utc).timestamp())
    p2 = int(datetime.fromisoformat(to).replace(tzinfo=timezone.utc).timestamp())
    url = "https://query1.finance.yahoo.com/v8/finance/chart/%s?period1=%d&period2=%d&interval=1d" % (qsym(sym), p1, p2)
    j = http_json(url, tries=2)
    res = ((j or {}).get("chart") or {}).get("result") or []
    if not res:
        return []
    ts = res[0].get("timestamp") or []
    cl = (((res[0].get("indicators") or {}).get("quote") or [{}])[0]).get("close") or []
    rows = [(datetime.fromtimestamp(t, timezone.utc).date().isoformat(), c) for t, c in zip(ts, cl) if c]
    if len(rows) > 20:   # range answers can come back monthly; keep only a daily answer
        gaps = sorted((date.fromisoformat(rows[i][0]) - date.fromisoformat(rows[i - 1][0])).days for i in range(1, len(rows)))
        if gaps[len(gaps) // 2] > 5:
            return []
    return B.clean(rows)


def fund_rows(client, key, sym, today):
    held = get_json(client, AP_BANK + qsym(sym) + ".json.gz") or {}
    rows = B.clean(held.get("rows") or [])
    note = "bank"
    stale = not rows or rows[-1][0] < (date.fromisoformat(today) - timedelta(days=4)).isoformat()
    if stale and key:
        try:
            since = rows[-1][0] if rows else "1990-01-01"
            new = fmp_rows(key, sym, since)
            merged = dict(rows)
            merged.update(dict(new))
            rows = sorted(merged.items())
            note = "bank + FMP" if held else "FMP"
        except Exception as e:  # noqa: BLE001
            note = "bank only (%s)" % type(e).__name__
    elif not rows:
        note = "missing"
    return sym, rows, note


def index_rows(client, key, fund, fund_first):
    """the banked pre-fund history of a sector, fetched once."""
    bk = IDX_BANK + qsym(fund) + ".json.gz"
    held = get_json(client, bk)
    if held and held.get("rows"):
        return held.get("src"), B.clean(held["rows"]), "bank"
    to = (date.fromisoformat(fund_first) + timedelta(days=120)).isoformat()
    tried = []
    for prov, sym in PRE.get(fund, []):
        try:
            rows = fmp_rows(key, sym, "1990-01-01", to) if prov == "fmp" else yahoo_rows(sym, "1990-01-01", to)
        except Exception as e:  # noqa: BLE001
            tried.append("%s %s: %s" % (prov, sym, type(e).__name__))
            continue
        if rows and rows[0][0] < fund_first:
            src = {"provider": prov, "symbol": sym}
            put_json(client, bk, {"fund": fund, "src": src, "rows": rows, "at": date.today().isoformat()}, gz=True)
            return src, rows, "fetched"
        tried.append("%s %s: %d closes" % (prov, sym, len(rows)))
    if tried:
        put_json(client, bk, {"fund": fund, "src": None, "rows": [], "tried": tried, "at": date.today().isoformat()}, gz=True)
    return None, [], "; ".join(tried) or "none"


def append_weights(prev, as_of, rows, keep_days=1100):
    prev = prev if isinstance(prev, dict) and isinstance(prev.get("days"), list) else {"days": []}
    w = {r["s"]: r.get("w") for r in rows if not r.get("bench") and r.get("w") is not None}
    if not w:
        return prev
    days = [d for d in prev["days"] if d.get("d") != as_of]
    days.append({"d": as_of, "w": w})
    days.sort(key=lambda d: d["d"])
    return {"days": days[-keep_days:]}


def run(event=None):
    event = event or {}
    t0 = time.time()
    client = s3()
    key = fmp_key()
    today = date.today().isoformat()
    syms = [B.BENCH] + [f for f, *_ in B.SECTORS]
    series, notes = {}, {}
    with ThreadPoolExecutor(max_workers=6) as pool:
        for sym, rows, note in pool.map(lambda s: fund_rows(client, key, s, today), syms):
            series[sym] = rows
            if note != "bank":
                notes[sym] = note
    idx, pre = {}, {}
    for fund, _name, idx_sym, _ in B.SECTORS:
        if not series.get(fund) or fund not in PRE:
            continue
        src, rows, note = index_rows(client, key, fund, series[fund][0][0])
        if rows:
            idx[idx_sym] = rows
            pre[fund] = {"src": src, "from": rows[0][0]}
        elif note != "bank":
            notes[fund + " before fund"] = note
    mmap = get_json(client, MARKET_MAP) or {}
    body = B.build(series, idx, mmap, today)
    for r in body["rows"]:
        if r["s"] in pre:
            r["pre"] = pre[r["s"]]
    generated = datetime.now(timezone.utc).isoformat(timespec="seconds")
    wprev = get_json(client, WEIGHTS)
    wdoc = append_weights(wprev, body["as_of"], body["rows"])
    doc = {"engine": ENGINE, "version": VERSION, "generated_at": generated, "as_of": body["as_of"],
           "benchmark": {"s": B.BENCH, "name": "S&P 500 (SPY)"},
           "windows": [{"k": k, "label": lab} for k, lab in B.WIN],
           "read": B.read(body), "rows": body["rows"], "months": body["months"], "mrows": body["mrows"],
           "corr": body["corr"], "rotation": body["rotation"], "daily": body["daily"],
           "weights_history": wdoc["days"][-260:],
           "market_map_at": mmap.get("generated_at") or mmap.get("as_of"),
           "coverage": {"read": [r["s"] for r in body["rows"]], "notes": notes},
           "source": SOURCE,
           "method": [
               "Returns are price changes (dividends left out) of SPY for the S&P 500 and the SPDR sector funds. A window is the "
               "last close against the last close on or before the same day that many weeks, months or years before.",
               "Vs S&P 500 is the sector's return minus SPY's over the same dates, in percentage points.",
               "History before a fund began (most in December 1998, real estate October 2015, communication services June "
               "2018) uses the S&P 500 sector index's monthly changes chained onto the fund. Communication services starts "
               "in 2018: the telecom sector it replaced held different companies. Energy starts with its fund when no "
               "earlier index closes are available.",
               "Rotation: trend is a sector's 26-week return minus the S&P 500's, momentum the same over 4 weeks. Leading = both "
               "above zero, weakening = trend up but momentum down, lagging = both below, improving = trend down but momentum up.",
               "A turn is read from the 12-month lead over the S&P 500 and the 3-month lead: crossed above or below when the "
               "12-month lead changed sign in the last 3 months; turning up when the 12-month lead is below zero but the 3-month "
               "lead is above zero and rising; turning down the other way round.",
               "Weights are each sector's share of the S&P 500 members' market value on the site's market map."]}
    doc["elapsed_seconds"] = round(time.time() - t0, 1)
    if event.get("dry"):
        return {"dry": True, "as_of": body["as_of"], "read": doc["read"], "notes": notes}
    put_json(client, DOC, doc)
    put_json(client, WEIGHTS, wdoc, max_age=3600)
    put_json(client, STATE, {"engine": ENGINE, "version": VERSION, "at": generated, "as_of": body["as_of"],
                             "rows": len(body["rows"]), "notes": notes, "elapsed_seconds": doc["elapsed_seconds"]})
    return {"ok": True, "as_of": body["as_of"], "rows": len(body["rows"]), "notes": notes, "read": doc["read"],
            "elapsed_seconds": doc["elapsed_seconds"]}


def lambda_handler(event, context):
    return run(event)

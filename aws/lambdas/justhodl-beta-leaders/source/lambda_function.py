"""justhodl-beta-leaders - high-beta stocks running while the market's leaders go sideways.

Khalid, 2026-12-18: "Build me another indicator that measure betas running while leaders going sideways. Test it
against history for accuracy."

Reads daily closes of the S&P 500 (^GSPC), the Invesco S&P 500 High Beta fund (SPHB) and 62 large US stocks through the
site's data proxy (/yf-ohlc: the warehouse first for stocks and funds, Yahoo for ^indexes), the same bars chart.html
draws. If the proxy fails for a symbol, Yahoo's chart route is asked; if that fails too, the last good closes kept in the
engine's own private bank (beta-leaders-bank/v1/, not public) are used and the document says so.

Writes data/beta-leaders.json (today's reading, the tested record, every signal), data/beta-leaders/series.json (the
daily line the chart pane draws) and data/beta-leaders/_state.json. Starts nothing and logs no signal.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gzip
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request

import bl_build as B

ENGINE = "justhodl-beta-leaders"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/beta-leaders.json"
SERIES = "data/beta-leaders/series.json"
STATE = "data/beta-leaders/_state.json"
BANK = "beta-leaders-bank/v1/closes.json.gz"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
YAHOO = "https://query1.finance.yahoo.com/v8/finance/chart/"
UA = "Mozilla/5.0 (JustHodl beta-leaders)"
SOURCE = [
    {"name": "JustHodl data proxy (warehouse, then Yahoo Finance)", "url": "https://justhodl.ai/chart.html",
     "note": "Daily closes of the S&P 500, SPHB and 62 large US stocks: the same bars the chart draws."},
    {"name": "Invesco S&P 500 High Beta ETF (SPHB)", "url": "https://www.invesco.com/us/financial-products/etfs/product-detail?audienceType=Investor&ticker=SPHB",
     "note": "The 100 S&P 500 members with the highest 12-month beta, rebalanced each quarter; used from June 2012."},
]


def s3():
    import boto3
    return boto3.client("s3")


def get(url, timeout=60):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read())


def day(ts):
    # Yahoo stamps the session open, the warehouse 00:00-20:00 UTC of the session date: the UTC date is the session date
    return datetime.fromtimestamp(ts / 1000 if ts > 1e11 else ts, tz=timezone.utc).strftime("%Y-%m-%d")


def from_proxy(sym):
    q = "&nowarehouse=1" if sym.startswith("^") else ""
    js = get("%s/yf-ohlc?symbol=%s&range=max&interval=1d%s" % (PROXY, urllib.parse.quote(sym), q))
    out = []
    for b in js.get("bars") or js.get("data") or []:
        if isinstance(b, dict):
            t, c = b.get("time") or b.get("t"), b.get("close") or b.get("c")
        else:
            t, c = b[0], b[4] if len(b) > 4 else b[-1]
        if t is not None and c is not None:
            out.append((day(t) if isinstance(t, (int, float)) else str(t)[:10], c))
    return B.clean(out)


def from_yahoo(sym):
    js = get("%s%s?interval=1d&period1=0&period2=%d" % (YAHOO, urllib.parse.quote(sym), int(time.time())))
    res = js["chart"]["result"][0]
    q = res["indicators"]["quote"][0]["close"]
    return B.clean([(day(t), c) for t, c in zip(res["timestamp"], q) if c is not None])


def is_daily(rows):
    if len(rows) < 250:
        return False
    tail = [datetime.strptime(d, "%Y-%m-%d") for d, _ in rows[-260:]]
    gaps = sorted((b - a).days for a, b in zip(tail, tail[1:]))
    return gaps[len(gaps) // 2] <= 3


def fetch(sym):
    why = []
    for name, fn in (("proxy", from_proxy), ("yahoo", from_yahoo)):
        try:
            rows = fn(sym)
            if is_daily(rows):
                return sym, rows, name
            why.append("%s: %d bars, not daily" % (name, len(rows)))
        except Exception as e:  # noqa: BLE001
            why.append("%s: %s" % (name, str(e)[:80]))
    return sym, None, "; ".join(why)


def read_bank(client):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=BANK)["Body"].read()
        return json.loads(gzip.decompress(raw))
    except Exception:  # noqa: BLE001
        return {}


def put_json(client, key, obj, max_age=900):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    client.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json",
                      CacheControl="max-age=%d" % max_age)


def run(event=None):
    event = event or {}
    t0 = time.time()
    client = s3()
    bank = read_bank(client)
    syms = [B.LEADER, B.FUND] + B.BASKET
    closes, src, notes = {}, {}, {}
    with ThreadPoolExecutor(max_workers=8) as pool:
        for sym, rows, how in pool.map(fetch, syms):
            if rows:
                closes[sym], src[sym] = rows, how
                continue
            old = bank.get(sym)
            if old:
                closes[sym], src[sym] = [tuple(r) for r in old], "bank"
                notes[sym] = "used kept closes to %s (%s)" % (old[-1][0], how)
            else:
                notes[sym] = how
    for must in (B.LEADER, B.FUND):
        if must not in closes:
            raise RuntimeError("%s missing: %s" % (must, notes.get(must)))
    doc, series = B.build(closes)
    generated = datetime.now(timezone.utc).isoformat(timespec="seconds")
    doc.update({"engine": ENGINE, "version": VERSION, "generated_at": generated, "source": SOURCE,
                "coverage": {"symbols": len(closes), "of": len(syms), "notes": notes,
                             "from_bank": sorted(s for s, h in src.items() if h == "bank")},
                "series_url": "/" + SERIES})
    ser = {"engine": ENGINE, "version": VERSION, "as_of": doc["as_of"], "generated_at": generated,
           "rule": {"pct": B.RULE["pct"], "strong": B.RULE["strong"], "sideways": B.RULE["sideways"]},
           "record": B.compact(doc["record"]), "verdict": doc["verdict"], "reading": doc["reading"],
           "signals": [[e["d"], 1 if e["strong"] else 0] for e in doc["events"]], **series}
    doc["elapsed_seconds"] = round(time.time() - t0, 1)
    if event.get("dry"):
        return {"dry": True, "reading": doc["reading"], "verdict": doc["verdict"], "notes": notes}
    put_json(client, DOC, doc)
    put_json(client, SERIES, ser, max_age=1800)
    fresh = {s: [list(r) for r in rows] for s, rows in closes.items() if src.get(s) != "bank"}
    keep = dict(bank)
    keep.update(fresh)
    client.put_object(Bucket=BUCKET, Key=BANK, Body=gzip.compress(json.dumps(keep, separators=(",", ":")).encode(), 6),
                      ContentType="application/json")
    put_json(client, STATE, {"engine": ENGINE, "version": VERSION, "at": generated, "as_of": doc["as_of"],
                             "symbols": len(closes), "notes": notes, "signals": len(doc["events"]),
                             "elapsed_seconds": doc["elapsed_seconds"]})
    return {"ok": True, "as_of": doc["as_of"], "reading": doc["reading"], "verdict": doc["verdict"],
            "symbols": len(closes), "notes": notes, "elapsed_seconds": doc["elapsed_seconds"]}


def lambda_handler(event, context):
    return run(event)

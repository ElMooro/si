"""justhodl-world-growth - every country's real GDP growth each quarter, the way Bloomberg's world economic monitor shows it: the quarter's
growth and its annual rate, growth on a year now, a quarter and a year ago, its place in history since 1996, two quarters of shrinking in a
row, beside the country's inflation and real policy rate (the world inflation book) and its stock market over 12 months; the world year by
year since 1990, and a test of whether countries speeding up came before better stock markets.

Khalid, 2026-12-31 02:55 UTC: "Keep adding all the bloomberg tools to my system . The ones missing from my system". Sources: OECD quarterly
national accounts (real GDP growth of every OECD country and the G20, OECD Data Explorer, CC BY 4.0: free to use with credit), the world
inflation book (BIS figures, data/world-inflation.json) and the stock index bank the Global markets desk keeps (only percentage changes are
published). Daily; writes only on change.
"""
from __future__ import annotations

from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor
import gzip
import hashlib
import json
import os
import time
import urllib.request

import wg_build as B

ENGINE = "justhodl-world-growth"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/world-growth.json"
STATE = "data/world-growth/_state.json"
INFL = "data/world-inflation.json"
IDX = "data/warm/fmp/historical-price-eod-full/%s.json.gz"
OECD = ("https://sdmx.oecd.org/public/rest/data/OECD.SDD.NAD,DSD_NAMAIN1@DF_QNA_EXPENDITURE_GROWTH_%s,/"
        "Q.Y..S1.S1.B1GQ._Z._Z._Z.PC.L..?format=csvfile&startPeriod=1990-Q1")
UA = "Mozilla/5.0 (JustHodl world growth)"
CREDIT = "Source: OECD (2026), Quarterly National Accounts, real GDP growth (OECD Data Explorer), licensed CC BY 4.0; inflation and policy rates: Bank for International Settlements (BIS). Arranged and tested by JustHodl."
SOURCE = [{"name": "OECD quarterly GDP growth, OECD countries", "url": "https://data-explorer.oecd.org/"},
          {"name": "OECD quarterly GDP growth, G20", "url": "https://data-explorer.oecd.org/"},
          {"name": "World inflation and real rates (BIS)", "url": "/world-inflation.html"}]


def s3():
    import boto3
    return boto3.client("s3")


def get_json(client, key):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    except Exception:  # noqa: BLE001
        return None


def put_json(client, key, obj, gz=True, max_age=3600):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False, ensure_ascii=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body, 6)
        extra["ContentEncoding"] = "gzip"
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)
    return len(body)


def fetch(url, tries=3):
    last = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=180) as r:
                return r.read().decode("utf-8-sig", "replace")
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(6 * (k + 1))
    raise last


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    client = s3()
    now = datetime.now(timezone.utc)
    texts = [fetch(OECD % "OECD")]
    try:
        texts.append(fetch(OECD % "G20"))
    except Exception as e:  # noqa: BLE001 - the OECD table alone still gives most countries
        log("G20 table: %s" % e)
    g = B.read_oecd(*texts)
    if len(g) < 30 or "USA" not in g:
        raise RuntimeError("too few growth series: %d" % len(g))
    wc = {r["a"]: r for r in (get_json(client, INFL) or {}).get("rows") or []}

    def closes(item):
        a, sym = item
        d = get_json(client, IDX % sym)
        rows = d if isinstance(d, list) else ((d or {}).get("historical") or [])
        return a, B.month_closes(rows)
    with ThreadPoolExecutor(8) as pool:
        px = {a: c for a, c in pool.map(closes, B.INDEX.items()) if len(c) >= 24}
    log("growth areas %d, inflation rows %d, stock indexes %d in %.0f s" % (len(g), len(wc), len(px), time.time() - t0))
    doc = B.build(g, wc, px, now.date())
    stamp = hashlib.sha256(json.dumps([doc["newest"], [(r["a"], r["q"], r["yy"], r["qq"], r["cpi"], r["stock12"]) for r in doc["rows"]], VERSION]).encode()).hexdigest()[:16]
    old = get_json(client, STATE) or {}
    if old.get("stamp") == stamp and not event.get("force"):
        log("nothing new")
        return {"ok": True, "unchanged": True}
    generated = now.isoformat(timespec="seconds")
    doc.update({"engine": ENGINE, "version": VERSION, "generated_at": generated, "source": SOURCE, "credit": CREDIT,
                "note": "Growth is real GDP, seasonally adjusted, as the OECD publishes it today (later revisions included). Quarter growth is against the quarter before; its annual rate compounds it over four quarters. Stock markets are each country's main index in its own currency, price only."})
    if event.get("dry"):
        return {"dry": True, "read": doc["read"], "counts": doc["counts"], "test": doc["test"], "newest": doc["newest"]}
    size = put_json(client, DOC, doc, max_age=1800)
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "stamp": stamp, "doc_bytes": size, "newest": doc["newest"], "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False, max_age=300)
    log("wrote %d bytes; %s" % (size, doc["read"]))
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)

#!/usr/bin/env python3
"""ops 14844 - read-only: every stored daily price file that holds bars of another frequency among the days. The chart banks
(data/warm/tv-bars/universe/) were read from outside; this lists files the index does not name, and reads the symbol directory's
saved answers (data/series-cache/), which were copied from those banks. It also asks what Yahoo gives for a currency's close."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
P = "https://justhodl-data-proxy.raafouis.workers.dev"
CAP = 6 * 1024 ** 3


def look(s3, key):
    try:
        raw = s3.get_object(Bucket=B, Key=key)["Body"].read()
        d = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    except Exception as ex:  # noqa: BLE001
        return key, "unreadable %s" % type(ex).__name__
    rows = d.get("ohlc") if isinstance(d, dict) else None
    if not isinstance(rows, list) or len(rows) < 30:
        return None
    c = Counter(str(r[0])[:10] for r in rows if isinstance(r, list) and r)
    try:
        wk = [k for k in c if date.fromisoformat(k).weekday() > 4]
    except ValueError:
        return None
    dbl = sum(v - 1 for v in c.values())
    coin = len(wk) > 0.2 * len(c)
    if not dbl and (coin or not wk):
        return ("clean",)
    return ("flag", d.get("id"), len(rows), len(wk), dbl, coin, str(d.get("source"))[:90], d.get("last"), key[18:32], sorted(wk)[-1:] )


def main():
    from ops_report import report
    import boto3
    from botocore.config import Config
    with report("ops_14844_mixed_daily_bars_survey") as r:
        s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=64))
        idx = json.loads(s3.get_object(Bucket=B, Key="data/warm/tv-bars/universe/_index.json")["Body"].read())
        named = {v.get("key") for v in idx["symbols"].values()}
        pg = s3.get_paginator("list_objects_v2")
        files = [o for p in pg.paginate(Bucket=B, Prefix="data/warm/tv-bars/universe/") for o in p.get("Contents") or []]
        r.log("universe files %d, not in the index: %s" % (len(files), [o["Key"].rsplit("/", 1)[1] for o in files if o["Key"] not in named][:60]))
        v = s3.list_object_versions(Bucket=B, Prefix="data/warm/tv-bars/universe/I__SPX").get("Versions") or []
        r.log("I__SPX versions: %s" % [(str(x["LastModified"])[:16], x["Size"]) for x in v][:12])
        cache = [o for p in pg.paginate(Bucket=B, Prefix="data/series-cache/") for o in p.get("Contents") or []]
        total = sum(o["Size"] for o in cache)
        r.log("series-cache: %d files, %.2f GB" % (len(cache), total / 1024 ** 3))
        if total <= CAP:
            t0 = time.time()
            with ThreadPoolExecutor(48) as ex:
                res = [x for x in ex.map(lambda o: look(s3, o["Key"]), cache) if x]
            flags = [x for x in res if x[0] == "flag"]
            r.log("read in %.0f s: %d with daily bars clean, %d flagged, %d unreadable" % (time.time() - t0, sum(x[0] == "clean" for x in res), len(flags), sum(len(x) == 2 for x in res)))
            flags.sort(key=lambda x: (-x[4], -x[3]))
            for x in flags[:260]:
                r.log("%s n=%d weekend=%d double=%d%s last=%s %s %s [%s]" % (x[1], x[2], x[3], x[4], " coin" if x[5] else "", x[7], x[9], x[8], x[6]))
        for sym in ("EURUSD=X", "USDJPY=X"):
            for u in ("https://query1.finance.yahoo.com/v8/finance/chart/%s?interval=1d&range=1mo" % sym, "%s/yf-ohlc?symbol=%s&range=1mo" % (P, sym)):
                try:
                    with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0"}), timeout=40) as f:
                        d = json.loads(f.read())
                    if "chart" in d:
                        z = d["chart"]["result"][0]
                        q = z["indicators"]["quote"][0]
                        rows = [[t, q["open"][i], q["high"][i], q["low"][i], q["close"][i]] for i, t in enumerate(z["timestamp"])]
                        m = z["meta"]
                        r.log("%s yahoo: offset %s zone %s price %s at %s" % (sym, m.get("gmtoffset"), m.get("exchangeTimezoneName"), m.get("regularMarketPrice"), m.get("regularMarketTime")))
                    else:
                        rows = [[b["time"], b["open"], b["high"], b["low"], b["close"]] for b in d.get("bars") or []]
                        r.log("%s chart route: %d bars, %s, %s" % (sym, len(rows), d.get("source"), d.get("warehouse_key")))
                    for b in rows[-9:]:
                        r.log("   %s %s" % (datetime.fromtimestamp(b[0], timezone.utc).strftime("%a %Y-%m-%d %H:%M"), [round(x, 5) if x else x for x in b[1:]]))
                except Exception as ex:  # noqa: BLE001
                    r.log("%s: %s" % (sym, repr(ex)[:140]))


if __name__ == "__main__":
    main()

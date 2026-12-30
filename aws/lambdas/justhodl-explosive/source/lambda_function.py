"""justhodl-explosive 1.0.0: the stocks and funds whose moves are big in both directions, every day after the closes bank.

Khalid, 2026-12-30: "Add an engine and page and an icon for it inside the bloomberg go that tracks the most explosive stocks and etfs the
ones that once they pump or dump. They pump or dump big".

Reads   explosive-bank/v1/live.bin.gz, moves.json.gz (private; the monthly record, scripts/explosive/, GitHub workflow explosive-record.yml)
        sharadar-bank/{sep,sfp}/d/ the day files since then, sharadar-bank/actions.json.gz splits, payouts and new tickers (private)
        data/stock-order.json market values and leaders, data/explosive/record.json the months so far
Writes  data/explosive.json, data/explosive/m/<n>.json (every move of every name since 1998: dates and sizes, no price)
Once a day, about a minute; starts nothing."""
import gzip
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor

import xp_build as B

BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
BANK = "explosive-bank/v1/"
OUT = "data/explosive.json"
SOURCES = [{"name": "Sharadar", "url": "https://sharadar.com/", "note": "Daily prices of US stocks and funds since December 31, 1997, companies that no longer trade included"},
           {"name": "Leaders desk", "url": "/leaders.html", "note": "Market values and the leaders of each industry"},
           {"name": "Smart money footprints", "url": "/smart-money-footprints.html", "note": "Fund names and which ones are leveraged or inverse"}]


def raw(s3, key):
    b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b


def newer(s3, kind, day):
    """the dates of the day files after the record's last day"""
    out = []
    for y in range(int(day[:4]), int(day[:4]) + 2):
        pre = "sharadar-bank/%s/d/%d/" % (kind, y)
        r = s3.list_objects_v2(Bucket=BUCKET, Prefix=pre, StartAfter=pre + day + ".json.gz")
        out += [o["Key"][-18:-8] for o in r.get("Contents") or []]
    return sorted(d for d in out if d > day)


def since(rows, day, last):
    """splits, payouts and new tickers dated after the record and up to the last session"""
    splits, pays, new = {}, {}, {}
    for d, a, t, _, v, contra, *_ in rows:
        if not day < d <= last:
            continue
        if a in ("split", "adrratiosplit") and v:
            splits.setdefault(t, []).append((d, float(v)))
        elif a in ("dividend", "spinoffdividend") and v:
            pays.setdefault(t, {})
            pays[t][d] = pays[t].get(d, 0.0) + float(v)
        elif a == "tickerchangefrom" and contra and contra != t:
            new[t] = contra
    return splits, pays, new


def run(s3, now=None):
    t0 = time.time()
    with ThreadPoolExecutor(6) as ex:
        live_, moves_, order_, rec_ = (ex.submit(raw, s3, k) for k in (BANK + "live.bin.gz", BANK + "moves.json.gz", "data/stock-order.json", "data/explosive/record.json"))
        head, live = B.unpack(live_.result())
        moves, order, rec = (json.loads(x.result()) for x in (moves_, order_, rec_))
        got = {k: newer(s3, k, head["day"]) for k in ("sep", "sfp")}
        days = sorted(set(got["sep"]) & set(got["sfp"]))                     # a day counts once both files are in
        files = {(k, d): ex.submit(raw, s3, "sharadar-bank/%s/d/%s/%s.json.gz" % (k, d[:4], d)) for k in got for d in days}
        tail = {d: {**json.loads(files["sep", d].result()), **json.loads(files["sfp", d].result())} for d in days}
    if days:
        splits, pays, new = since(json.loads(raw(s3, "sharadar-bank/actions.json.gz"))["rows"], head["day"], days[-1])
        B.extend(live, days, tail, splits, pays, new)
    all_days = head["days"] + days
    doc, hist = B.build(live, all_days, moves, order, rec["months"], all_days[-1])
    if sum(c["ranked"] for c in doc["counts"].values()) < 3000:
        raise RuntimeError("only %s names ranked: the page keeps yesterday's" % doc["counts"])
    doc.update(generated_at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now or time.time())), record_day=head["day"], sources=SOURCES)
    doc["seconds"] = round(time.time() - t0, 1)

    def put(key, body):
        s3.put_object(Bucket=BUCKET, Key=key, Body=json.dumps(body, separators=(",", ":"), allow_nan=False).encode(), ContentType="application/json", CacheControl="public, max-age=300")
    with ThreadPoolExecutor(12) as ex:
        list(ex.map(lambda x: put("data/explosive/m/%d.json" % x[0], x[1]), B.shards(hist).items()))
    put(OUT, doc)
    return doc


def lambda_handler(event=None, context=None):
    import boto3
    doc = run(boto3.client("s3"))
    return {"statusCode": 200, "body": json.dumps({"ok": True, "as_of": doc["as_of"], "record_day": doc["record_day"], "counts": doc["counts"], "months": len(doc["months"]), "seconds": doc["seconds"]})}

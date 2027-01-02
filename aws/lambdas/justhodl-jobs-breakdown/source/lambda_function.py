"""justhodl-jobs-breakdown - the US jobs report laid out the way Bloomberg shows it: payroll jobs industry by industry (the month's change,
3-month average, change on a year, how far each sits from its record), pay and hours, the household survey (unemployment, U-6,
participation, prime-age employment), how widely hiring spreads across industries since 1990, revisions to the last two months as first
read, every year's jobs added since 1940, and a test of whether narrow hiring came before recessions and S&P 500 falls.

Khalid, 2026-12-31 02:55 UTC: "Keep adding all the bloomberg tools to my system . The ones missing from my system". Sources: U.S. Bureau
of Labor Statistics through its public data API (Current Employment Statistics and the Current Population Survey; BLS.gov cannot vouch
for the data or analyses derived from these data after the data have been retrieved from BLS.gov), NBER recession months (USREC) through
FRED, and the S&P 500 month by month from the Shiller data set (datasets/s-and-p-500, Open Data Commons PDDL). Daily; asks the BLS only
when a new month is out.
"""
from __future__ import annotations

from datetime import datetime, timezone
import csv
import gzip
import hashlib
import io
import json
import os
import time
import urllib.parse
import urllib.request

import jb_build as B
from jb_items import ITEMS, OTHER, LONG

ENGINE = "justhodl-jobs-breakdown"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/jobs-breakdown.json"
STATE = "data/jobs-breakdown/_state.json"
BANK = "jobs-breakdown-bank/v1/bank.json.gz"
BLS = "https://api.bls.gov/publicAPI/v2/timeseries/data/"
FRED = "https://api.stlouisfed.org/fred/series/observations?"
SPX = "https://raw.githubusercontent.com/datasets/s-and-p-500/main/data/data.csv"
UA = "Mozilla/5.0 (JustHodl jobs breakdown)"
CREDIT = "Source: U.S. Bureau of Labor Statistics (Current Employment Statistics, Current Population Survey). BLS.gov cannot vouch for the data or analyses derived from these data after the data have been retrieved from BLS.gov. Recession months: NBER through FRED. Arranged and tested by JustHodl."
SOURCE = [{"name": "BLS Current Employment Statistics (payrolls, pay and hours)", "url": "https://www.bls.gov/ces/"},
          {"name": "BLS Current Population Survey (unemployment and participation)", "url": "https://www.bls.gov/cps/"},
          {"name": "NBER recession months (USREC) through FRED", "url": "https://fred.stlouisfed.org/series/USREC"}]


def secret(names, params):
    try:
        from managed_secret import managed_secret
        v = managed_secret(names, params)
        if v:
            return v
    except Exception:  # noqa: BLE001
        pass
    try:
        import boto3
        for p in params:
            try:
                return boto3.client("ssm", region_name="us-east-1").get_parameter(Name=p, WithDecryption=True)["Parameter"]["Value"]
            except Exception:  # noqa: BLE001
                continue
    except Exception:  # noqa: BLE001
        pass
    return ""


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
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body, 6)
        extra["ContentEncoding"] = "gzip"
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)
    return len(body)


def bls(ids, y0, y1, key, tries=3):
    body = json.dumps({"seriesid": ids, "startyear": str(y0), "endyear": str(y1), "registrationkey": key}).encode()
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(BLS, data=body, headers={"Content-Type": "application/json", "User-Agent": UA})
            with urllib.request.urlopen(req, timeout=120) as r:
                d = json.loads(r.read())
            if d.get("status") != "REQUEST_SUCCEEDED":
                raise RuntimeError("BLS: %s" % (d.get("message") or [""])[:1])
            return B.parse_bls((d.get("Results") or {}).get("series"))
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(4 * (k + 1))
    raise last


def fred(sid, key):
    with urllib.request.urlopen(urllib.request.Request(FRED + urllib.parse.urlencode({"series_id": sid, "api_key": key, "file_type": "json"}), headers={"User-Agent": UA}), timeout=90) as r:
        d = json.loads(r.read())
    out = {}
    for o in d.get("observations") or []:
        try:
            out[o["date"][:7]] = float(o["value"])
        except (TypeError, ValueError, KeyError):
            continue
    return out




def spx_monthly():
    """the S&P 500 month by month from the Shiller data set: {YYYY-MM: level}"""
    try:
        with urllib.request.urlopen(urllib.request.Request(SPX, headers={"User-Agent": UA}), timeout=60) as r:
            text = r.read().decode("utf-8", "replace")
    except Exception:  # noqa: BLE001
        return {}
    out = {}
    for row in csv.DictReader(io.StringIO(text)):
        d, v = row.get("Date") or "", row.get("SP500")
        try:
            if len(d) >= 7 and float(v) > 0:
                out[d[:7]] = float(v)
        except (TypeError, ValueError):
            continue
    return out


def fetch_all(key, y0, y1, ids, log):
    out = {}
    for a in range(y0, y1 + 1, 20):
        b = min(a + 19, y1)
        for i in range(0, len(ids), 50):
            part = bls(ids[i:i + 50], a, b, key)
            for k, s in part.items():
                out.setdefault(k, {}).update(s)
            time.sleep(0.5)
    log("BLS %d series %d-%d" % (len(out), y0, y1))
    return out


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    client = s3()
    now = datetime.now(timezone.utc)
    key = secret(("BLS_API_KEY",), ("/justhodl/bls-api-key", "/justhodl/bls/api-key"))
    fkey = secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    if not key:
        raise RuntimeError("no BLS key")
    bank = get_json(client, BANK) or {"s": {}}
    old = bank.get("s") or {}
    full = bool(event.get("full")) or not old
    ids = [c for c, *_ in ITEMS] + [c for c, _, _ in OTHER]
    if not full:
        probe = bls([B.TOTAL], now.year - 1, now.year, key)
        newest = max((probe.get(B.TOTAL) or {"": 0}))
        if newest <= max(old.get(B.TOTAL) or {"": 0}) and not event.get("force"):
            log("no new month (%s)" % newest)
            return {"ok": True, "unchanged": True, "newest": newest}
    if full:
        series = fetch_all(key, 1990, now.year, ids, log)
        longs = fetch_all(key, 1939, 1989, list(LONG), log)
        for k, s in longs.items():
            series.setdefault(k, {}).update(s)
    else:
        series = {k: dict(v) for k, v in old.items()}
        for k, s in fetch_all(key, now.year - 2, now.year, ids, log).items():
            series.setdefault(k, {}).update(s)
    series = {k: dict(sorted(v.items())) for k, v in series.items() if v}
    if B.TOTAL not in series or len(series) < 60:
        raise RuntimeError("too few BLS series: %d" % len(series))
    usrec = fred("USREC", fkey) if fkey else {}
    spx = spx_monthly()
    log("series %d, recession months %d, S&P months %d, %.0f s" % (len(series), len(usrec), len(spx), time.time() - t0))
    doc = B.build(series, old if not full else {}, usrec, spx, now.date())
    if event.get("dry"):
        return {"dry": True, "read": doc["read"], "counts": doc["counts"], "test": doc["test"], "newest": doc["newest"], "missing": sorted(set(ids) - set(series))}
    put_json(client, BANK, {"s": series, "at": now.isoformat(timespec="seconds")}, max_age=60)
    stamp = hashlib.sha256(json.dumps([doc["newest"], [(r["c"], r["v"]) for r in doc["rows"]], VERSION]).encode()).hexdigest()[:16]
    generated = now.isoformat(timespec="seconds")
    doc.update({"engine": ENGINE, "version": VERSION, "generated_at": generated, "source": SOURCE, "credit": CREDIT,
                "note": "Payroll jobs are seasonally adjusted, in thousands, as the BLS publishes them today (later revisions included). Breadth counts each industry once (the finest level listed). Revisions compare the last two months as this engine first read them."})
    size = put_json(client, DOC, doc, max_age=1800)
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "stamp": stamp, "doc_bytes": size, "newest": doc["newest"], "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False, max_age=300)
    log("wrote %d bytes; %s" % (size, doc["read"]))
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)

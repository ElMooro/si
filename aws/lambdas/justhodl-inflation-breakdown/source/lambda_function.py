"""justhodl-inflation-breakdown - consumer prices by component, the way Bloomberg breaks down each CPI release: every main item's change on a
year and over 1, 3 and 6 months at an annual rate, how far each sits in its own history since 1996, which items run hottest, how many
items are speeding up (breadth), the Fed's own price gauges, year by year since 1977, and a test of whether breadth called core inflation.

Khalid, 2026-12-30 14:41 UTC: "Keep adding whatever data and tools my system is missing from bloomberg". Sources, public domain:
  U.S. Bureau of Labor Statistics public data API (CPI-U, US city average; key /justhodl/bls-api-key already in the system)
  Federal Reserve Banks of Cleveland, Atlanta and Dallas and BEA price gauges through FRED
Writes data/inflation-breakdown.json when the newest month changes. Daily, seconds when nothing is new.
"""
from __future__ import annotations

from datetime import datetime, timezone
import gzip
import hashlib
import json
import os
import time
import urllib.parse
import urllib.request

import ib_build as B
from ib_items import ITEMS, GAUGES

ENGINE = "justhodl-inflation-breakdown"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/inflation-breakdown.json"
STATE = "data/inflation-breakdown/_state.json"
BANK = "inflation-breakdown-bank/v1/bank.json.gz"
BLS = "https://api.bls.gov/publicAPI/v2/timeseries/data/"
FRED = "https://api.stlouisfed.org/fred/series/observations?"
UA = "Mozilla/5.0 (JustHodl inflation breakdown)"
FIRST_YEAR = 1976
SOURCE = [{"name": "U.S. Bureau of Labor Statistics, Consumer Price Index for All Urban Consumers (CPI-U), US city average, through the BLS public data API", "url": "https://www.bls.gov/cpi/"},
          {"name": "Median and 16% trimmed-mean CPI, Federal Reserve Bank of Cleveland, through FRED", "url": "https://www.clevelandfed.org/indicators-and-data/median-cpi"},
          {"name": "Sticky and flexible price CPI, Federal Reserve Bank of Atlanta, through FRED", "url": "https://www.atlantafed.org/research/inflationproject/stickyprice"},
          {"name": "Trimmed-mean PCE, Federal Reserve Bank of Dallas; PCE price indexes, BEA; through FRED", "url": "https://fred.stlouisfed.org/series/PCETRIM12M159SFRBDAL"}]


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


def windows(y_end, first=FIRST_YEAR):
    out, y = [], first
    while y <= y_end:
        out.append((y, min(y + 19, y_end)))
        y += 20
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
    bank = get_json(client, BANK) or {"nsa": {}, "sa": {}}
    full = bool(event.get("full")) or not bank["nsa"]
    if not full and not event.get("force"):
        probe = bls(["CUUR0000SA0"], now.year - 1, now.year, key).get("CUUR0000SA0") or {}
        if probe and max(probe) <= max((bank["nsa"].get("SA0") or {"": 0})) and bank.get("version") == VERSION:
            log("no new month (%s)" % max(probe))
            return {"ok": True, "unchanged": True, "newest": max(probe)}
    codes = [c for c, *_r in ITEMS]
    ids = ["CUUR0000" + c for c in codes] + ["CUSR0000" + c for c in codes]
    wins = windows(now.year) if full else [(now.year - 3, now.year)]
    calls = 0
    for y0, y1 in wins:
        for i in range(0, len(ids), 50):
            got = bls(ids[i:i + 50], y0, y1, key)
            calls += 1
            for sid, ser in got.items():
                if not ser:
                    continue
                kind = "nsa" if sid.startswith("CUUR") else "sa"
                bank[kind].setdefault(sid[8:], {}).update(ser)
    bank["version"] = VERSION
    client.put_object(Bucket=BUCKET, Key=BANK, Body=gzip.compress(json.dumps(bank, separators=(",", ":")).encode(), 6), ContentType="application/json")
    g = {}
    for gid, _n, _k in GAUGES:
        try:
            g[gid] = fred(gid, fkey)
        except Exception as e:  # noqa: BLE001
            log("FRED %s: %s" % (gid, str(e)[:100]))
    if len(bank["nsa"]) < 60 or "SA0" not in bank["nsa"]:
        raise RuntimeError("too few CPI items: %d" % len(bank["nsa"]))
    doc = B.build(bank["nsa"], bank["sa"], g, now.date())
    stamp = hashlib.sha256(json.dumps([doc["newest"], len(doc["rows"]), [x["month"] for x in doc["gauges"]], VERSION]).encode()).hexdigest()[:16]
    old = get_json(client, STATE) or {}
    if old.get("stamp") == stamp and not event.get("force"):
        log("nothing new")
        return {"ok": True, "unchanged": True}
    generated = now.isoformat(timespec="seconds")
    doc.update({"engine": ENGINE, "version": VERSION, "generated_at": generated, "source": SOURCE, "bls_calls": calls,
                "note": "Changes on a year use the Labor Department's index before seasonal adjustment; changes over 1, 3 and 6 months use the seasonally adjusted index, at an annual rate. Breadth counts the lowest items read here (about 60). BLS.gov cannot vouch for the data or analyses derived from these data after the data have been retrieved from BLS.gov."})
    if event.get("dry"):
        return {"dry": True, "read": doc["read"], "counts": doc["counts"], "test": doc["test"], "newest": doc["newest"]}
    size = put_json(client, DOC, doc, max_age=1800)
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "stamp": stamp, "doc_bytes": size, "newest": doc["newest"], "bls_calls": calls, "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False, max_age=300)
    log("wrote %d bytes; %s" % (size, doc["read"]))
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)

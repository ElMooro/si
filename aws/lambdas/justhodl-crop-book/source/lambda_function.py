"""justhodl-crop-book - world crop supply and demand (Bloomberg CROP / WASDE for JustHodl).

Khalid, 2026-12-30 03:24 UTC: "Keep adding all the features from Bloomberg that my system dont have yet and dont stop until you
add all of them one by one". Free, public-domain sources only:
  USDA FAS Production, Supply and Distribution bulk file (psd_alldata_csv.zip, ~10 MB): every country's balance sheet for 63
  commodities since 1960, updated on each monthly WASDE day
  IMF primary commodity prices through FRED (monthly, since 1990) for the price beside each crop
Downloads the USDA file once a day and rebuilds only when it changed; keeps one private snapshot a month
(crop-book-bank/v1/snap/<YYYY-MM>.json) so USDA's month-to-month revisions show from the second month on.
Writes data/crop-book.json (board of 13 crops) and data/crop-book/c/<crop>.json.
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
import zipfile

import cr_build as B

ENGINE = "justhodl-crop-book"
VERSION = "1.1.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/crop-book.json"
CROP = "data/crop-book/c/%s.json"
STATE = "data/crop-book/_state.json"
SNAP = "crop-book-bank/v1/snap/%s.json"
PSD = "https://apps.fas.usda.gov/psdonline/downloads/psd_alldata_csv.zip"
FRED = "https://api.stlouisfed.org/fred/series/observations?"
UA = "JustHodl-CropBook/1.0"
SOURCE = [{"name": "USDA Foreign Agricultural Service, Production, Supply and Distribution (public domain), updated on each WASDE day", "url": "https://apps.fas.usda.gov/psdonline/"},
          {"name": "IMF primary commodity prices, monthly, through FRED", "url": "https://fred.stlouisfed.org/"}]


def secret(names, params):
    try:
        from managed_secret import managed_secret
        return managed_secret(names, params) or ""
    except Exception:  # noqa: BLE001
        return ""


def s3():
    import boto3
    return boto3.client("s3")


def get_json(client, key):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    try:
        return json.loads(raw)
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


def fetch(url, timeout=120, tries=3):
    last = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=timeout) as r:
                return r.read()
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(3 * (k + 1))
    raise last


def fred(sid, key):
    d = json.loads(fetch(FRED + urllib.parse.urlencode({"series_id": sid, "api_key": key, "file_type": "json", "observation_start": "1960-01-01"}), 60))
    out = []
    for o in d.get("observations") or []:
        try:
            out.append([o["date"][:7], round(float(o["value"]), 4)])
        except (TypeError, ValueError, KeyError):
            continue
    return out


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    client = s3()
    raw = fetch(PSD)
    digest = hashlib.sha256(raw).hexdigest()[:16]
    state = get_json(client, STATE) or {}
    if state.get("psd_digest") == digest and state.get("version") == VERSION and not event.get("force"):
        log("USDA file unchanged (%s); nothing to rebuild" % digest)
        return {"ok": True, "unchanged": True}
    z = zipfile.ZipFile(io.BytesIO(raw))
    with z.open(z.namelist()[0]) as fh:
        data, names, units, upd = B.collect(csv.DictReader(io.TextIOWrapper(fh, encoding="utf-8", errors="replace")))
    log("read USDA file: %d crops" % len(data))
    key = secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    prices = {}
    for c in B.CROPS + B.MEATS:
        if not c[3]:
            continue
        try:
            prices[c[3]] = fred(c[3], key) if key else []
        except Exception as e:  # noqa: BLE001
            log("price %s not read (%s)" % (c[3], type(e).__name__))
            prices[c[3]] = []
    crops = [d for d in (B.crop_doc(c[0], data, names, units, upd, prices) for c in B.CROPS) if d]
    if len(crops) < 10:
        raise RuntimeError("too few crops: %d" % len(crops))
    meats = [d for d in (B.meat_doc(c[0], data, names, units, upd, prices) for c in B.MEATS) if d]
    log("livestock, meat and dairy lines: %d" % len(meats))
    now = datetime.now(timezone.utc)
    month = max((d.get("updated") or "") for d in crops) or now.strftime("%Y-%m")
    snap = B.snapshot(crops)
    before = None
    prev_month = state.get("snap_month")
    if prev_month and prev_month != month:
        before = get_json(client, SNAP % prev_month)
    elif prev_month == month:
        before = get_json(client, SNAP % state.get("snap_before", "")) if state.get("snap_before") else None
    revs = B.revisions(snap, before) if before else []
    generated = now.isoformat(timespec="seconds")
    doc = {"engine": ENGINE, "version": VERSION, "generated_at": generated, "usda_month": month, "source": SOURCE,
           "board": B.board(crops), "meat_board": B.meat_board(meats), "revisions": revs, "revisions_from": (state.get("snap_before") if prev_month == month else prev_month) if revs else None,
           "note": "World is every country USDA lists, added up. Stocks-to-use is ending stocks over a year's use. World without China leaves out China's state stocks, which don't reach the world market. The newest market year is USDA's projection; earlier years are its revised numbers."}
    if event.get("dry"):
        return {"dry": True, "board": doc["board"][:3]}
    size = put_json(client, DOC, doc, max_age=1800)
    for d in crops + meats:
        put_json(client, CROP % d["k"], dict(d, generated_at=generated, usda_month=month, source=SOURCE), max_age=3600)
    put_json(client, SNAP % month, {"month": month, "crops": snap}, max_age=60)
    snap_before = prev_month if prev_month and prev_month != month else state.get("snap_before")
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "psd_digest": digest, "snap_month": month, "snap_before": snap_before,
             "crops": len(crops), "meats": len(meats), "doc_bytes": size, "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False, max_age=300)
    log("wrote %d crops in %.1f s" % (len(crops), time.time() - t0))
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)

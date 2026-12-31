"""justhodl-fx-value - currency valuation monitor, the way institutional currency desks judge a currency cheap or dear: each currency's real
effective exchange rate (its value against its trading partners after prices), how far it stands above or below its own average since 1994
and over the last ten years, where it ranks in its own history, how it moved, the world month by month, and a test of whether the cheapest
currencies gained against the dearest over the next two years (since 1974, looked at before 2011, judged after).

Khalid, 2026-12-31 16:45 UTC: "Add all the professional tools that hedge funds and institutions use thats missinf from my system". Source:
the BIS bulk file for effective exchange rates (WS_EER). BIS terms of permitted use of statistics: use is unrestricted provided the BIS is
cited as the source and the use is not misleading. Daily; writes only on change.
"""
from __future__ import annotations

from datetime import datetime, timezone
import gzip
import hashlib
import io
import json
import os
import time
import urllib.request
import zipfile

import fv_build as B

ENGINE = "justhodl-fx-value"
VERSION = "1.1.0"   # 1.1.0: carry, value and momentum scores and their test (BIS policy rates)
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/fx-value.json"
STATE = "data/fx-value/_state.json"
BULK = "https://data.bis.org/static/bulk/WS_EER_csv_flat.zip"
POL = "https://data.bis.org/static/bulk/WS_CBPOL_csv_flat.zip"
UA = "Mozilla/5.0 (JustHodl currency valuation)"
CREDIT = "Source: Bank for International Settlements (BIS), effective exchange rate and central bank policy rate statistics (data.bis.org). Arranged and tested by JustHodl."
SOURCE = [{"name": "BIS effective exchange rates (WS_EER)", "url": "https://data.bis.org/topics/EER"},
          {"name": "BIS central bank policy rates (WS_CBPOL)", "url": "https://data.bis.org/topics/CBPOL"}]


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


def fetch(url, tries=3):
    last = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=180) as r:
                return r.read()
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(5 * (k + 1))
    raise last


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    client = s3()
    now = datetime.now(timezone.utc)
    z = zipfile.ZipFile(io.BytesIO(fetch(BULK)))
    eer, names = B.read_eer(io.TextIOWrapper(z.open(z.namelist()[0]), encoding="utf-8-sig", errors="replace", newline=""))
    if len(eer) < 100:
        raise RuntimeError("the BIS effective exchange rate file is too small (%d series)" % len(eer))
    zp = zipfile.ZipFile(io.BytesIO(fetch(POL)))
    pol = B.read_policy(io.TextIOWrapper(zp.open(zp.namelist()[0]), encoding="utf-8-sig", errors="replace", newline=""))
    doc = B.build(eer, names, now.date().isoformat(), pol)
    log("currencies %d, long %d, %.0f s" % (doc["counts"]["currencies"], doc["counts"]["long"], time.time() - t0))
    stamp = hashlib.sha256(json.dumps([doc["newest"], [(r["c"], r["v"]) for r in doc["rows"]], (doc.get("styles") or {}).get("rows"), VERSION]).encode()).hexdigest()[:16]
    if event.get("dry"):
        return {"dry": True, "read": doc["read"], "counts": doc["counts"], "test": doc["test"], "newest": doc["newest"], "world": doc["world"][-3:], "rows": doc["rows"][:8],
                "styles": (doc.get("styles") or {}).get("rows", [])[:8], "styles_m": (doc.get("styles") or {}).get("m"), "style_test": doc.get("style_test")}
    old = get_json(client, STATE) or {}
    if old.get("stamp") == stamp and not event.get("force"):
        log("nothing new")
        return {"ok": True, "unchanged": True}
    generated = now.isoformat(timespec="seconds")
    doc.update({"engine": ENGINE, "version": VERSION, "generated_at": generated, "source": SOURCE, "credit": CREDIT,
                "note": "Real effective exchange rate: a currency's value against a basket of its trading partners' currencies after adjusting for consumer prices (BIS broad basket, 64 economies, since 1994; narrow basket, 27 economies, since 1964). Above its average means dear, below means cheap."})
    size = put_json(client, DOC, doc, max_age=1800)
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "stamp": stamp, "doc_bytes": size, "newest": doc["newest"], "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False, max_age=300)
    log("wrote %d bytes; %s" % (size, doc["read"]))
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)

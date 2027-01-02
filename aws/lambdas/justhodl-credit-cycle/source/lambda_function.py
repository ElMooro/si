"""justhodl-credit-cycle - every country's credit cycle from the BIS (Bloomberg shows these in its BIS and economic pages).

Khalid, 2026-12-30 14:41 UTC: "Keep adding whatever data and tools my system is missing from bloomberg". The system already banked
these four BIS data sets (data/warm/bis/data/, used only inside the cycle features engine and shown on no page), but the BIS SDMX API
answers 503 since August, so that copy stopped at 2025-Q4. This engine reads the BIS's own bulk files (data.bis.org/static/bulk) daily:
  credit-to-GDP gaps (WS_CREDIT_GAP), debt service ratios (WS_DSR), real residential property prices (WS_SPP), total credit (WS_TC)
BIS terms of permitted use of statistics: use is unrestricted provided the BIS is cited as the source and the use is not misleading.
Writes data/credit-cycle.json, and brings the four bank files up to date in their old format (codes only) for the cycle features engine,
only when the BIS file is newer than the bank's. Writes nothing when no BIS file changed.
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

import cc_build as B

ENGINE = "justhodl-credit-cycle"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/credit-cycle.json"
STATE = "data/credit-cycle/_state.json"
BANK = "data/warm/bis/data/%s.dat.gz"
BACKUP = "backups/credit-cycle/bis-before-1.0.0/%s.dat.gz"
BULK = "https://data.bis.org/static/bulk/%s_csv_flat.zip"
FLOWS = ("WS_CREDIT_GAP", "WS_DSR", "WS_SPP", "WS_TC")
UA = "Mozilla/5.0 (JustHodl credit cycle book)"
CREDIT = "Source: Bank for International Settlements (BIS), credit-to-GDP gaps, debt service ratios, residential property prices and total credit statistics (data.bis.org). Arranged and tested by JustHodl."
SOURCE = [{"name": "BIS credit-to-GDP gaps (WS_CREDIT_GAP)", "url": "https://data.bis.org/topics/CREDIT_GAPS"},
          {"name": "BIS debt service ratios (WS_DSR)", "url": "https://data.bis.org/topics/DSR"},
          {"name": "BIS selected residential property prices (WS_SPP)", "url": "https://data.bis.org/topics/RPP"},
          {"name": "BIS total credit to the non-financial sector (WS_TC)", "url": "https://data.bis.org/topics/TOTAL_CREDIT"},
          {"name": "BIS terms of permitted use of statistics", "url": "https://www.bis.org/terms_statistics.htm"}]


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
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=120) as r:
                return r.read()
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(4 * (k + 1))
    raise last


def bank_newest(client, flow):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=BANK % flow)["Body"].read()
    except Exception:  # noqa: BLE001
        return None, None
    text = (gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw).decode("utf-8", "replace")
    best = ""
    lines = text.splitlines()
    hdr = lines[0].lstrip("\ufeff").split(",") if lines else []
    i = hdr.index("TIME_PERIOD") if "TIME_PERIOD" in hdr else None
    for ln in lines[1:]:
        cells = ln.split(",")
        if i is not None and len(cells) > i and "-Q" in cells[i] and cells[i] > best:
            best = cells[i]
    return best or None, raw


def refresh_bank(client, flow, rows, keys, log):
    """write the BIS file into the old bank place only when it is newer than what the bank holds; keep the old one once"""
    newest = max((r.get("TIME_PERIOD") or "" for r in rows if "-Q" in (r.get("TIME_PERIOD") or "")), default=None)
    have, raw = bank_newest(client, flow)
    if not newest or (have and have >= newest):
        return {"flow": flow, "bank": have, "bis": newest, "written": False}
    if raw is not None:
        try:
            client.head_object(Bucket=BUCKET, Key=BACKUP % flow)
        except Exception:  # noqa: BLE001
            client.put_object(Bucket=BUCKET, Key=BACKUP % flow, Body=raw, ContentType="application/gzip")
    body = gzip.compress(B.to_sdmx_csv(rows, keys).encode("utf-8"), 6)
    client.put_object(Bucket=BUCKET, Key=BANK % flow, Body=body, ContentType="application/gzip", CacheControl="no-cache")
    log("bank %s brought from %s to %s (%d KB)" % (flow, have, newest, len(body) // 1024))
    return {"flow": flow, "bank": have, "bis": newest, "written": True}


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    client = s3()
    now = datetime.now(timezone.utc)
    parsed, names, h = {}, {}, hashlib.sha256()
    for f in FLOWS:
        z = zipfile.ZipFile(io.BytesIO(fetch(BULK % f)))
        raw = z.read(z.namelist()[0])
        h.update(raw)
        rows, nm, keys = B.parse_flat(raw.decode("utf-8", "replace"))
        del raw
        names.update(nm)
        parsed[f] = (rows, keys)
        log("%s: %d rows" % (f, len(rows)))
    stamp = h.hexdigest()[:16]
    old = get_json(client, STATE) or {}
    if old.get("stamp") == stamp and old.get("version") == VERSION and not event.get("force"):
        log("nothing new (BIS files unchanged)")
        return {"ok": True, "unchanged": True}
    doc = B.build(parsed["WS_CREDIT_GAP"][0], parsed["WS_DSR"][0], parsed["WS_SPP"][0], parsed["WS_TC"][0], names, now.date())
    if len(doc["rows"]) < 40 or not doc["newest"]:
        raise RuntimeError("BIS files not read as expected: %d areas, newest %s" % (len(doc["rows"]), doc["newest"]))
    generated = now.isoformat(timespec="seconds")
    doc.update({"engine": ENGINE, "version": VERSION, "generated_at": generated, "source": SOURCE, "credit": CREDIT,
                "note": "The credit-to-GDP gap is how far private credit as a share of GDP sits above its long-run trend (the BIS's one-sided filter, so each quarter uses only what was known then). Basel bank rules start asking for extra capital above 2 points and reach the top of the scale above 10."})
    if event.get("dry"):
        return {"dry": True, "read": doc["read"], "test": doc["test"], "counts": doc["counts"]}
    size = put_json(client, DOC, doc, max_age=1800)
    bank = [] if event.get("no_bank") else [refresh_bank(client, f, parsed[f][0], parsed[f][1], log) for f in FLOWS]
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "stamp": stamp, "doc_bytes": size, "newest": doc["newest"], "bank": bank,
             "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False, max_age=300)
    log("wrote %d bytes; %s" % (size, doc["read"]))
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)

"""justhodl-capital-inflows-countries - who buys and sells US securities, country by country.

Once a day, after the capital-inflows research engine has run, it reads that engine's document to find the Treasury
file the engine keeps (data/evidence/tic/...), and when that file is one it has not read before it reads the by-country
series from it and writes
  data/capital-inflows-countries.json    every country: net purchases and holdings by class of security (see cc_build)
It asks no provider anything.  On a day the Treasury's file has not changed it reads one small document and writes nothing.
If the grand total it reads is not the research engine's verified grand total, it publishes nothing.

Read by capital-inflows.html's world map (jh-world-map-desks.js, desk "capital").

Events:  {}                 the daily check
         {"dry_run": true}  read and build whatever the day, write nothing, return the summary
         {"force": true}    build and write even when the file is the one already read
"""
from datetime import datetime, timezone
import gzip
import io
import json
import os
import time
import zipfile

import boto3

import cc_build as B

S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
RESEARCH_KEY = "data/capital-inflows.json"
OUT_KEY = "data/capital-inflows-countries.json"
EVIDENCE_ROOT = "data/evidence/tic/"
GRAND_SERIES = "FORLTTOTALNET99996"
MAX_FILE = 80 * 1024 * 1024
MAX_MEMBER = 400 * 1024 * 1024

s3 = boto3.client("s3")


def _json(key):
    try:
        body = s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()
    except Exception:                                # noqa: BLE001 - not there yet
        return None
    if body[:2] == b"\x1f\x8b":
        body = gzip.decompress(body)
    return json.loads(body)


def pointer_of(research):
    """Where the research engine keeps the Treasury's file, and the grand total it verified from it."""
    ev = (((research or {}).get("sources") or {}).get("native_archive") or {}).get("evidence") or {}
    key = ev.get("key") or ""
    if not key.startswith(EVIDENCE_ROOT) or ".." in key or not ev.get("sha256"):
        raise RuntimeError("the research engine's document names no kept Treasury file")
    m = ((research.get("measurements") or {}).get(GRAND_SERIES)) or {}
    one = (m.get("current_vintage_totals") or {}).get("1") or {}
    usd = B.amount(one.get("usd_million_decimal"))
    return {"key": key, "sha256": ev["sha256"], "first_received_at": ev.get("first_received_at"), "grand_total": {"date": m.get("as_of"), "usd_million": usd}}


def text_of(key):
    raw = s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    if not 0 < len(raw) <= MAX_FILE:
        raise RuntimeError("the kept file's size is not a Treasury file's")
    archive = zipfile.ZipFile(io.BytesIO(raw))
    members = archive.infolist()
    if len(members) != 1 or not 0 < members[0].file_size <= MAX_MEMBER:
        raise RuntimeError("the kept file is not the one-document archive the Treasury publishes")
    return archive.read(members[0]).decode("utf-8")


def summary(doc):
    c = doc["counts"]
    return {"version": doc["version"], "as_of": doc["as_of"], "countries": c["countries"], "current": c["current"], "late": c["late"], "groups": c["groups"], "unmapped": [u["name"] for u in doc["unmapped"]],
            "series_in_file": doc["source"]["series_in_file"], "series_read": c["series_read"], "grand_total": doc["checks"]["grand_total_here"], "matches_research": doc["checks"]["grand_total_matches_research"]}


def lambda_handler(event, context):
    event = event or {}
    started = time.time()
    now = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    pointer = pointer_of(_json(RESEARCH_KEY))
    before = _json(OUT_KEY) or {}
    same = (before.get("source") or {}).get("sha256") == pointer["sha256"] and before.get("version") == B.VERSION
    if same and not event.get("dry_run") and not event.get("force"):
        out = {"changed": False, "as_of": before.get("as_of"), "countries": (before.get("counts") or {}).get("countries"), "sha256": pointer["sha256"][:16], "seconds": round(time.time() - started, 1)}
        print("UNCHANGED %s" % json.dumps(out))
        return out
    text = text_of(pointer["key"])
    doc = B.build(B.series_of(text), B.header(text), pointer, now)
    del text
    refused = B.check(doc)
    out = dict(summary(doc), changed=not same, seconds=round(time.time() - started, 1))
    if refused:
        raise RuntimeError("nothing is published: %s" % refused)
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode("utf-8")
    out["bytes"] = len(body)
    if event.get("dry_run"):
        out["dry_run"] = True
        print("DRY RUN, nothing written: %s" % json.dumps(out))
        return out
    s3.put_object(Bucket=S3_BUCKET, Key=OUT_KEY, Body=body, ContentType="application/json", CacheControl="public, max-age=300")
    print("DONE %s" % json.dumps(out))
    return out

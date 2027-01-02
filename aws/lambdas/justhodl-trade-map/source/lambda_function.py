"""justhodl-trade-map - ports, chokepoints and countries for the trade and shipping map.

Once a day, after the PortWatch and port-cargo engines have run, it reads their two documents from the bucket and writes
  data/trade-map.json    what a map draws of them (see tm_build), about a fiftieth of their size
It asks no provider anything, and writes only when what it would write has changed.

Events:  {}                 the daily run
         {"dry_run": true}  read and build, write nothing, return the summary

Read by port-cargo.html's and physical-trade.html's world map (jh-world-map-desks.js, desk "trade").
"""
from datetime import datetime, timezone
import gzip
import json
import os
import time

import boto3

import tm_build as B

S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
CALLS_KEY = "data/portwatch.json"
CARGO_KEY = "data/port-cargo.json"
OUT_KEY = "data/trade-map.json"

s3 = boto3.client("s3")


def _json(key, required=True):
    try:
        body = s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()
    except Exception:                                # noqa: BLE001
        if required:
            raise
        return None
    if body[:2] == b"\x1f\x8b":
        body = gzip.decompress(body)
    return json.loads(body)


def summary(doc):
    c = doc["counts"]
    return {"version": doc["version"], "as_of": doc["as_of"], "ports": c["ports"], "countries": c["countries"], "chokepoints": c["chokepoints"], "placed": c["chokepoints_placed"], "call_ports": c["call_ports"],
            "notices": c["notices"], "unplaced_ports": doc["unplaced"]["ports_n"], "unplaced_chokepoints": doc["unplaced"]["chokepoints"]}


def lambda_handler(event, context):
    event = event or {}
    started = time.time()
    now = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    pw = _json(CALLS_KEY)
    pc = _json(CARGO_KEY)
    doc = B.build(pw, pc, now)
    del pw, pc
    refused = B.check(doc)
    if refused:
        raise RuntimeError("nothing is published: %s" % refused)
    before = _json(OUT_KEY, required=False) or {}
    changed = before.get("content_sha256") != doc["content_sha256"]
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode("utf-8")
    out = dict(summary(doc), changed=changed, bytes=len(body), seconds=round(time.time() - started, 1))
    if event.get("dry_run"):
        out["dry_run"] = True
        print("DRY RUN, nothing written: %s" % json.dumps(out))
        return out
    if changed:
        s3.put_object(Bucket=S3_BUCKET, Key=OUT_KEY, Body=body, ContentType="application/json", CacheControl="public, max-age=300")
    print("%s %s" % ("DONE" if changed else "UNCHANGED", json.dumps(out)))
    return out

"""justhodl-tool-verdicts - every tool's tested verdict in one list, so proven tools come first everywhere.

Khalid, 2026-12-21 22:02 UTC: "Build all three" - the third: tools whose tests showed an edge first, the ones that showed none in a
reference group. Nothing is removed from the site: this document only says which group each tool belongs to today.

Reads the tools' own published documents in the bucket (tv_core.tools), never recomputes a test, calls no outside service, starts
nothing and sends nothing. Writes data/tool-verdicts.json. Read by the chart's icon lines, the Indicators menu, the tool category
panels (site drawer and Windows app), the GO board and /proven-tools.html, so all of them follow a changed verdict by themselves.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gzip
import json
import os
import time

import tv_core as C
import tv_studies as S

try:  # graded on the engines' own words, also while Copp keeps their buys closed (aws/shared/copp_gate_docs.py)
    import copp_gate_docs
    copp_gate_docs.install()
except ImportError:
    pass
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/tool-verdicts.json"


def s3():
    import boto3
    return boto3.client("s3")


def read_json(client, key):
    try:
        body = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        if body[:2] == b"\x1f\x8b":
            body = gzip.decompress(body)
        return json.loads(body)
    except Exception as exc:  # noqa: BLE001 - a missing record keeps the last verdict, it never stops the list
        print("not read: %s (%s)" % (key, type(exc).__name__))
        return None


def lambda_handler(event=None, context=None):
    event = event or {}
    t0 = time.time()
    client = s3()
    keys = sorted({t["doc"] for t in C.tools()})
    with ThreadPoolExecutor(max_workers=6) as pool:
        docs = dict(zip(keys, pool.map(lambda k: read_json(client, k), keys)))
    prev = read_json(client, DOC)
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S+00:00")
    if sum(1 for d in docs.values() if d) < len(keys) / 2:
        raise RuntimeError("fewer than half of the tools' records could be read; the last list stays")
    doc = C.build(docs, S.STUDIES, prev, now)
    doc["not_read"] = [k for k in keys if not docs[k]]
    doc["elapsed_seconds"] = round(time.time() - t0, 1)
    summary = {"headline": doc["headline"], "counts": doc["counts"], "missing": doc["missing"], "not_read": doc["not_read"],
               "changes": doc["changes"][:6], "elapsed": doc["elapsed_seconds"]}
    if event.get("dry"):
        summary["dry"] = True
        return summary
    body = gzip.compress(json.dumps(doc, separators=(",", ":"), allow_nan=False).encode(), 6)
    client.put_object(Bucket=BUCKET, Key=DOC, Body=body, ContentType="application/json", ContentEncoding="gzip", CacheControl="max-age=600")
    summary["written"] = DOC
    return summary

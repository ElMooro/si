"""justhodl-borrow-desk - the published reading of the borrow bank: data/borrow-desk.json, for borrow-cost.html.

Khalid, 2026-12-06 23:22 CT, of the two new banks: "Give me direct links to view these different data".

The borrow bank itself is unpublished (its source states no terms for showing its file to others, and its originals
name every security by identifier). This engine reads the bank's newest table and publishes an excerpt a desk can
show: the market's counts, the spread of names over fee bands, the day-by-day history of those counts, and four
boards of at most 300 names. It reads the warehouse only (the bank, and the list of listings for a name beside each
ticker); it asks no provider. One run a session, ten minutes after the bank.
"""
from datetime import datetime, timezone
import gzip
import json
import os

import borrow_desk as D

ENGINE = "justhodl-borrow-desk"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
LATEST = "borrow-bank/us/latest.json.gz"
LIST = "data/warm/massive-standin/tickers-stocks-active/latest.json.gz"
OUT = "data/borrow-desk.json"


def get_json(s3, key, optional=False):
    try:
        raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception as e:  # noqa: BLE001
        code = getattr(e, "response", {}).get("Error", {}).get("Code") if hasattr(e, "response") else None
        if optional or code in ("NoSuchKey", "404") or type(e).__name__ == "NoSuchKey":
            return None
        raise
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def run(s3, now=None, dry=False, log=print):
    now = now or datetime.now(timezone.utc)
    stamp = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    latest = get_json(s3, LATEST)
    if not latest:
        raise RuntimeError("the borrow bank has no table yet")
    listing = get_json(s3, LIST, optional=True)
    previous = get_json(s3, OUT, optional=True)
    doc = D.build(latest, listing, previous, stamp)
    doc["names_from"] = "the warehouse's list of listings" if listing else None
    same = bool(previous) and {k: v for k, v in previous.items() if k != "generated_at"} == {k: v for k, v in doc.items() if k != "generated_at"}
    body = json.dumps(doc, separators=(",", ":")).encode()
    if not dry and not same:
        s3.put_object(Bucket=BUCKET, Key=OUT, Body=body, ContentType="application/json", CacheControl="public, max-age=300")
    out = {"ok": True, "engine": ENGINE, "version": D.VERSION, "dry_run": bool(dry), "day": doc["day"], "tickers": doc["market"]["tickers"], "named": doc["market"]["named"],
           "boards": {b["key"]: len(b["rows"]) for b in doc["boards"]}, "shown": doc["shown"], "history_days": len(doc["history"]), "change_basis_sessions": doc["change_basis_sessions"],
           "bytes": len(body), "written": bool(not dry and not same)}
    log("[borrow-desk] " + json.dumps(out, separators=(",", ":")))
    out["_document"] = doc
    return out


def lambda_handler(event, context):
    import boto3
    event = event if isinstance(event, dict) else {}
    out = run(boto3.client("s3"), dry=bool(event.get("dry_run")))
    out.pop("_document", None)
    return out

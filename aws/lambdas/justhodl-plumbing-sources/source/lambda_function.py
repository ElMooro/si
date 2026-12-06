"""justhodl-plumbing-sources: the bank of two plumbing sources the fleet did not hold.

Once a day it asks the New York Fed for its Reserve Demand Elasticity workbook and the Federal Reserve Board for its
three daylight-overdraft files (four requests), reads them (plumbing_parse) and writes a source's document only when
its figures changed. Engines read these documents; nothing else asks these two publishers for them.

  data/warm/plumbing-sources/reserve-demand-elasticity.json
  data/warm/plumbing-sources/daylight-overdrafts.json
  data/warm/plumbing-sources/original/<file as published>
  data/warm/plumbing-sources/_state.json

A file that does not read as expected, or that is a tenth shorter than what is held, is refused and what is held stays.
{"dry_run": true} asks and reads, and writes nothing.
"""
from datetime import datetime, timezone
import json
import os
import time
import urllib.request

import plumbing_parse as P

ENGINE = "justhodl-plumbing-sources"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
FOLDER = "data/warm/plumbing-sources/"
RDE_KEY = FOLDER + "reserve-demand-elasticity.json"
DLOD_KEY = FOLDER + "daylight-overdrafts.json"
STATE = FOLDER + "_state.json"
ORIGINAL = FOLDER + "original/%s"
CLIENT = "JustHodl-plumbing-sources/1.0 (+https://justhodl.ai)"
MAX_BYTES = 8 * 1024 * 1024
PAUSE = 0.5
NYFED = "(c) Federal Reserve Bank of New York. Content from the New York Fed subject to the Terms of Use at newyorkfed.org."
BOARD = "Board of Governors of the Federal Reserve System, Payment System Risk data."


def ask(url, timeout=60):
    """The bytes a publisher serves at url, under this engine's own name."""
    req = urllib.request.Request(url, headers={"User-Agent": CLIENT, "Accept": "*/*"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read(MAX_BYTES + 1)
    if len(raw) > MAX_BYTES:
        raise ValueError("the file is larger than expected")
    return raw


def _text(raw):
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        return raw.decode("latin-1")


def build_rde(fetch, now):
    raw = fetch(P.RDE_URL)
    parsed = P.read_rde(raw)
    doc = P.document(
        "reserve-demand-elasticity", "Federal Reserve Bank of New York", P.RDE_URL, P.RDE_PAGE, NYFED,
        {"p50": "the New York Fed's middle estimate of how far the federal funds rate (against the rate paid on reserves) moves when reserves, measured against banks' assets, change",
         "p2_5": "same, 2.5th percentile of its estimates", "p97_5": "same, 97.5th percentile", "p16": "same, 16th percentile", "p84": "same, 84th percentile"},
        ["Near zero: reserves are abundant - the rate does not react to their level. Clearly below zero: reserves are getting scarce.",
         "The New York Fed publishes new estimates once a month; each date is an estimate from data up to that day.",
         "Estimates are the New York Fed's (Afonso, Giannone, La Spada, Williams); they are revised as its model is re-estimated."],
        parsed, now)
    return doc, {"rde.xlsx": raw}


def build_dlod(fetch, now, pause=PAUSE):
    originals = {}
    raw = fetch(P.DLOD_URL)
    originals["psr_dlod.txt"] = raw
    parsed = P.read_dlod(_text(raw))
    quarterly = {}
    for name, url, key in (("psr_dlodpeakqtr.txt", P.DLOD_PEAK_Q_URL, "peak"), ("psr_dlodavgqtr.txt", P.DLOD_AVG_Q_URL, "average")):
        time.sleep(pause)
        raw = fetch(url)
        originals[name] = raw
        quarterly[key] = P.read_dlod_quarterly(_text(raw))
    parsed["quarterly"] = quarterly
    doc = P.document(
        "daylight-overdrafts", "Board of Governors of the Federal Reserve System", P.DLOD_URL, P.DLOD_PAGE, BOARD,
        {"fees": "dollars, the period's daylight-overdraft fees", "peak": "millions of dollars: the day's highest sum of all institutions' overdrafts, averaged over the period",
         "avg": "millions of dollars: the per-minute average overdraft, averaged over the period", "peak_funds": "peak, funds transfers", "peak_book": "peak, book-entry securities",
         "coll_peak": "millions of dollars of the peak covered by pledged collateral (collected since 24 March 2011)", "quarterly": "billions of dollars, quarter averages"},
        ["Each date is the end of a two-week reserve maintenance period. The Board brings the file up to date once a quarter, so the newest period can be three to four months old.",
         "Averages before 8 December 1997 rest on a 10-hour Fedwire day, to 16 May 2004 on an 18-hour day, since then on a 21.5-hour day: compare peaks across those dates, not averages.",
         "From late 2008 reserves became abundant and overdrafts fell by nine tenths; compare a period with the years around it.",
         "Fees were waived from 11 to 21 September 2001."],
        parsed, now)
    return doc, originals


SOURCES = (("reserve-demand-elasticity", RDE_KEY, build_rde), ("daylight-overdrafts", DLOD_KEY, build_dlod))


def read_json(s3, key):
    try:
        return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
    except Exception as e:  # noqa: BLE001
        code = getattr(e, "response", {}).get("Error", {}).get("Code") if hasattr(e, "response") else None
        if code in ("NoSuchKey", "404") or type(e).__name__ == "NoSuchKey":
            return None
        raise


def put(s3, key, body, kind="application/json"):
    s3.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType=kind, CacheControl="public, max-age=300")


def run(s3, fetch, dry=False, log=print, pause=PAUSE):
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    state = read_json(s3, STATE) or {}
    held = state.get("sources") or {}
    out = {"ok": True, "engine": ENGINE, "version": P.VERSION, "dry_run": bool(dry), "at": now, "sources": {}}
    for i, (name, key, build) in enumerate(SOURCES):
        if i:
            time.sleep(pause)
        was = dict(held.get(name) or {})
        row = dict(was, asked_at=now)
        try:
            doc, originals = build(fetch, now)
            if was.get("n") and doc["n"] < 0.9 * was["n"]:
                raise ValueError("the file holds %d dates where %d are held: refused" % (doc["n"], was["n"]))
            changed = doc["signature"] != was.get("signature")
            row.update(ok=True, error=None, n=doc["n"], first=doc["first"], last=doc["last"], signature=doc["signature"], bytes=sum(len(b) for b in originals.values()))
            if changed:
                row["changed_at"] = now
                if not dry:
                    for fname, raw in originals.items():
                        put(s3, ORIGINAL % fname, raw, "application/octet-stream")
                    put(s3, key, json.dumps(doc, separators=(",", ":")).encode())
            out["sources"][name] = {"ok": True, "n": doc["n"], "first": doc["first"], "last": doc["last"], "changed": changed, "written": bool(changed and not dry)}
        except Exception as e:  # noqa: BLE001 - one source's trouble must not cost the other
            row.update(ok=False, error="%s: %s" % (type(e).__name__, str(e)[:200]))
            out["sources"][name] = {"ok": False, "error": row["error"], "held_to": was.get("last")}
            out["ok"] = False
        held[name] = row
    if not dry:
        put(s3, STATE, json.dumps({"engine": ENGINE, "version": P.VERSION, "updated_at": now, "sources": held}, separators=(",", ":")).encode())
    log("[plumbing-sources] " + json.dumps(out, separators=(",", ":")))
    return out


def lambda_handler(event, context):
    import boto3
    event = event if isinstance(event, dict) else {}
    out = run(boto3.client("s3"), ask, dry=bool(event.get("dry_run")))
    if not out["ok"] and not any(s.get("ok") for s in out["sources"].values()):
        raise RuntimeError("no source was read: %s" % json.dumps(out["sources"])[:400])
    return out

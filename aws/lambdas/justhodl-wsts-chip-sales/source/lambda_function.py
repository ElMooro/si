"""justhodl-wsts-chip-sales - World Semiconductor Trade Statistics' public monthly chip sales, and the chip cycle reading.

Khalid, 2026-12-11: "Go ahead and implement the wsts now that we received a reply and check if it works". WSTS
(Tobias Proettel, 2026-12-11) agreed that its publicly available monthly worldwide sales figures may be shown in charts
and tables and used as an input to a derived semiconductor cycle indicator, with WSTS named as the source and linked
wherever the figures appear. No subscription data are used.

NO ONLINE AI. WSTS's one condition: its figures may be used with AI only through a non-commercial AI tool that runs
entirely on the owner's own machine; they may not be sent to or processed by any online AI service, including online
versions of AI tools. This engine calls no AI service and imports nothing that does; the reading it writes says so in
its "ai_use" field; and tests/deployment/test_wsts_no_online_ai.py fails a deploy if any engine with an AI path reads
data/wsts-chip-sales.json. For the same reason the WSTS figures are NOT fed into data/boom-stage.json (an AI engine
reads that document); the chip cycle reading lives in this engine's own document instead.

A BANK: this is the one function that asks WSTS. Once a day it reads the Historical Billings Report page (one request)
for the link to the free workbook; only when that link changes (WSTS posts a new month, around the first working days
of the month) does it download the workbook (one more request). The original workbook is kept outside the published
folder (wsts-bank/original/); the reading engines and the page use data/wsts-chip-sales.json.
"""
from datetime import datetime, timezone
import gzip
import hashlib
import html
import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request

import wsts_book

VERSION = wsts_book.VERSION
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
PAGE = wsts_book.PAGE
CLIENT = "JustHodl-research/1.0 (+https://justhodl.ai)"
ROOT = "wsts-bank/"
ORIGINAL = ROOT + "original/"
STATE = ROOT + "_state.json"
DOCUMENT = "data/wsts-chip-sales.json"
MOST_PAGE, MOST_FILE = 2_000_000, 20_000_000
HOSTS = ("www.wsts.org", "wsts.org")
DROPPED = ("RemoteDisconnected", "ConnectionReset", "IncompleteRead", "TimeoutError", "timeout", "URLError")
AGAIN = 8.0
MONTH_NAMES = {m[:3].lower(): i + 1 for i, m in enumerate(wsts_book.MONTHS)}


class Refused(RuntimeError):
    """WSTS's site did not answer a request."""


def ask(url, most=MOST_PAGE):
    req = urllib.request.Request(url, headers={"User-Agent": CLIENT, "Accept": "*/*"})
    try:
        with urllib.request.urlopen(req, timeout=40) as resp:
            if resp.status != 200:
                raise Refused("status %s" % resp.status)
            return resp.read(most + 1)[:most]
    except urllib.error.HTTPError as exc:
        raise Refused("status %s" % exc.code) from None
    except Refused:
        raise
    except Exception as exc:  # noqa: BLE001 - any failure to answer is a refusal to this bank
        raise Refused(type(exc).__name__) from None


def workbook_link(raw):
    """(absolute address of the Historical Billings Report workbook, WSTS's publication date or None) from the page."""
    page = raw.decode("utf-8", "replace")
    found = None
    for href in re.findall(r"href=[\"']([^\"']+\.xlsx)[\"']", page, re.I):
        url = urllib.parse.urljoin(PAGE, html.unescape(href))
        parts = urllib.parse.urlsplit(url)
        if parts.scheme == "https" and parts.hostname in HOSTS and "historical-billings" in parts.path.lower():
            found = url
            break
    published = None
    m = re.search(r"published\s+([A-Za-z]{3,9})\.?\s+(\d{1,2}),?\s+(\d{4})", page)
    if m and m.group(1)[:3].lower() in MONTH_NAMES:
        published = "%s-%02d-%02d" % (m.group(3), MONTH_NAMES[m.group(1)[:3].lower()], int(m.group(2)))
    return found, published


def get_json(s3, key):
    try:
        raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception as exc:  # noqa: BLE001
        code = str(getattr(exc, "response", {}).get("Error", {}).get("Code"))
        if code in ("NoSuchKey", "404"):
            return None
        raise
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def get_raw(s3, key):
    try:
        raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    return gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw


def other_reads(s3, log):
    """Korea's chip exports and Taiwan's hardware chain, from the platform's own banks (never raises)."""
    korea = taiwan = None
    if s3 is None:
        return None, None
    try:
        import korea_trade_read
        korea = korea_trade_read.chips(korea_trade_read.load(s3)) or None
    except Exception as exc:  # noqa: BLE001
        log("[wsts] Korea read skipped: %s" % type(exc).__name__)
    try:
        import taiwan_read
        taiwan = taiwan_read.pulse(taiwan_read.load(s3)) or None
    except Exception as exc:  # noqa: BLE001
        log("[wsts] Taiwan read skipped: %s" % type(exc).__name__)
    return korea, taiwan


def run(s3, fetch, now, dry=False, log=print, sleep=time.sleep, korea=None, taiwan=None, read_others=True):
    stamp = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    state = (get_json(s3, STATE) if s3 is not None else None) or {}
    problems, asked = [], 0

    def get(url, most):
        nonlocal asked
        asked += 1
        try:
            return fetch(url, most)
        except Refused as first:
            if not any(w in str(first) for w in DROPPED):
                raise
            sleep(AGAIN)                               # a dropped connection is asked once more, after a pause
            asked += 1
            return fetch(url, most)

    link = published = None
    try:
        link, published = workbook_link(get(PAGE, MOST_PAGE))
        if not link:
            problems.append("the Historical Billings Report page links no workbook")
    except Refused as exc:
        problems.append("the Historical Billings Report page did not answer: %s" % exc)

    raw, fresh = None, False
    held_key = state.get("original")
    if link and link == state.get("workbook") and held_key and s3 is not None:
        raw = get_raw(s3, held_key)                    # the same workbook as last time: read the kept copy, ask WSTS nothing more
    if raw is None and link:
        try:
            raw = get(link, MOST_FILE)
            fresh = True
        except Refused as exc:
            problems.append("the workbook did not answer: %s" % exc)
    if raw is None and held_key and s3 is not None:   # WSTS did not answer: rebuild from the last kept workbook
        raw = get_raw(s3, held_key)
        link = state.get("workbook")
        published = published or state.get("published")

    if raw is None:
        out = {"ok": False, "engine": "justhodl-wsts-chip-sales", "version": VERSION, "dry_run": bool(dry), "at": stamp,
               "requests": asked, "problems": problems}
        log("[wsts] " + json.dumps(out))
        return out, None

    try:
        book = wsts_book.read(wsts_book.sheets_of(raw))
    except wsts_book.Shape as exc:
        problems.append("the workbook could not be read: %s" % exc)
        out = {"ok": False, "engine": "justhodl-wsts-chip-sales", "version": VERSION, "dry_run": bool(dry), "at": stamp,
               "requests": asked, "problems": problems}
        log("[wsts] " + json.dumps(out))
        if not dry and s3 is not None:
            s3.put_object(Bucket=BUCKET, Key=STATE, Body=json.dumps(dict(state, at=stamp, failed=str(exc)[:300])).encode("utf-8"),
                          ContentType="application/json")
        return out, None

    if read_others and korea is None and taiwan is None:
        korea, taiwan = other_reads(s3, log)
    doc = wsts_book.build(book, now.date(), stamp, workbook_url=link, korea=korea, taiwan=taiwan, problems=problems,
                          fetched=stamp if fresh else state.get("fetched"))
    doc["source"]["published"] = published or state.get("published")
    doc["asked"] = {"requests_this_run": asked, "downloaded_workbook": fresh}
    body = json.dumps(doc, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    written = []
    if not dry and s3 is not None:
        key = held_key
        if fresh:
            name = urllib.parse.unquote(urllib.parse.urlsplit(link).path.rsplit("/", 1)[-1]) or "workbook.xlsx"
            key = ORIGINAL + re.sub(r"[^A-Za-z0-9._-]+", "_", name) + ".gz"
            s3.put_object(Bucket=BUCKET, Key=key, Body=gzip.compress(raw, 6), ContentType="application/gzip")
            written.append(key)
        s3.put_object(Bucket=BUCKET, Key=DOCUMENT, Body=body, ContentType="application/json", CacheControl="public, max-age=300")
        written.append(DOCUMENT)
        s3.put_object(Bucket=BUCKET, Key=STATE, Body=json.dumps({
            "at": stamp, "version": VERSION, "workbook": link, "original": key, "published": doc["source"]["published"],
            "fetched": stamp if fresh else state.get("fetched"), "month": doc["month"], "requests": asked,
            "sha256": hashlib.sha256(body).hexdigest()}).encode("utf-8"), ContentType="application/json")
        written.append(STATE)
    out = {"ok": True, "engine": "justhodl-wsts-chip-sales", "version": VERSION, "dry_run": bool(dry), "at": stamp,
           "month": doc["month"], "requests": asked, "downloaded_workbook": fresh, "problems": len(doc["problems"]),
           "written": len(written), "headline": doc["headline"],
           "chip_cycle": doc["chip_cycle"].get("verdict"), "stage": doc["cycle"].get("stage")}
    log("[wsts] " + json.dumps(out, ensure_ascii=False))
    return out, doc


def lambda_handler(event=None, context=None):
    import boto3
    event = event if isinstance(event, dict) else {}
    s3 = boto3.client("s3", region_name="us-east-1")
    out, _ = run(s3, ask, datetime.now(timezone.utc), dry=bool(event.get("dry_run")))
    return out

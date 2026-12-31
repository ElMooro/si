"""justhodl-bankruptcy-monitor - public companies that told the SEC they filed for bankruptcy or receivership, the way Bloomberg's
bankruptcy monitor lists them: every new case since 2004 from form 8-K Item 1.03, the count each month and over 12 months against a year
before, which industries they come from, the newest ones, every year, and a test of whether a rising count came before S&P 500 falls.

Khalid, 2026-12-31 02:55 UTC: "Keep adding all the bloomberg tools to my system . The ones missing from my system". Source: SEC EDGAR
full-text search (public domain US government data; polite use under ten requests a second with a declared user agent), the S&P 500
from the index bank the Global markets desk keeps (only percentage moves are used). Daily; the newest three months are asked again each
day, every month once on the first run; writes only on change.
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

import bk_build as B
from edgar import USER_AGENT

ENGINE = "justhodl-bankruptcy-monitor"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/bankruptcy-monitor.json"
STATE = "data/bankruptcy-monitor/_state.json"
BANK = "bankruptcy-monitor-bank/v1/filings.json.gz"
SPX = "data/warm/fmp/historical-price-eod-full/^GSPC.json.gz"
FTS = "https://efts.sec.gov/LATEST/search-index"
FIRST = "2004-09"          # Item 1.03 arrived with the new 8-K rules of August 2004
CREDIT = "Source: U.S. Securities and Exchange Commission, EDGAR full-text search (form 8-K, Item 1.03 Bankruptcy or Receivership). Counted and tested by JustHodl."
SOURCE = [{"name": "SEC EDGAR full-text search", "url": "https://efts.sec.gov/LATEST/search-index"}]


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
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False, ensure_ascii=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body, 6)
        extra["ContentEncoding"] = "gzip"
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)
    return len(body)


def search(start, end, frm=0, tries=4):
    q = urllib.parse.urlencode({"q": '"Item 1.03"', "forms": "8-K", "dateRange": "custom", "startdt": start, "enddt": end})
    last = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request("%s?%s&from=%d" % (FTS, q, frm), headers={"User-Agent": USER_AGENT, "Accept": "application/json"}), timeout=60) as r:
                return json.loads(r.read())
        except Exception as e:  # noqa: BLE001 - the search answers 500 now and then; it answers on the next try
            last = e
            time.sleep(1.5 * (k + 1))
    raise last


def month_filings(m, log):
    start = m + "-01"
    end = B.madd(m, 1) + "-01"
    out, frm = [], 0
    while True:
        d = search(start, end, frm)
        hits = (d.get("hits") or {}).get("hits") or []
        for h in hits:
            f = B.parse_hit(h.get("_source") or {})
            if f and f["d"] and f["d"][:7] == m:
                out.append(f)
        frm += len(hits)
        total = ((d.get("hits") or {}).get("total") or {}).get("value") or 0
        time.sleep(0.15)
        if not hits or frm >= total or frm >= 900:
            break
    return out


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    client = s3()
    now = datetime.now(timezone.utc)
    bank = get_json(client, BANK) or {"filings": [], "done": []}
    done = set(bank.get("done") or [])
    this = now.strftime("%Y-%m")
    want = [m for m in B.months(FIRST, this) if m not in done or m >= B.madd(this, -2) or event.get("full")]
    keep = [f for f in bank.get("filings") or [] if f["d"][:7] not in set(want)]
    got, errors = [], []
    for m in want:
        if time.time() - t0 > 780:
            errors.append("time")
            break
        try:
            got.extend(month_filings(m, log))
            done.add(m)
        except Exception as e:  # noqa: BLE001
            errors.append("%s %s" % (m, str(e)[:60]))
            done.discard(m)
    seen, filings = set(), []
    for f in keep + got:
        if f["adsh"] not in seen:
            seen.add(f["adsh"])
            filings.append(f)
    filings.sort(key=lambda f: (f["d"], f["adsh"] or ""))
    log("asked %d months, %d filings in all, errors %s, %.0f s" % (len(want), len(filings), errors[:5], time.time() - t0))
    if len(filings) < 500:
        raise RuntimeError("too few filings: %d (%s)" % (len(filings), errors[:3]))
    if not event.get("dry"):
        put_json(client, BANK, {"filings": filings, "done": sorted(done), "at": now.isoformat(timespec="seconds")}, max_age=60)
    spx_rows = get_json(client, SPX)
    spx = B.month_closes(spx_rows if isinstance(spx_rows, list) else [])
    doc = B.build(filings, spx, now.date(), FIRST)
    stamp = hashlib.sha256(json.dumps([doc["newest"], doc["counts"], doc["months"][-3:], VERSION]).encode()).hexdigest()[:16]
    old = get_json(client, STATE) or {}
    if event.get("dry"):
        return {"dry": True, "read": doc["read"], "counts": doc["counts"], "test": doc["test"], "years": doc["years"], "sectors": doc["sectors"][:8], "recent": doc["recent"][:10]}
    if old.get("stamp") == stamp and not event.get("force"):
        log("nothing new")
        return {"ok": True, "unchanged": True}
    generated = now.isoformat(timespec="seconds")
    doc.update({"engine": ENGINE, "version": VERSION, "generated_at": generated, "source": SOURCE, "credit": CREDIT, "errors": errors[:10],
                "note": "A case is a public company's first 8-K naming Item 1.03 (bankruptcy or receivership); a company counts again only after two years without one. Amendments are left out. Only companies that file with the SEC are counted, so private companies are not."})
    size = put_json(client, DOC, doc, max_age=1800)
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "stamp": stamp, "doc_bytes": size, "newest": doc["newest"], "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False, max_age=300)
    log("wrote %d bytes; %s" % (size, doc["read"]))
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)

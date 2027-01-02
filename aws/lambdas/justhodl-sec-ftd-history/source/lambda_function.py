"""justhodl-sec-ftd-history - the bank of the SEC's Fails-to-Deliver archive, whole, from 22 March 2004.

Once a day it reads the SEC's own index page and banks every archive it does not hold yet (two new ones a month):
the original as published, and the counts of each settlement date (ftd_archive.py). Other engines read the table it
keeps; none of them asks the SEC for these files.

Kept outside the published folder (identifiers of securities stay there; nothing under it is readable by name):
  sec-ftd/original/<file>.zip          the archive as the SEC published it, written once
  sec-ftd/summary/<file>.sum.gz        the counts of each date of that archive, written once
  sec-ftd/state/<file>.carry.gz        which securities were failing on its last date, and for how many dates
Published (figures only, no identifier of a security):
  data/warm/sec-ftd-history/joined.json.gz   every settlement date since 2004-03-22: the counts, one column each
  data/warm/sec-ftd-history/_state.json      which files are banked, their checksums, the last run

{"dry_run": true} reads and counts and writes nothing. The SEC is asked under the fleet's declared client
(aws/shared/edgar.py), slowly: one request for the index and one for each archive not yet held.
"""
from datetime import datetime, timezone
import gzip
import json
import os
import time
import urllib.request

import ftd_archive as A

ENGINE = "justhodl-sec-ftd-history"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
ORIGINAL = "sec-ftd/original/%s"
SUMMARY = "sec-ftd/summary/%s.sum.gz"
CARRY = "sec-ftd/state/%s.carry.gz"
JOINED = "data/warm/sec-ftd-history/joined.json.gz"
STATE = "data/warm/sec-ftd-history/_state.json"
STATE_CONTRACT = "sec-ftd-history-state.v1"
MIN_FILES = 400                # the page listed 437 archives in December 2026; far fewer means it was not read whole
PAUSE = 0.4                    # seconds between two requests to the SEC (its fair-access limit is ten a second)
EVERY = 25                     # the state is saved every so many archives, so a long first fill can be resumed
SOURCES = [
    {"name": "U.S. Securities and Exchange Commission - Fails-to-Deliver Data", "url": A.INDEX,
     "note": "the balance of shares that failed to be delivered at NSCC's CNS system, per security and settlement date"},
]
NOTES = [
    "A fail is a balance, not a flow: the shares still undelivered on that settlement date, old and new together.",
    "Until 15 September 2008 the SEC's files list only balances of 10,000 shares or more; from 16 September 2008 every balance. "
    "The count of securities failing 10,000 shares or more means the same thing over the whole record.",
    "The SEC's price is the close of the day before and is absent from the files of 2004 to mid-2005; dollars start where prices do.",
    "A fail can come from a long sale as well as a short one; the SEC says so on its page, and nothing here says otherwise.",
]
_s3_client = None


def _s3():
    global _s3_client
    if _s3_client is None:
        import boto3
        from botocore.config import Config
        _s3_client = boto3.client("s3", region_name="us-east-1", config=Config(retries={"max_attempts": 4, "mode": "standard"}, max_pool_connections=8))
    return _s3_client


def _now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def client():
    """The request function for sec.gov. The client string is the fleet's own; it is never logged, returned or stored."""
    import edgar
    agent = edgar.USER_AGENT

    def ask(url, timeout=120):
        if not str(url).startswith("https://www.sec.gov/"):
            raise ValueError("only the SEC's own site is asked")
        req = urllib.request.Request(url, headers={"User-Agent": agent, "Accept-Encoding": "identity"})
        with urllib.request.urlopen(req, timeout=timeout) as res:
            body = res.read(A.MAX_ZIP + 1)
        if len(body) > A.MAX_ZIP:
            raise ValueError("the answer is larger than any archive the SEC has published")
        return body
    return ask


def _stem(name):
    return name[:-4] if name.endswith(".zip") else name


def _get(s3, key):
    return s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()


def _maybe(s3, key):
    try:
        return _get(s3, key)
    except Exception as exc:  # noqa: BLE001
        code = str(getattr(exc, "response", {}).get("Error", {}).get("Code", ""))
        if code in ("NoSuchKey", "404") or type(exc).__name__ in ("NoSuchKey", "KeyError"):
            return None
        raise


def _put(s3, key, body, kind):
    s3.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType=kind, CacheControl="no-cache" if key.startswith("data/") else "private, max-age=0")


def _pack(value):
    return gzip.compress(json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode("utf-8"), 6, mtime=0)


def read_state(s3):
    raw = _maybe(s3, STATE)
    if raw is None:
        return {"contract": STATE_CONTRACT, "files": {}}
    doc = json.loads(raw)
    if doc.get("contract") != STATE_CONTRACT or not isinstance(doc.get("files"), dict):
        raise ValueError("the bank's state document is not the reviewed shape")
    return doc


def joined_doc(dates, cols, files, generated, listing):
    return {"contract": A.JOINED_CONTRACT, "engine": ENGINE, "version": A.VERSION, "generated_at": generated,
            "first": dates[0], "last": dates[-1], "all_listed_from": A.ALL_FROM, "files": len(files), "advertised": len(listing),
            "complete": len(files) == len(listing), "newest_file": files[-1], "missing_half_months": A.gaps(listing),
            "thresholds": {"n10k": A.BIG, "n100k": A.BIGGER, "n1m": A.BIGGEST, "n5": A.RUN_SHORT, "n13": A.RUN_LONG},
            "dates": dates, "cols": cols, "sources": SOURCES, "notes": NOTES,
            "investment_advice": False, "identifiers_published": False}


def run(s3, ask, deadline, dry=False, log=print, pause=PAUSE, limit=None):
    """Bank what is advertised and not held, in date order; rebuild the table. Returns a plain summary of the run."""
    started = _now()
    listing = A.advertised(ask(A.INDEX).decode("utf-8", "replace"))
    asked = 1
    if len(listing) < MIN_FILES:
        raise RuntimeError("the SEC's page lists %d archives; at least %d were expected" % (len(listing), MIN_FILES))
    state = read_state(s3)
    files = dict(state.get("files") or {})
    names = [x["name"] for x in listing]
    start = next((i for i, name in enumerate(names) if name not in files), None)
    banked, fetched, partial, kept = [], 0, False, {}

    def save(part):
        doc = {"contract": STATE_CONTRACT, "engine": ENGINE, "version": A.VERSION, "updated_at": _now(), "started_at": started,
               "advertised": len(listing), "banked": sum(1 for n in names if n in files), "partial": part,
               "missing_half_months": A.gaps(listing), "files": files,
               "superseded": sorted(n for n in files if n not in names), "sources": SOURCES}
        _put(s3, STATE, json.dumps(doc, separators=(",", ":")).encode("utf-8"), "application/json")

    def summary_of(name):
        return kept[name] if name in kept else json.loads(gzip.decompress(_get(s3, SUMMARY % _stem(name))))

    if start is not None:
        prev = listing[start - 1] if start else None
        carry, earlier = None, None
        if prev is not None:
            carry = A.carry_read(gzip.decompress(_get(s3, CARRY % _stem(prev["name"]))).decode("utf-8"))
        before = sum(files[n]["dates"] for n in names[:start])
        last = files[prev["name"]]["last"] if prev else None
        for item in listing[start:]:
            if time.time() > deadline or (limit is not None and len(banked) >= limit):
                partial = True
                break
            raw = _maybe(s3, ORIGINAL % item["name"])
            new = raw is None
            if new:
                time.sleep(pause)
                raw = ask(item["url"])
                asked += 1
                fetched += 1
            members, by_date = A.read_archive(raw)
            repeats = []
            if last and min(by_date) <= last:          # an archive that repeats the last date(s) of the one before it
                if earlier is None:
                    earlier = summary_of(prev["name"])
                by_date, repeats = A.repeated(by_date, earlier)
                if len(repeats) > 3:
                    raise ValueError("%s repeats %d dates of %s" % (item["name"], len(repeats), prev["name"]))
                log("[sec-ftd-history] %s repeats %s of %s: %s" % (item["name"], [x["date"] for x in repeats], prev["name"], ["same" if x["same"] else "differs" for x in repeats]))
            dates, cols, carry = A.summarise(by_date, carry, before)
            summary = A.file_summary(item, raw, members, dates, cols, _now(), prev["name"] if prev else None, repeats)
            earlier = summary
            if not dry:
                if new:
                    _put(s3, ORIGINAL % item["name"], raw, "application/zip")
                _put(s3, CARRY % _stem(item["name"]), gzip.compress(A.carry_text(carry).encode("utf-8"), 6, mtime=0), "application/gzip")
                _put(s3, SUMMARY % _stem(item["name"]), _pack(summary), "application/gzip")
            kept[item["name"]] = summary
            if len(kept) > 3 and not dry:              # memory: the summaries of this run are in the bucket already
                kept.pop(next(iter(kept)))
            files[item["name"]] = A.ledger_row(summary)
            banked.append(item["name"])
            before += len(dates)
            last, prev = dates[-1], item
            if len(banked) % EVERY == 0:
                log("[sec-ftd-history] %d banked this run, at %s (%s)" % (len(banked), item["name"], dates[-1]))
                if not dry:
                    save(True)

    held = [n for n in names if n in files]
    if held != names[:len(held)]:
        raise ValueError("the banked archives are not one unbroken run from the first")
    written, table = [], None
    if held:
        previous = None if banked else _maybe(s3, JOINED)
        if previous is not None:
            table = json.loads(gzip.decompress(previous))
            if table.get("contract") != A.JOINED_CONTRACT or table.get("files") != len(held) or table.get("version") != A.VERSION:
                table = None
        if table is None:
            summaries = [summary_of(name) for name in held]
            dates, cols, joined_files = A.join(summaries)
            table = joined_doc(dates, cols, joined_files, _now(), listing)
        else:
            table.update(generated_at=_now(), advertised=len(listing), complete=len(held) == len(listing), missing_half_months=A.gaps(listing))
        if not dry:
            _put(s3, JOINED, _pack(table), "application/gzip")
            written.append(JOINED)
    if not dry:
        save(partial)
        written.append(STATE)
    out = {"ok": True, "engine": ENGINE, "version": A.VERSION, "dry_run": bool(dry), "advertised": len(listing), "held": len(held),
           "banked_now": len(banked), "fetched_now": fetched, "asked": asked, "partial": partial, "complete": len(held) == len(listing),
           "first": table["first"] if table else None, "last": table["last"] if table else None, "dates": len(table["dates"]) if table else 0,
           "missing_half_months": A.gaps(listing), "written": written}
    log("[sec-ftd-history] %s" % json.dumps({k: v for k, v in out.items() if k != "written"}))
    return out


def lambda_handler(event=None, context=None):
    event = event if isinstance(event, dict) else {}
    left = context.get_remaining_time_in_millis() / 1000.0 if context is not None and hasattr(context, "get_remaining_time_in_millis") else 840.0
    try:
        return run(_s3(), client(), time.time() + max(20.0, left - 90.0), dry=event.get("dry_run") is True, limit=event.get("limit") if isinstance(event.get("limit"), int) else None)
    except Exception as exc:  # noqa: BLE001
        print("[sec-ftd-history] failed: %s: %s" % (type(exc).__name__, str(exc)[:300]))
        raise

"""justhodl-borrow-bank - what it costs to borrow a stock and how many shares are on offer, banked once a session.

Khalid, 2026-12-06: "1. Borrow cost and shares available, every stock, daily. None of your 22 short, squeeze and
fails-to-deliver engines knows what a short costs today."

The source is Interactive Brokers' public file of shortable stocks (the FTP login its own help page gives; no key).
It is a snapshot with no history: what is not banked on a day cannot be had later. Each run:
  1. logs in once and takes every country's file as it stands (eighteen files, about 5 MB);
  2. keeps each file whole, packed, under borrow-bank/original/ - OUTSIDE the published folder, because the originals
     name every security by ISIN and FIGI, and because the publisher states no terms for showing its file to others;
  3. cuts the United States table - ticker, fee, rebate, shares available - with no identifier in it, and writes the
     day's table, the month's panel (one column a day) and `latest` with each ticker's change over one and five
     sessions.
Nothing under borrow-bank/ is readable by a stranger (no key there ends .json or .html, and it is not under data/).
Engines read it with the fleet's own access. One broker's indicative rates: a reading, not the market's price.
"""
from datetime import datetime, timezone
import ftplib
import gzip
import hashlib
import io
import json
import os

import borrow_parse as P

ENGINE = "justhodl-borrow-bank"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
ROOT = "borrow-bank/"
ORIGINAL = ROOT + "original/%s/%s/%s.txt.gz"          # country, year, New York day
DAY = ROOT + "us/day/%s/%s.json.gz"                   # year, New York day
PANEL = ROOT + "us/panel/%s.json.gz"                  # month
LATEST = ROOT + "us/latest.json.gz"
STATE = ROOT + "_state.json.gz"
HOSTS = ("ftp2.interactivebrokers.com", "ftp3.interactivebrokers.com")
LOGIN = "shortstock"
TABLE_FILE = "usa.txt"
MAX_BYTES = 40 * 1024 * 1024
SOURCE = {"name": "Interactive Brokers, public file of shortable stocks", "what": "one broker's indicative borrow fee and shares on offer; not a market-wide price",
          "kept": "the United States table carries tickers only; the files as published are kept apart, unpublished"}


def fetch(hosts=HOSTS, timeout=60):
    """({file name: bytes} for every country file, {host, md5: {file: the publisher's checksum}}) from the first host that answers."""
    last = None
    for host in hosts:
        try:
            ftp = ftplib.FTP(host, timeout=timeout)
            try:
                ftp.login(LOGIN, "")
                names = sorted(n for n in ftp.nlst() if n.endswith(".txt"))
                files, sums = {}, {}
                for name in names:
                    buf = io.BytesIO()
                    ftp.retrbinary("RETR " + name, buf.write)
                    raw = buf.getvalue()
                    if len(raw) > MAX_BYTES:
                        raise ValueError("%s is larger than expected" % name)
                    files[name] = raw
                    try:
                        side = io.BytesIO()
                        ftp.retrbinary("RETR %s.md5" % name, side.write)
                        word = (side.getvalue().decode("ascii", "replace").split() or [""])[0].lower()
                        if len(word) == 32 and all(c in "0123456789abcdef" for c in word):
                            sums[name] = word
                    except ftplib.all_errors:
                        pass
            finally:
                try:
                    ftp.quit()
                except Exception:  # noqa: BLE001
                    pass
            return files, {"host": host, "md5": sums}
        except (ftplib.all_errors + (ValueError,)) as e:  # noqa: PERF203
            last = "%s: %s" % (type(e).__name__, str(e)[:160])
    raise RuntimeError("no host handed the files over (%s)" % last)


def get_json(s3, key):
    try:
        raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception as e:  # noqa: BLE001
        code = getattr(e, "response", {}).get("Error", {}).get("Code") if hasattr(e, "response") else None
        if code in ("NoSuchKey", "404") or type(e).__name__ == "NoSuchKey":
            return None
        raise
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def put_gz(s3, key, body):
    s3.put_object(Bucket=BUCKET, Key=key, Body=gzip.compress(body, 6, mtime=0), ContentType="application/gzip")


def pack(doc):
    return json.dumps(doc, separators=(",", ":")).encode()


def run(s3, fetch_fn, now=None, dry=False, log=print):
    now = now or datetime.now(timezone.utc)
    stamp = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    day = P.ny_day(now)
    files, meta = fetch_fn()
    if TABLE_FILE not in files:
        raise RuntimeError("the publisher's folder has no %s (it lists %d files)" % (TABLE_FILE, len(files)))
    doc = P.read(files[TABLE_FILE])
    table, left = P.us_table(doc)
    state = get_json(s3, STATE) or {}
    held = int(((state.get("us") or {}).get("tickers")) or 0)
    if len(table) < P.MIN_ROWS or (held and len(table) < 0.7 * held):
        raise ValueError("the United States file gives %d tickers where %d are held: refused" % (len(table), held or P.MIN_ROWS))
    age = P.file_age_hours(doc["bof"], now)
    stale = age is not None and age > P.STALE_HOURS
    month = day[:7]
    panel = P.panel_add(get_json(s3, PANEL % month) or P.new_panel(month), day, table)
    before = get_json(s3, PANEL % P.month_before(month)) if len(panel["dates"]) < 6 else None
    sums = meta.get("md5") or {}
    md5_ok = {n: hashlib.md5(raw).hexdigest() == sums[n] for n, raw in files.items() if n in sums}   # noqa: S324 - the publisher's own checksum
    summary = dict(P.stats(table), left_out=left, file_time_new_york=P.file_time(doc["bof"]), file_age_hours=age, stale=stale,
                   rows_in_file=doc["n"], signature=P.signature(table))
    head = {"engine": ENGINE, "version": P.VERSION, "day": day, "asked_at": stamp, "host": meta.get("host"), "source": SOURCE}
    latest = dict(head, schema="borrow-latest.v1", columns=P.COLUMNS, sessions_held=len((before or {}).get("dates") or []) + len(panel["dates"]),
                  us=summary, rows=P.latest_rows(day, table, panel, before))
    daydoc = dict(head, schema="borrow-day.v1", columns=P.COLUMNS[:4], us=summary, rows=table)
    written = 0
    if not dry:
        for name, raw in sorted(files.items()):
            put_gz(s3, ORIGINAL % (name[:-4], day[:4], day), raw)
            written += 1
        put_gz(s3, DAY % (day[:4], day), pack(daydoc))
        put_gz(s3, PANEL % month, pack(panel))
        put_gz(s3, LATEST, pack(latest))
        days = sorted(set((state.get("days") or [])[-400:]) | {day})
        put_gz(s3, STATE, pack({"engine": ENGINE, "version": P.VERSION, "updated_at": stamp, "day": day, "days": days, "us": summary,
                                 "files": {n: {"bytes": len(raw), "md5_matches": md5_ok.get(n)} for n, raw in sorted(files.items())}, "host": meta.get("host")}))
        written += 4
    out = {"ok": True, "engine": ENGINE, "version": P.VERSION, "dry_run": bool(dry), "day": day, "files": len(files), "bytes": sum(len(r) for r in files.values()),
           "checksums_matching": "%d of %d" % (sum(1 for v in md5_ok.values() if v), len(md5_ok)), "us": summary, "sessions_in_month": len(panel["dates"]), "objects_written": written}
    log("[borrow-bank] " + json.dumps(out, separators=(",", ":")))
    return out


def lambda_handler(event, context):
    import boto3
    event = event if isinstance(event, dict) else {}
    return run(boto3.client("s3"), fetch, dry=bool(event.get("dry_run")))

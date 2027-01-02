"""justhodl-dispersion - stock dispersion and correlation monitor, the way institutional volatility and stock-picking desks watch them:
for every trading day since 1998, over THAT day's S&P 500 members (members that later left are counted while they were in), how closely
the members move together (average pairwise correlation of daily returns over three months) and how far apart their returns are
(spread of one-month returns, and of the day's returns), with each reading's rank in its own history and a test of whether high
correlation or high dispersion came before S&P 500 falls.

Khalid, 2026-12-31 16:45 UTC: "Add all the professional tools that hedge funds and institutions use thats missinf from my system". Built
from his private Sharadar bank (personal use): only these daily statistics leave it, never a price, a row or a name of Sharadar's. The
S&P 500's monthly level for the test comes from the public datasets/s-and-p-500 file (Shiller's data, PDDL). Daily after the Sharadar
bank's own run; event {"history": true} counts every day since 1998 (a runner's job, about half an hour).
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import csv
import gzip
import io
import json
import os
import time
import urllib.request

import dp_core as C
import sharadar_bank as SBK
import sharadar_breadth as BR

ENGINE = "justhodl-dispersion"
VERSION = "1.2.2"   # 1.1.0: market liquidity (Amihud illiquidity, high-low trading spread); 1.1.1: liquidity judged against its own past year; 1.2.0: night and day returns; 1.2.1: turn of the month; 1.2.2: its verdict asks for a real margin
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/dispersion.json"
STATE = "data/dispersion/_state.json"
LOOKBACK = 70
SPX_CSV = "https://raw.githubusercontent.com/datasets/s-and-p-500/main/data/data.csv"
UA = "Mozilla/5.0 (JustHodl dispersion)"
CREDIT = ("Counted by JustHodl over the S&P 500 members of each day from Khalid's Sharadar history (personal use): daily statistics only, "
          "no licensed prices. S&P 500 monthly level for the test: Robert Shiller's data via the datasets/s-and-p-500 package (PDDL).")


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


def spx_months():
    with urllib.request.urlopen(urllib.request.Request(SPX_CSV, headers={"User-Agent": UA}), timeout=60) as r:
        text = r.read().decode("utf-8", "replace")
    out = {}
    for row in csv.DictReader(io.StringIO(text)):
        try:
            out[row["Date"][:7]] = float(row["SP500"])
        except (KeyError, ValueError, TypeError):
            continue
    return out


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    client = s3()
    now = datetime.now(timezone.utc)
    old = get_json(client, DOC) or {}
    rows = old.get("rows") or []
    if rows and len(rows[-1]) < len(C.COLS) and not event.get("history"):
        return {"ok": True, "note": "the history needs counting again for the new columns (event history)"}
    last = rows[-1][0] if rows and not event.get("history") else None
    if not last and not event.get("history"):
        return {"ok": True, "note": "waiting for the history (event history)"}
    days = BR.bank_days(client, last[:4] if last else "1997")
    if last:
        new = [d for d, _ in days if d > last]
        if not new and not event.get("force"):
            log("no new day after %s" % last)
            return {"ok": True, "unchanged": True, "last": last}
        i0 = max(0, len(days) - len(new) - LOOKBACK)
        window = days[i0:]
    else:
        window = days
    sp = SBK.get_json(client, "sharadar-bank/sp500.json", {}) or {}
    mem = BR.members_by_day(sp, [d for d, _ in window])
    def stream():
        """the day files in order, read 64 at a time so the whole history never sits in memory at once"""
        with ThreadPoolExecutor(16) as ex:
            for i in range(0, len(window), 64):
                part = window[i:i + 64]
                for (d, _), doc in zip(part, ex.map(lambda dk: BR._load(client, dk[1]), part)):
                    yield d, doc
                if i and i % 1280 == 0:
                    log("read %d of %d day files, %.0f s" % (i, len(window), time.time() - t0))
    got = C.count(stream(), mem)
    log("counted %d day files in %.0f s" % (len(window), time.time() - t0))
    keep = {r[0]: r for r in rows}
    for r in got:
        if r[1] and (last is None or r[0] > last):
            keep[r[0]] = r
    allrows = [keep[k] for k in sorted(keep)]
    doc = C.build(allrows, spx_months(), now.date().isoformat())
    log("days %d, %s to %s; %s" % (len(doc["rows"]), doc["first"], doc["last"], doc["read"]))
    if event.get("dry"):
        return {"dry": True, "read": doc["read"], "now": doc["now"], "test": doc["test"], "years": doc["years"][-5:], "first": doc["first"], "last": doc["last"]}
    generated = now.isoformat(timespec="seconds")
    doc.update({"engine": ENGINE, "version": VERSION, "generated_at": generated, "credit": CREDIT,
                "note": "Average correlation: how closely the S&P 500's members move together day to day over three months (0 = not at all, 1 = in lockstep). Dispersion: how far apart their returns are over one month. Illiquidity (Amihud): the middle member's price move per $1 million traded, basis points, 21-day average. Trading spread (Corwin and Schultz): the middle member's bid-ask spread estimated from daily highs and lows, basis points, 21-day average. Members of each day, so companies that later left are counted while they were in."})
    size = put_json(client, DOC, doc, max_age=1800)
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "last": doc["last"], "doc_bytes": size, "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False, max_age=300)
    log("wrote %d bytes" % size)
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)

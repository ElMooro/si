"""justhodl-national-stats - the free official publishers behind TradingView's economic series, read at the source.

National statistics offices and central banks that answer without a key, each at its own public service, whole history:
one bank document a publisher (data/warm/natstats/<slug>/series.json.gz) that the library, the search box and the chart read,
and one public status document (data/national-stats.json).

Run: once a day.  Publishers are read side by side, each one's own tables one after another with a pause between.  A table that
fails keeps what the bank already holds, an older date a publisher no longer serves is kept, and a bank document is written only
when its content changed.  When time runs short the run hands the publishers that are left to one more run (bounded by chain_guard).
"""
import ctypes
import gc
import gzip
import hashlib
import json
import os
import time
import traceback
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

import boto3

import chain_guard
import ns_build as B
import ns_read as R

VERSION = "1.2.1"
BUCKET = os.environ.get("BUCKET", "justhodl-dashboard-live")
PREFIX = os.environ.get("NS_PREFIX", "data/warm/natstats/")
STATUS = os.environ.get("NS_STATUS", "data/national-stats.json")
WORKERS = int(os.environ.get("NS_WORKERS", "8"))
HEAVY = {"imf", "unna", "ilo", "africa", "buba"}                         # hundreds of thousands of readings at a time: two of these at once, no more
HEAVY_WORKERS = 2
s3 = boto3.client("s3")


def now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def get_json(key, default=None):
    try:
        raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except s3.exceptions.NoSuchKey:
        return default
    except Exception as e:                                               # a list-less role answers 403 for a missing key
        if "NoSuchKey" in str(e) or "404" in str(e):
            return default
        raise
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def put_json(key, doc, gz=False, cache="public, max-age=300"):
    raw = json.dumps(doc, ensure_ascii=False, separators=(",", ":"), sort_keys=False).encode("utf-8")
    kw = {}
    if gz:
        raw = gzip.compress(raw, 6, mtime=0)
        kw = {"ContentEncoding": "gzip"} if not key.endswith(".gz") else {}
    s3.put_object(Bucket=BUCKET, Key=key, Body=raw, ContentType="application/json", CacheControl=cache, **kw)
    return len(raw)


def mark_of(e):
    m = R.stamp(e)
    return m and m + ":" + hashlib.md5(json.dumps(e, sort_keys=True).encode()).hexdigest()[:8]


def unchanged(pub, before):
    """Every file this publisher is read from is the one read last time: its last row stands and its bank is not even opened."""
    stamps = (before or {}).get("stamps") or {}
    if not before or not before.get("series") or len(stamps) < len(pub["reads"]):
        return False
    try:
        return all(stamps.get(e["t"]) and stamps[e["t"]] == mark_of(e) for e in pub["reads"])
    except Exception:  # noqa: BLE001
        return False


def tidy():
    """Hand freed memory back between publishers."""
    gc.collect()
    try:
        ctypes.CDLL("libc.so.6").malloc_trim(0)
    except Exception:  # noqa: BLE001
        pass


def one(pub, deadline, before=None, force=False):
    """Read one publisher and bank it.  Returns its status row.  `before` is its last row: a file of our own bank that has not changed
    since is not read again."""
    t0 = time.time()
    if not force and unchanged(pub, before):
        return dict({k: v for k, v in before.items() if k != "written"}, read_at=now(), seconds=round(time.time() - t0), calls=0, tables=len(pub["reads"]), tables_failed=0, tables_left=0,
                    tables_unchanged=len(pub["reads"]), errors=[])
    net = R.Net(gap=pub["gap"], deadline=deadline)
    got, errs, left, same = [], [], 0, 0
    stamps = dict((before or {}).get("stamps") or {}) if not force else {}
    key = PREFIX + pub["slug"] + "/series.json.gz"
    old = get_json(key) or {}
    held = {s["id"].split(".")[0] for s in old.get("series") or []}
    for e in pub["reads"]:
        if time.time() > deadline - 20:
            left += 1
            continue
        try:
            mark = mark_of(e)
            if mark and stamps.get(e["t"]) == mark and old.get("series"):
                same += 1
                continue
            rows = R.READ[e["k"]](net, dict(e, home=pub.get("home"), have=e["t"] in held))
            if rows:
                got += [dict(s, src=e["t"].split("/")[-1]) for s in rows]
                if mark:
                    stamps[e["t"]] = mark
            else:
                errs.append([e["t"].split("/")[-1], "no series"])
        except Exception as ex:
            errs.append([e["t"].split("/")[-1], ("%s %s" % (type(ex).__name__, ex))[:160]])
            if len(errs) >= 8 and not got and all("Error" in x[1] for x in errs):
                errs.append(["*", "the publisher does not answer; the rest is left for tomorrow"])
                break
    doc, stat = B.merge(old, got, pub)
    if doc["series"] and B.content(doc) != B.content(old):
        put_json(key, doc, gz=True)
        stat["written"] = True
    stat.update(slug=pub["slug"], name=pub["name"], country=pub["country"], link=pub["link"], terms=pub["terms"], bank=key, read_at=now(), seconds=round(time.time() - t0),
                calls=net.calls, tables=len(pub["reads"]), tables_failed=len(errs), tables_left=left, tables_unchanged=same, errors=errs[:12])
    if stamps:
        stat["stamps"] = stamps
    return stat


def lambda_handler(event=None, context=None):
    event = event or {}
    guard = chain_guard.begin(event, context)
    t0 = time.time()
    budget = (context.get_remaining_time_in_millis() / 1000.0 if context else 840) - 45
    deadline = t0 + min(budget, float(os.environ.get("NS_BUDGET", "820")))
    plans = B.plans()
    status = get_json(STATUS) or {}
    rows = {r["slug"]: r for r in status.get("publishers") or []}
    only = event.get("only")
    today = now()[:10]
    todo = [p for p in plans if (not only or p["slug"] in only)]
    if not event.get("force") and not only:
        todo = [p for p in todo if (rows.get(p["slug"]) or {}).get("read_at", "")[:10] != today or (rows.get(p["slug"]) or {}).get("tables_left")]
    # longest unread first; on the same day the slow ones lead, so that one run is enough for all
    todo.sort(key=lambda p: ((rows.get(p["slug"]) or {}).get("read_at", "")[:10], -float((rows.get(p["slug"]) or {}).get("seconds") or 0)))
    done = []

    def save():
        doc = B.status(plans, rows, VERSION, now())
        put_json(STATUS, doc)
        return doc

    def work(q):
        if time.time() > deadline - 60:
            return None
        try:
            return one(q, deadline, rows.get(q["slug"]), bool(event.get("force")))
        finally:
            tidy()

    with ThreadPoolExecutor(max(1, WORKERS - HEAVY_WORKERS)) as ex, ThreadPoolExecutor(HEAVY_WORKERS) as big:
        fut = {}
        for p in todo:
            fut[(big if any(e["k"] in HEAVY for e in p["reads"]) else ex).submit(work, p)] = p
        for f in as_completed(fut):
            p = fut[f]
            try:
                st = f.result()
            except Exception as e:
                traceback.print_exc()
                st = dict(rows.get(p["slug"]) or {}, slug=p["slug"], name=p["name"], country=p["country"], link=p["link"], terms=p["terms"], tables=len(p["reads"]), last_error=("%s %s" % (type(e).__name__, e))[:200], error_at=now())
            if st:
                rows[p["slug"]] = st
                done.append(p["slug"])
                print(json.dumps({k: st.get(k) for k in ("slug", "series", "fresh", "tables", "tables_failed", "tables_left", "seconds", "calls", "last_error")}))
                save()
    doc = save()
    left = [p["slug"] for p in todo if p["slug"] not in done or (rows[p["slug"]].get("tables_left") and not only)]
    hop = int(event.get("hop") or 0)
    if left and hop < 3 and not only:
        chain_guard.chain_invoke({"hop": hop + 1, "why": "publishers left"}, context=context)
    return {"ok": True, "version": VERSION, "read": len(done), "left": left, "series": doc["series"], "guard": bool(guard), "seconds": round(time.time() - t0)}

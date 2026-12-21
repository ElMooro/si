"""ndl_limit 1.0.0 - one rate cap for every caller of Khalid's Nasdaq Data Link key (Dec 21 2026).

Nasdaq disabled the account on Dec 15-16 2026 for going over its API speed limit (error QELx06) while the Sharadar
bank and the RTAT retail engine first loaded history.  Nasdaq's published limits for an authenticated key are 300 calls
per 10 seconds, 2,000 per 10 minutes, 50,000 per day and one call at a time.  Every caller now goes through acquire()
before each request, which keeps far inside those limits:

  spacing    at least MIN_GAP_S (3 s) between two calls from the same process: at most 20 a minute, 200 per 10 minutes
  per day    a shared count in S3 (ndl-limit/<UTC date>.json, private), reserved in blocks: DAY_CAP calls in all and a
             cap per caller (CALLER_CAP); over either, acquire() raises NdlBudget and the caller stops for the day
  one at a time  callers hold a lease (ndl-limit/lease.json) for the length of their Nasdaq work; another caller waits
             for it (up to WAIT_S) or gives up for this run, so two engines never ask at once
  stop on 429  stop429() records the lock and every caller makes no further call for STOP_429_H hours

The caps can be lowered (never raised past Nasdaq's limits) with the environment variable NDL_DAY_CAP.  No key is
read or written here."""
from __future__ import annotations

import json
import os
import threading
import time
from datetime import datetime, timedelta, timezone

VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
PREFIX = "ndl-limit/"
MIN_GAP_S = 3.0
DAY_CAP = min(int(os.environ.get("NDL_DAY_CAP") or 3000), 3000)
CALLER_CAP = {"sharadar": 1800, "rtat": 1000, "agent": 60, "ops": 50}
BLOCK = 25
WAIT_S = 1200
LEASE_S = 1500
STOP_429_H = 6


class NdlBudget(RuntimeError):
    """The day's cap for this caller (or in all) is used, or Nasdaq answered 429 in the last few hours."""


_S = {"last": 0.0, "left": 0, "lease": None, "s3": None}
_LOCK = threading.Lock()
NO_WAIT = {"agent", "ops"}   # callers that answer a page or a person: never wait for the lease


def _s3():
    if _S["s3"] is None:
        import boto3
        _S["s3"] = boto3.client("s3", region_name="us-east-1")
    return _S["s3"]


def _get(key):
    try:
        o = _s3().get_object(Bucket=BUCKET, Key=PREFIX + key)
        return json.loads(o["Body"].read()), o.get("ETag")
    except Exception:  # noqa: BLE001
        return None, None


def _put(key, doc, etag=None, new=False):
    kw = {"Bucket": BUCKET, "Key": PREFIX + key, "Body": json.dumps(doc).encode("utf-8"), "ContentType": "application/json"}
    if new:
        kw["IfNoneMatch"] = "*"
    elif etag:
        kw["IfMatch"] = etag
    try:
        _s3().put_object(**kw)
        return True
    except Exception as e:  # noqa: BLE001
        code = getattr(e, "response", {}).get("Error", {}).get("Code", "")
        if code in ("PreconditionFailed", "ConditionalRequestConflict"):
            return False
        if type(e).__name__ == "ParamValidationError":   # an older boto3 without conditional writes: plain write
            kw.pop("IfNoneMatch", None)
            kw.pop("IfMatch", None)
            _s3().put_object(**kw)
            return True
        raise


def _today():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def stopped():
    """Hours left on a recorded 429 stop, or 0."""
    doc, _ = _get("stop.json")
    if not doc:
        return 0
    try:
        until = datetime.fromisoformat(doc["until"])
    except Exception:  # noqa: BLE001
        return 0
    left = (until - datetime.now(timezone.utc)).total_seconds() / 3600
    return max(0, left)


def stop429(caller, note=""):
    """Record that Nasdaq answered 429: no caller asks again for STOP_429_H hours."""
    _S["hit429"] = True
    until = datetime.now(timezone.utc) + timedelta(hours=STOP_429_H)
    _put("stop.json", {"caller": caller, "at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                       "until": until.isoformat(timespec="seconds"), "note": str(note)[:200]})


def _reserve(caller, n):
    """Take up to n calls from today's budget (shared count, compare-and-swap on the S3 object)."""
    key = "%s.json" % _today()
    for _ in range(8):
        doc, etag = _get(key)
        fresh = doc is None
        doc = doc or {"date": _today(), "total": 0, "by": {}}
        used_c = int(doc["by"].get(caller, 0))
        room = min(DAY_CAP - int(doc["total"]), CALLER_CAP.get(caller, 50) - used_c, n)
        if room <= 0:
            return 0
        doc["total"] = int(doc["total"]) + room
        doc["by"][caller] = used_c + room
        if _put(key, doc, etag=etag, new=fresh):
            return room
        time.sleep(0.5)
    return 0


def acquire(caller):
    """Call before every Nasdaq Data Link request. Sleeps to keep the spacing; raises NdlBudget when over a cap.
    Threads in one process take turns (one call at a time)."""
    with _LOCK:
        _acquire(caller)


def _acquire(caller):
    if _S.get("hit429") or (not _S.get("stop_checked") and stopped() > 0):
        raise NdlBudget("Nasdaq answered 429 within the last %d hours; no calls until then" % STOP_429_H)
    _S["stop_checked"] = True
    if _S["lease"] != caller and not lease(caller, wait_s=0 if caller in NO_WAIT else WAIT_S):
        raise NdlBudget("%s: another engine is using the Nasdaq key; this run stops" % caller)
    if _S["left"] <= 0:
        _S["left"] = _reserve(caller, BLOCK)
        if _S["left"] <= 0:
            raise NdlBudget("%s: today's Nasdaq call cap is used" % caller)
    wait = MIN_GAP_S - (time.time() - _S["last"])
    if wait > 0:
        time.sleep(wait)
    _S["last"] = time.time()
    _S["left"] -= 1


def lease(caller, wait_s=WAIT_S):
    """Hold the one-at-a-time lease for this run. False when another caller holds it past wait_s."""
    t0 = time.time()
    while True:
        doc, etag = _get("lease.json")
        now = time.time()
        if not doc or float(doc.get("until", 0)) < now or doc.get("holder") == caller:
            new = {"holder": caller, "until": now + LEASE_S, "at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
            if _put("lease.json", new, etag=etag if doc else None, new=not doc):
                _S["lease"] = caller
                return True
        if now - t0 > wait_s:
            return False
        time.sleep(20)


def release(caller):
    doc, etag = _get("lease.json")
    if doc and doc.get("holder") == caller:
        _put("lease.json", {"holder": None, "until": 0}, etag=etag)
    _S["lease"] = None

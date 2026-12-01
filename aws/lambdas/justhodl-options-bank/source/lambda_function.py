"""justhodl-options-bank - every option chain our engines read, kept in the warehouse once a day.

Ten engines asked Massive (Polygon) for option chains, each for itself.  Massive is about to close the account
(Khalid, 2026-11-29; 2026-12-01: "Options bank from Cboe").  This engine is the one that asks a provider: once a day,
after the US options session has ended, it reads Cboe's delayed chain of each underlying our engines use and keeps it
as it came, one write-once document a chain a session:

    options-bank/cboe/<year>/<session>/<SYMBOL>.json.gz      the chain (see ob_build)
    options-bank/cboe/manifest.json.gz                       every underlying's newest session and where it is
    options-bank/cboe/_state/state.json.gz

The chains are kept outside data/ on purpose: they are a provider's quotes, read by our engines, never served.
Engines read the bank through aws/shared/options_bank_read.py; none of them asks Cboe.

A day without a session (a holiday) is told from the first chain: nothing traded since the session before, so nothing
is written.  A chain already kept for the session is not asked for again.

Events:  {}                             the daily run
         {"dry_run": true}              read, build and check; write nothing; return the summary
         {"symbols": ["SPY", ...]}      these underlyings instead of the list
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gzip
import json
import os
import time
import urllib.error
import urllib.request

import boto3

import ob_build as B

ENGINE = "justhodl-options-bank"
S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
ROOT = "options-bank/cboe/"
CHAIN = ROOT + "%s/%s/%s.json.gz"
MANIFEST = ROOT + "manifest.json.gz"
STATE = ROOT + "_state/state.json.gz"
SOURCE = "https://cdn.cboe.com/api/global/delayed_quotes/options/%s.json"
HEADERS = {"User-Agent": "JustHodl-options-bank/1.0 (+https://justhodl.ai)", "Accept": "application/json"}
DESKS = {"tickets": "data/trade-tickets.json", "cascade": "data/theme-cascade.json", "radar": "data/convergence-radar.json",
         "momentum": "data/momentum-leaders.json"}
SENTINEL = "SPY"            # the first chain read: it says whether there was a session
WORKERS = 4
TIMEOUT_S = 25
MAX_BYTES = 48 * 1024 * 1024
BUDGET_S = 780
MAX_SYMBOLS = 400
KEEP_SESSIONS = 60          # sessions listed in the manifest

s3 = boto3.client("s3")


# ----------------------------------------------------------------------------------------------- the bucket
def _get(key):
    try:
        body = s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()
    except Exception:                                # noqa: BLE001
        return None
    return gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body


def _json(key):
    raw = _get(key)
    try:
        return json.loads(raw) if raw else None
    except Exception:                                # noqa: BLE001
        return None


def _put(key, doc, meta=None):
    body = gzip.compress(json.dumps(doc, separators=(",", ":")).encode(), 6)
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=body, ContentType="application/json", ContentEncoding="gzip",
                  CacheControl="no-store", Metadata=meta or {})
    return len(body)


# ----------------------------------------------------------------------------------------------- the provider
def read_chain(symbol):
    """(payload, None, bytes) or (None, why, 0).  Cboe writes an index with a leading underscore; ours carry none."""
    req = urllib.request.Request(SOURCE % symbol, headers=HEADERS)
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT_S) as resp:
            raw = resp.read(MAX_BYTES + 1)
    except urllib.error.HTTPError as exc:
        return None, "HTTP %s" % exc.code, 0
    except Exception as exc:                         # noqa: BLE001
        return None, type(exc).__name__, 0
    if len(raw) > MAX_BYTES:
        return None, "larger than %d MB" % (MAX_BYTES // 1048576), 0
    try:
        return json.loads(raw), None, len(raw)
    except Exception:                                # noqa: BLE001
        return None, "not JSON", len(raw)


def lambda_handler(event, context):
    event = event if isinstance(event, dict) else {}
    dry = bool(event.get("dry_run"))
    started = time.time()
    now = datetime.now(timezone.utc)
    stamp = now.isoformat(timespec="seconds")
    session = B.session_of(now)
    state = _json(STATE) or {}
    state.setdefault("symbols", {})
    state.setdefault("sessions", {})
    state.setdefault("no_session", {})

    asked = event.get("symbols")
    if isinstance(asked, list) and asked:
        names, from_desks = [str(s).upper() for s in asked if B.SYMBOL.match(str(s).upper())][:MAX_SYMBOLS], 0
    else:
        names, from_desks = B.pick(B.CORE, {k: _json(v) for k, v in DESKS.items()})
    names = names[:MAX_SYMBOLS]
    summary = {"engine": ENGINE, "version": B.VERSION, "generated_at": stamp, "dry_run": dry, "session": session,
               "underlyings": len(names), "from_the_desks": from_desks}

    if session in state["no_session"] and not dry:
        summary.update(no_session=state["no_session"][session], seconds=round(time.time() - started, 1))
        print("[options-bank] %s" % json.dumps(summary))
        return summary

    done = {s for s, v in state["symbols"].items() if v.get("session") == session}
    kept, not_kept, wire = {}, {}, 0

    def before_of(symbol):
        rec = state["symbols"].get(symbol) or {}
        return _json(rec["key"]) if rec.get("key") and rec.get("session") != session else None

    def one(symbol):
        if time.time() - started > BUDGET_S:
            return symbol, None, "the run's time was up", 0
        payload, why, size = read_chain(symbol)
        if payload is None:
            return symbol, None, why, size
        try:
            doc = B.chain(symbol, payload, stamp, session)
        except ValueError as exc:
            return symbol, None, str(exc), size
        return symbol, doc, None, size

    def keep(symbol, doc, size):
        rec = {"session": session, "key": CHAIN % (session[:4], session, symbol), "captured_at": stamp, **doc["counts"]}
        if not dry:
            rec["bytes"] = _put(rec["key"], doc, {"session": session, "symbol": symbol, "contracts": str(doc["counts"]["contracts"])})
            state["symbols"][symbol] = rec
        kept[symbol] = rec

    # the sentinel first: was there a session at all?
    todo = [s for s in names if s not in done]
    if SENTINEL in todo:
        symbol, doc, why, size = one(SENTINEL)
        wire += size
        if doc is None:
            summary.update(stopped="%s could not be read (%s): nothing is written without it" % (SENTINEL, why), seconds=round(time.time() - started, 1))
            print("[options-bank] %s" % json.dumps(summary))
            return summary
        refused = B.check(doc, before_of(SENTINEL))
        if refused and "no session" in refused:
            if not dry:
                state["no_session"][session] = refused
                _put(STATE, state)
            summary.update(no_session=refused, seconds=round(time.time() - started, 1))
            print("[options-bank] %s" % json.dumps(summary))
            return summary
        if refused:
            not_kept[SENTINEL] = refused
        else:
            keep(SENTINEL, doc, size)
        todo = [s for s in todo if s != SENTINEL]

    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        for symbol, doc, why, size in pool.map(one, todo):
            wire += size
            if doc is None:
                not_kept[symbol] = why
                continue
            refused = B.check(doc)
            if refused:
                not_kept[symbol] = refused
                continue
            keep(symbol, doc, size)

    summary.update({
        "kept": len(kept), "kept_before_this_run": len(done), "not_kept": not_kept,
        "contracts": sum(v["contracts"] for v in kept.values()),
        "mb_on_the_wire": round(wire / 1e6, 1), "mb_written": round(sum(v.get("bytes", 0) for v in kept.values()) / 1e6, 1),
        "seconds": round(time.time() - started, 1),
    })
    if dry:
        summary["sample"] = {s: kept[s] for s in list(kept)[:5]}
        print("[options-bank] %s" % json.dumps({k: summary[k] for k in ("version", "dry_run", "session", "underlyings", "kept", "contracts", "seconds")}))
        return summary
    if kept:
        state["sessions"][session] = {"kept": len(kept) + len(done), "at": stamp}
    state["sessions"] = {d: state["sessions"][d] for d in sorted(state["sessions"])[-KEEP_SESSIONS:]}
    state["no_session"] = {d: state["no_session"][d] for d in sorted(state["no_session"])[-KEEP_SESSIONS:]}
    _put(STATE, state)
    _put(MANIFEST, {
        "schema": "options-bank-manifest.v1", "engine": ENGINE, "version": B.VERSION, "generated_at": stamp,
        "what": "Cboe's delayed option chain of every underlying our engines read, one document a chain a session, kept once a day after the US "
                "options session. Engines read it through options_bank_read; none of them asks a provider.",
        "source": "cboe-delayed", "newest_session": (sorted(state["sessions"]) or [None])[-1], "sessions": state["sessions"],
        "no_session": state["no_session"], "symbols": state["symbols"], "fields": B.FIELDS,
        "last_run": {k: summary[k] for k in ("session", "underlyings", "from_the_desks", "kept", "kept_before_this_run", "not_kept", "contracts", "mb_on_the_wire", "mb_written", "seconds")},
    })
    print("[options-bank] %s" % json.dumps({k: summary[k] for k in ("version", "dry_run", "session", "underlyings", "kept", "kept_before_this_run", "contracts", "mb_written", "seconds")}))
    return summary

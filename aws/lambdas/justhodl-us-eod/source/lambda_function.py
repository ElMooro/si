"""justhodl-us-eod - the whole US market's end-of-day session from FMP, kept beside Massive's and standing in for it.

The warehouse's whole-market daily files (data/warm/polygon-full/grouped/<year>/<date>.json.gz) are written by
justhodl-polygon-full from Massive (Polygon).  The per-ticker fold, the factor book, the chart's daily bars and the
engines that read the bank first all stand on them.  Massive is about to close the account (Khalid, 2026-11-29).

Once a day, after justhodl-polygon-full has had its turn, this engine
  1. asks FMP for its whole-market end-of-day file of each of the last four sessions it has not built yet (one file a
     session, one request, at most three a run and a minute apart: FMP's bulk lane allows no more) and keeps the file
     as it came:                                   data/warm/us-eod/fmp-eod-bulk/<year>/<date>.csv.gz
  2. builds that session for the tickers listed in the United States (Nasdaq Trader's symbol directory, kept at
     data/warm/us-eod/universe/latest.txt.gz) in the envelope Massive's files have (see ue_build), asking FMP by name
     for the few heavily traded names its file lacks:   data/warm/us-eod/grouped/<year>/<date>.json.gz
  3. where Massive's own file of that session is there, measures the two against each other and publishes it;
     where Massive's file is MISSING, writes its own session at Massive's key, marked as a stand-in - so every reader
     goes on as before, and the day Massive stops answering this takes over by itself.  It never replaces a file
     that is there.
  4. writes data/warm/us-eod/manifest.json: every session it holds, how it compares, which ones it stands in for.

Events:  {}                                   the daily run
         {"dry_run": true}                    build and compare, write nothing, return the summary
         {"dates": ["2026-11-24"], ...}       these sessions instead of the last four
         {"fill": false}                      never write at Massive's key in this run
"""
from datetime import datetime, timedelta, timezone
import gzip
import json
import os
import time
import urllib.error
import urllib.request

import boto3

import ue_build as B
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE = "justhodl-us-eod"
S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
ROOT = "data/warm/us-eod/"
KEEP = ROOT + "fmp-eod-bulk/%s/%s.csv.gz"
OWN = ROOT + "grouped/%s/%s.json.gz"
UNIVERSE = ROOT + "universe/latest.txt.gz"
MANIFEST = ROOT + "manifest.json"
STATE = ROOT + "_state/state.json.gz"
MASSIVE = "data/warm/polygon-full/grouped/%s/%s.json.gz"
FMP = "https://financialmodelingprep.com/stable/"
DIRECTORY = "https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqtraded.txt"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"
LOOK_BACK = 4               # sessions
READY_AFTER_H = 4           # hours after the 16:00 New York close before a session is asked for
BULK_GAP_S = 61             # a second whole-market file inside a minute is answered 429
MAX_BULK = 3
NAME_CAP = 150              # names asked one by one in a run
NAME_MIN_DOLLARS = 1e6      # ... each having traded at least this much the session before
BUDGET_S = 250
KEEP_SESSIONS = 40          # sessions listed in the manifest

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


def _there(key):
    try:
        s3.head_object(Bucket=S3_BUCKET, Key=key)
        return True
    except Exception:                                # noqa: BLE001
        return False


def _put(key, body, kind, meta=None, gz=True):
    data = gzip.compress(body, 6) if gz else body
    extra = {"ContentEncoding": "gzip"} if gz and not key.endswith(".gz") else {}
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=data, ContentType=kind, Metadata=dict({"engine": ENGINE}, **(meta or {})), **extra)
    return len(data)


# ----------------------------------------------------------------------------------------------- the providers
def http(url, timeout=90):
    """-> (status, bytes, bytes on the wire).  The address is never logged: it carries the key."""
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "*/*", "Accept-Encoding": "gzip"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            wire = len(raw)
            if resp.headers.get("Content-Encoding") == "gzip" or raw[:2] == b"\x1f\x8b":
                raw = gzip.decompress(raw)
            return resp.status, raw, wire
    except urllib.error.HTTPError as exc:
        return exc.code, b"", 0
    except Exception:                                # noqa: BLE001
        return 0, b"", 0


def fmp_key():
    from managed_secret import managed_secret
    return managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))


def directory(dry):
    """The tickers listed in the United States -> (universe, how it was told)."""
    st, raw, _w = http(DIRECTORY, timeout=40)
    if st == 200:
        uni, _etf = B.universe_from_directory(raw.decode("utf-8", "replace"))
        if len(uni) >= B.MIN_ROWS:
            if not dry:
                _put(UNIVERSE, raw, "text/plain")
            return uni, "Nasdaq Trader symbol directory, read this run"
    kept = _get(UNIVERSE)
    if kept:
        uni, _etf = B.universe_from_directory(kept.decode("utf-8", "replace"))
        if len(uni) >= B.MIN_ROWS:
            return uni, "Nasdaq Trader symbol directory, the copy kept (the directory did not answer: HTTP %s)" % st
    return {}, "the directory did not answer (HTTP %s) and no copy is kept" % st


# ----------------------------------------------------------------------------------------------- sessions
def due(now, n=LOOK_BACK):
    """The n newest weekdays whose New York close is READY_AFTER_H hours past, newest first."""
    out, day = [], now.astimezone(B.NY).date()
    while len(out) < n:
        if day.weekday() < 5 and B.close_stamp(day.isoformat()) / 1000 + READY_AFTER_H * 3600 <= now.timestamp():
            out.append(day.isoformat())
        day -= timedelta(days=1)
    return out


def before(date_iso, days=9):
    """The newest earlier session the warehouse holds, Massive's first -> (date, document, whose)."""
    y, m, d = (int(x) for x in date_iso.split("-"))
    day = datetime(y, m, d).date()
    for _ in range(days):
        day -= timedelta(days=1)
        if day.weekday() >= 5:
            continue
        ds = day.isoformat()
        for key, whose in ((MASSIVE % (ds[:4], ds), "massive"), (OWN % (ds[:4], ds), "own")):
            doc = _json(key)
            if isinstance(doc, dict) and len(doc.get("results") or []) >= B.MIN_ROWS:
                return ds, doc, whose
    return None, None, None


def by_name(names, date_iso, key, deadline):
    """Ask FMP for one session of each of these names -> ({norm: (o, h, l, c, v)}, how the asking went).

    The week up to the session is asked and the session's own row taken: a span of one day is answered empty.
    One name at a time, ten a second at the most: asked eight at a time, every one of them was turned away."""
    out, went = {}, {}
    y, m, d = (int(x) for x in date_iso.split("-"))
    since = (datetime(y, m, d) - timedelta(days=7)).date().isoformat()

    def note(what):
        went[what] = went.get(what, 0) + 1

    for k in names:
        if time.time() > deadline:
            note("not asked, out of time")
            continue
        t0 = time.time()
        st, raw, _w = http(FMP + "historical-price-eod/full?symbol=%s&from=%s&to=%s&apikey=%s" % (k, since, date_iso, key), timeout=20)
        if st != 200:
            note("HTTP %s" % st)
        else:
            try:
                rows = json.loads(raw)
            except Exception:                        # noqa: BLE001
                rows = None
            found = False
            for x in rows if isinstance(rows, list) else []:
                if (x.get("date") or "")[:10] == date_iso:
                    row = tuple(B._num(x.get(f)) for f in ("open", "high", "low", "close", "volume"))
                    if B.holds_together(*row):
                        out[k], found = row, True
            note("answered" if found else "no row of that session")
        time.sleep(max(0.0, 0.1 - (time.time() - t0)))
    return out, went


def lambda_handler(event, context):
    event = event or {}
    started = time.time()
    deadline = started + BUDGET_S
    now = datetime.now(timezone.utc)
    stamp = now.replace(microsecond=0).isoformat()
    dry, fill = bool(event.get("dry_run")), event.get("fill", True) is not False
    key = fmp_key()
    if not key:
        raise RuntimeError("the FMP key is not readable: nothing is asked, nothing is written")
    universe, universe_source = directory(dry)
    state = _json(STATE) or {"sessions": {}, "no_session": {}}
    dates = [d for d in (event.get("dates") or due(now)) if d not in state.get("no_session", {})]
    out, bulk_calls, wire_total, last_bulk = {}, 0, 0, 0.0
    for ds in dates:
        rec = dict(state["sessions"].get(ds) or {})
        massive_key, own_key = MASSIVE % (ds[:4], ds), OWN % (ds[:4], ds)
        massive_there = _there(massive_key)
        if not dry and not event.get("dates") and rec.get("built") and (massive_there or rec.get("stands_in")) and (rec.get("compared") or rec.get("stands_in")):
            out[ds] = dict(rec, skipped="built and settled on an earlier run")
            continue
        text = _get(KEEP % (ds[:4], ds))
        if text is None:
            if bulk_calls >= MAX_BULK or time.time() + BULK_GAP_S + 30 > deadline and bulk_calls:
                out[ds] = dict(rec, waiting="FMP's file of this session is asked on the next run (%d asked in this one)" % bulk_calls)
                continue
            if bulk_calls:
                time.sleep(max(0.0, BULK_GAP_S - (time.time() - last_bulk)))
            st, raw, wire = http(FMP + "eod-bulk?date=%s&apikey=%s" % (ds, key), timeout=120)
            bulk_calls, wire_total, last_bulk = bulk_calls + 1, wire_total + wire, time.time()
            if st != 200 or not raw:
                out[ds] = dict(rec, not_read="FMP's whole-market file: HTTP %s" % st)
                continue
            text = raw
            fresh = True
        else:
            fresh = False
        rows, counts = B.parse_bulk(text.decode("utf-8", "replace"), ds)
        prior_date, prior, prior_whose = before(ds)
        uni, uni_source = universe, universe_source
        if len(uni) < B.MIN_ROWS and prior:
            uni, uni_source = B.universe_from_sessions([prior]), "the tickers of the session of %s in the warehouse (%s)" % (prior_date, universe_source)
        listed = sum(1 for k in rows if k in uni)
        if listed < B.MIN_ROWS // 8:                                             # a holiday: other markets' rows only
            age_days = (now.date() - datetime.strptime(ds, "%Y-%m-%d").date()).days
            if age_days >= 2 and not dry:
                state.setdefault("no_session", {})[ds] = "FMP's file holds %d US rows of this date: not a session (a holiday)" % listed
            out[ds] = dict(rec, no_session="FMP's file holds %d US rows dated %s" % (listed, ds), counts=counts)
            continue
        named = {}
        if prior:
            lack = sorted(((r["c"] * (r.get("v") or 0), B.norm(r["T"])) for r in prior.get("results") or [] if isinstance(r.get("c"), (int, float))
                           and B.norm(r.get("T")) in uni and B.norm(r.get("T")) not in rows and r["c"] * (r.get("v") or 0) >= NAME_MIN_DOLLARS), reverse=True)[:NAME_CAP]
            named, went = by_name([k for _d, k in lack], ds, key, deadline - 20) if lack else ({}, {})
            rec["asked_by_name"], rec["answered_by_name"], rec["by_name"] = len(lack), len(named), went
        doc = B.session(rows, uni, ds, stamp, uni_source, by_name=named)
        refused = B.check(doc, len(prior.get("results") or []) if prior else None, prior)
        rec.update({"names": doc["resultsCount"], "file": counts, "universe": uni_source, "before": prior_date and "%s (%s)" % (prior_date, prior_whose), "built_at": stamp})
        if refused:
            out[ds] = dict(rec, refused=refused)
            continue
        massive_doc = _json(massive_key) if massive_there else None
        own_massive = bool(massive_doc) and not (massive_doc or {}).get("stand_in")
        if own_massive:
            rec["compared"] = B.compare(doc, massive_doc)
        if not dry:
            if fresh and counts.get("dated", 0) >= B.MIN_ROWS:
                _put(KEEP % (ds[:4], ds), text, "text/csv")
            body = json.dumps(doc, separators=(",", ":")).encode()
            _put(own_key, body, "application/json", {"session": ds, "names": str(doc["resultsCount"])})
            rec["built"] = doc["stand_in"]["content_sha256"]
            if fill and not massive_there and not _there(massive_key):          # never over a file that is there
                _put(massive_key, body, "application/json", {"session": ds, "stand-in": "fmp-eod-bulk", "names": str(doc["resultsCount"])})
                rec["stands_in"] = stamp
            state["sessions"][ds] = rec
        out[ds] = rec
    standing = sorted(d for d, v in state["sessions"].items() if v.get("stands_in"))
    summary = {
        "engine": ENGINE, "version": B.VERSION, "generated_at": stamp, "dry_run": dry, "sessions_due": dates, "sessions": out,
        "stands_in_for": standing, "universe": {"names": len(universe), "source": universe_source},
        "fmp": {"whole_market_files_asked": bulk_calls, "mb_on_the_wire": round(wire_total / 1e6, 2)},
        "seconds": round(time.time() - started, 1),
    }
    if not dry:
        keep = sorted(state["sessions"])[-KEEP_SESSIONS:]
        state["sessions"] = {d: state["sessions"][d] for d in keep}
        _put(STATE, json.dumps(state, separators=(",", ":")).encode(), "application/json")
        manifest = {
            "schema": "us-eod-manifest.v1", "engine": ENGINE, "version": B.VERSION, "generated_at": stamp,
            "what": "The whole US market's end-of-day session built from FMP's whole-market file, kept beside Massive's own file of the same day and measured against it. Where Massive's file is missing this one is written in its place, marked as a stand-in.",
            "newest_session": (sorted(state["sessions"]) or [None])[-1], "stands_in_for": standing,
            "sessions": {d: {k: v for k, v in state["sessions"][d].items() if k in ("names", "compared", "stands_in", "asked_by_name", "answered_by_name", "by_name", "built_at", "before", "universe")} for d in keep},
            "no_session": state.get("no_session", {}), "universe": summary["universe"], "last_run": {"fmp": summary["fmp"], "seconds": summary["seconds"]},
            "not_carried": ["vw", "n"],
        }
        _put(MANIFEST, json.dumps(manifest, indent=1).encode(), "application/json")
    print("[us-eod] %s" % json.dumps({k: summary[k] for k in ("version", "dry_run", "sessions_due", "stands_in_for", "fmp", "seconds")}))
    return summary

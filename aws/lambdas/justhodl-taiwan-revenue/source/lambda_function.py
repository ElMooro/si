"""justhodl-taiwan-revenue - every Taiwan-listed company's monthly revenue, banked as it is filed.

Khalid, 2026-12-06: "2. Taiwan monthly company sales (TSMC, Foxconn, Quanta and the rest of the AI hardware chain) ...
weeks before US companies report."

The source is the exchanges' own monthly file (one CSV a market a month; open data under Taiwan's Open Government
Data License). Each run asks for the two newest months of both markets - the month being filed and the one before -
and a few older months the bank does not hold yet (all of them on the first run: history from 2013). It writes only
what changed: the month's table, the panel of every company's revenue by month, the company list, the file as
published, and the reading data/taiwan-revenue.json (the market, each industry, the hardware chain).
"""
from datetime import datetime, timedelta, timezone
import gzip
import hashlib
import json
import os
import time
import urllib.error
import urllib.request

import tw_parse as P
import tw_read as R

ENGINE = "justhodl-taiwan-revenue"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
ROOT = "data/warm/taiwan-revenue/"
MONTH = ROOT + "month/%s.json.gz"
PANEL = ROOT + "panel.json.gz"
COMPANIES = ROOT + "companies.json.gz"
STATE = ROOT + "_state.json.gz"
ORIGINAL = ROOT + "original/%s/%s.csv.gz"            # market, month
DOCUMENT = "data/taiwan-revenue.json"
CLIENT = "JustHodl-taiwan-revenue/1.0 (+https://justhodl.ai)"
MAX_BYTES = 30 * 1024 * 1024
PAUSE = 1.0
BACKFILL = 8                                         # older months asked for in an ordinary run
BUDGET = 780.0                                       # seconds of asking; the function's limit is 900
TURNED_AWAY = 4                                      # answers in a row that are an error or no table: the publisher has had enough for now


def ask(url, timeout=60):
    req = urllib.request.Request(url, headers={"User-Agent": CLIENT, "Accept": "text/csv,*/*"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read(MAX_BYTES + 1)
    if len(raw) > MAX_BYTES:
        raise ValueError("the file is larger than expected")
    return raw


def get_json(s3, key):
    try:
        raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception as e:  # noqa: BLE001
        code = getattr(e, "response", {}).get("Error", {}).get("Code") if hasattr(e, "response") else None
        if code in ("NoSuchKey", "404") or type(e).__name__ == "NoSuchKey":
            return None
        raise
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def pack(doc):
    return json.dumps(doc, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def put_gz(s3, key, body):
    s3.put_object(Bucket=BUCKET, Key=key, Body=gzip.compress(body, 6, mtime=0), ContentType="application/gzip")


def not_there(e):
    return isinstance(e, urllib.error.HTTPError) and e.code in (404, 410)


def run(s3, fetch, now=None, dry=False, backfill=BACKFILL, budget=BUDGET, pause=PAUSE, log=print, clock=time.time, sleep=time.sleep):
    now = now or datetime.now(timezone.utc)
    stamp = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    today = (now + timedelta(hours=8)).strftime("%Y-%m-%d")                 # the day in Taipei
    started = clock()
    state = get_json(s3, STATE) or {}
    held = state.get("months") or {}
    newest = P.month_before(today[:7])
    fresh = [newest, P.month_before(newest)]
    gaps = [m for m in P.months(P.FIRST, P.month_before(newest, 2)) if any(k not in (held.get(m) or {}) for k in P.MARKETS)]
    todo = fresh + gaps[::-1][:max(0, int(backfill))]
    panel = get_json(s3, PANEL) or P.new_panel()
    companies = get_json(s3, COMPANIES) or {}
    docs, changes, changed, errors, asked, written, stopped, turned_away = {}, {}, [], [], 0, 0, None, 0
    for m in todo:
        if clock() - started > budget:
            stopped = "out of time with %d months still to ask" % (len(todo) - todo.index(m))
            break
        if turned_away >= TURNED_AWAY:
            stopped = "the publisher is turning requests away: %d months left for the next run" % (len(todo) - todo.index(m))
            break
        monthdoc, touched, originals = None, False, {}
        for market in P.MARKETS:
            if asked and pause:
                sleep(pause)
            asked += 1
            was = dict((held.get(m) or {}).get(market) or {})
            try:
                raw = fetch(P.url(market, m))
                rows = P.read_csv(raw, m)
            except Exception as e:  # noqa: BLE001 - one month of one market must not cost the others
                if m in fresh and not_there(e):
                    held.setdefault(m, {})[market] = dict(was, asked_at=stamp, n=was.get("n", 0))
                else:
                    errors.append("%s %s: %s: %s" % (m, market, type(e).__name__, str(e)[:120]))
                    turned_away += 1
                continue
            if not rows and m not in fresh:
                errors.append("%s %s: an old month answered without a table (asked again next run)" % (m, market))
                turned_away += 1
                continue
            turned_away = 0
            if was.get("n") and len(rows) < 0.9 * was["n"]:
                errors.append("%s %s: %d companies where %d are held: refused" % (m, market, len(rows), was["n"]))
                continue
            sig = P.signature(rows)
            entry = dict(was, n=len(rows), asked_at=stamp, signature=sig)
            if rows and sig != was.get("signature"):
                if monthdoc is None:
                    monthdoc = (get_json(s3, MONTH % m) if any((v or {}).get("n") for v in (held.get(m) or {}).values()) else None) or \
                        {"schema": "taiwan-revenue-month.v1", "month": m, "unit": "thousand New Taiwan dollars", "columns": P.ROW, "rows": {}, "notes": {}}
                monthdoc["rows"] = {c: v for c, v in monthdoc["rows"].items() if v[0] != market}
                monthdoc["rows"].update(P.month_rows(market, rows))
                monthdoc["notes"] = dict({c: t for c, t in (monthdoc.get("notes") or {}).items() if c in monthdoc["rows"]},
                                         **{r["code"]: r["note"] for r in rows if r["note"] and r["note"] != "-"})
                for r in rows:
                    info = companies.get(r["code"]) or {"first": m}
                    if m >= info.get("last", ""):
                        info.update(name=r["name"], industry=r["industry"], market=market, last=m)
                    info["first"] = min(info.get("first", m), m)
                    companies[r["code"]] = info
                if m in fresh:                       # the day the bank first saw each company in a month still being filed
                    monthdoc.setdefault("seen_since", today)
                    seen = monthdoc.setdefault("seen", {})
                    for r in rows:
                        seen.setdefault(r["code"], today)
                entry.update(changed_at=stamp, table_date=max((r["table_date"] for r in rows if r["table_date"]), default=None))
                touched, originals[market] = True, raw
            held.setdefault(m, {})[market] = entry
        if touched:
            monthdoc["updated_at"] = stamp
            changes[m] = {c: v[1] for c, v in monthdoc["rows"].items()}
            changed.append(m)
            if not dry:
                put_gz(s3, MONTH % m, pack(monthdoc))
                for market, raw in originals.items():
                    put_gz(s3, ORIGINAL % (market, m), raw)
                written += 1 + len(originals)
        if m in fresh:
            docs[m] = monthdoc if monthdoc is not None else (get_json(s3, MONTH % m) if any((v or {}).get("n") for v in (held.get(m) or {}).values()) else None)
    if changes:
        panel = P.panel_merge(panel, changes)
    counts = {m: sum((v or {}).get("n", 0) for v in mk.values()) for m, mk in held.items()}
    document = R.build(panel, companies, counts, today, {m: d or {} for m, d in docs.items()}, stamp, P.VERSION)
    doc_sig = hashlib.sha256(pack({k: v for k, v in document.items() if k != "generated_at"})).hexdigest()[:24]
    doc_changed = bool(document.get("ok")) and doc_sig != state.get("document_signature")
    if not dry:
        if changes:
            put_gz(s3, PANEL, pack(panel))
            put_gz(s3, COMPANIES, pack(companies))
            written += 2
        if doc_changed:
            s3.put_object(Bucket=BUCKET, Key=DOCUMENT, Body=pack(document), ContentType="application/json", CacheControl="public, max-age=300")
            written += 1
        put_gz(s3, STATE, pack({"engine": ENGINE, "version": P.VERSION, "updated_at": stamp, "months": held,
                                 "document_signature": doc_sig if document.get("ok") else state.get("document_signature")}))
        written += 1
    left = [m for m in P.months(P.FIRST, newest) if any(k not in (held.get(m) or {}) for k in P.MARKETS)]
    out = {"ok": not errors, "engine": ENGINE, "version": P.VERSION, "dry_run": bool(dry), "at": stamp, "taipei_day": today, "requests": asked, "months_changed": changed[:12],
           "months_changed_count": len(changed), "errors": errors[:12], "months_held": len([m for m, n in counts.items() if n]), "months_still_to_fetch": len(left), "stopped": stopped,
           "month": document.get("month"), "in_progress": (document.get("in_progress") or {}).get("month"), "filed_so_far": (document.get("in_progress") or {}).get("filed"),
           "companies": len(panel.get("revenue") or {}), "document_changed": doc_changed, "objects_written": written,
           "chain": (document.get("chain") or {}).get("pulse"), "checks": document.get("checks")}
    log("[taiwan-revenue] " + json.dumps(out, separators=(",", ":"), ensure_ascii=False))
    out["_document"] = document
    return out


def lambda_handler(event, context):
    import boto3
    event = event if isinstance(event, dict) else {}
    out = run(boto3.client("s3"), ask, dry=bool(event.get("dry_run")), backfill=int(event.get("backfill", BACKFILL)))
    out.pop("_document", None)
    if out["errors"] and not out["months_held"]:
        raise RuntimeError("nothing could be read: %s" % out["errors"][:3])
    return out

"""justhodl-rents-housing - rents and the housing market in one reading, from sources an engine may read.

Khalid, 2026-12-06: "Continue with these: What I'd add, in order" - 4. rents and housing.

The three publishers first named were read for their terms before anything was asked of them. Redfin's download hub is
for non-commercial use only; Zillow's and Apartment List's terms of use forbid any automated means of access. None of
them is asked here. What this engine reads:

  - the system's own series store (the resolver the site and the plumbing gauges use), which holds these series as
    FRED serves them: the price index's rent, owners' equivalent rent and shelter (Bureau of Labor Statistics); rental
    vacancy and months' supply (Census Bureau); Realtor.com's listing counts, price cuts, days on the market and
    asking price; Zillow's home value index; the housing agency's and Case-Shiller's price indexes; Freddie Mac's
    mortgage rate. Realtor.com and Zillow ask for credit, and Realtor.com for a link to its data library: the
    reading carries both and the page shows them.
  - the Bureau of Labor Statistics' research workbook of new-tenant and all-tenant rent indexes (public domain), asked
    as itself, once a run. The bureau paused these in April 2026; they are kept as history and marked stale.

Kept: data/rents-housing.json (the reading); data/warm/rents-housing/ (the research indexes as read, the workbook as
published, the state). No score, no advice.
"""
try:  # the site's sign-in door (aws/shared/jh_pass): our own addresses are told who is asking
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001 - never blocks the engine
    pass
from datetime import datetime, timezone
import gzip
import hashlib
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request

import rent_workbook as W
import rents_housing as R

ENGINE = "justhodl-rents-housing"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
RESOLVER = os.environ.get("JH_RESOLVER", "https://justhodl-data-proxy.raafouis.workers.dev")
ROOT = "data/warm/rents-housing/"
RESEARCH = ROOT + "bls-research.json.gz"
STATE = ROOT + "_state.json.gz"
ORIGINAL = ROOT + "original/r-cpi-ntr-and-r-cpi-atr.%s.xlsx"        # first 16 of the sha256; the bureau's own file, public domain
DOCUMENT = "data/rents-housing.json"
WORKBOOK = "https://www.bls.gov/cpi/research-series/r-cpi-ntr-and-r-cpi-atr.xlsx"
CLIENT = "JustHodl-research/1.0 (+https://justhodl.ai)"
STORE_CLIENT = "JustHodl-RentsHousing/1.0"
MAX_BYTES = 3 * 1024 * 1024
SHRINK = 0.9                    # a series answered with under nine tenths of the observations held before is not taken


def ask(url, timeout=40):
    """The bureau's workbook, asked as itself."""
    if url != WORKBOOK:
        raise ValueError("not the bureau's workbook")
    req = urllib.request.Request(url, headers={"User-Agent": CLIENT, "Accept": "*/*"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read(MAX_BYTES + 1)
    if len(raw) > MAX_BYTES:
        raise ValueError("the workbook is larger than expected")
    return raw


def serve(sid, timeout=60, tries=3, sleep=time.sleep):
    """[[date, value], ...] of a series as the system's own store serves it, oldest first."""
    url = RESOLVER + "/series?id=" + urllib.parse.quote("fred:" + sid)
    last = None
    for attempt in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": STORE_CLIENT}), timeout=timeout) as resp:
                doc = json.loads(resp.read())
            return rows_of(doc)
        except Exception as e:  # noqa: BLE001 - asked again, then reported by the caller
            last = e
            sleep(1.5 * (attempt + 1))
    raise last


def rows_of(doc):
    """The store's answer as [[date, value], ...]: it serves observations as pairs, or as bars with a time and a close."""
    rows = []
    for row in (doc.get("obs") or doc.get("bars") or []) if isinstance(doc, dict) else []:
        d, v = (row[0], row[1]) if isinstance(row, (list, tuple)) and len(row) >= 2 else (
            (row.get("time") or row.get("date"), row.get("close", row.get("value"))) if isinstance(row, dict) else (None, None))
        try:
            v = float(v)
        except (TypeError, ValueError):
            continue
        if d and v == v:
            rows.append([str(d)[:10], v])
    rows.sort(key=lambda r: r[0])
    return rows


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
    return gzip.compress(json.dumps(doc, separators=(",", ":"), ensure_ascii=False).encode("utf-8"), 9, mtime=0)


def run(s3, serve=serve, fetch=ask, now=None, dry=False, log=print, pause=0.15, sleep=time.sleep):
    """One run. `serve(id)` reads a series from the store; `fetch(url)` asks the bureau. Returns the summary."""
    now = now or datetime.now(timezone.utc)
    stamp = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    state = get_json(s3, STATE) or {}
    counts, problems, series = dict(state.get("counts") or {}), [], {}
    for key, (sid, _freq, _publisher, fewest) in R.SERIES.items():
        try:
            rows = serve(sid)
        except Exception as e:  # noqa: BLE001
            problems.append("%s: not read from the store (%s)" % (sid, type(e).__name__))
            continue
        finally:
            sleep(pause)
        if len(rows) < fewest:
            problems.append("%s: only %d observations served" % (sid, len(rows)))
            continue
        if counts.get(sid) and len(rows) < SHRINK * counts[sid]:
            problems.append("%s: %d observations served where %d were held: not taken" % (sid, len(rows), counts[sid]))
            continue
        series[key] = rows
        counts[sid] = len(rows)

    research, workbook, kept = get_json(s3, RESEARCH), state.get("workbook") or {}, None
    try:
        raw = fetch(WORKBOOK)
        parsed = W.parse(raw)
        sha = hashlib.sha256(raw).hexdigest()
        held = (research or {}).get("new_tenant") or []
        if held and len(parsed["new_tenant"]) < len(held):
            raise W.Shape("%d quarters where %d are held" % (len(parsed["new_tenant"]), len(held)))
        if sha != workbook.get("sha256"):
            kept = (ORIGINAL % sha[:16], raw)
            workbook = {"sha256": sha, "bytes": len(raw), "first_seen": stamp, "newest_quarter": parsed["new_tenant"][-1]["quarter"]}
        workbook["checked"] = stamp
        research = {"schema": "bls-rent-research.v1", "read_at": stamp, "source": WORKBOOK, **parsed}
    except Exception as e:  # noqa: BLE001 - the figures held stay; the reading says so
        problems.append("the bureau's research workbook was not read this time (%s%s)" % (type(e).__name__, ": " + str(e)[:120] if isinstance(e, W.Shape) else ""))

    doc = R.build(series, research, now.date(), stamp, problems=problems)
    summary = {"ok": doc["ok"], "engine": ENGINE, "version": R.VERSION, "dry_run": dry, "at": stamp, "series_read": len(series), "series_wanted": len(R.SERIES),
               "problems": problems, "month": doc.get("month"), "research_quarter": ((doc.get("rents") or {}).get("research") or {}).get("quarter"),
               "headline": doc.get("headline"), "why": doc.get("why"), "document_bytes": len(json.dumps(doc, separators=(",", ":"), ensure_ascii=False).encode("utf-8")), "objects_written": 0}
    if dry:
        summary["document"] = doc
        return summary
    written = 0
    if kept:
        s3.put_object(Bucket=BUCKET, Key=kept[0], Body=kept[1], ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", CacheControl="public, max-age=86400")
        written += 1
    if research and research.get("read_at") == stamp:
        s3.put_object(Bucket=BUCKET, Key=RESEARCH, Body=pack(research), ContentType="application/json", ContentEncoding="gzip", CacheControl="public, max-age=3600")
        written += 1
    if doc["ok"]:
        s3.put_object(Bucket=BUCKET, Key=DOCUMENT, Body=json.dumps(doc, separators=(",", ":"), ensure_ascii=False).encode("utf-8"), ContentType="application/json", CacheControl="public, max-age=300")
        written += 1
    # a run that could not read the price index's rent leaves the last good reading where it is
    s3.put_object(Bucket=BUCKET, Key=STATE, Body=pack({"schema": "rents-housing-state.v1", "at": stamp, "ok": doc["ok"], "counts": counts, "workbook": workbook, "problems": problems,
                                                       "month": doc.get("month")}), ContentType="application/json", ContentEncoding="gzip", CacheControl="no-store")
    summary["objects_written"] = written + 1
    return summary


def lambda_handler(event=None, context=None):
    import boto3
    event = event if isinstance(event, dict) else {}
    out = run(boto3.client("s3", region_name="us-east-1"), dry=bool(event.get("dry_run")))
    out.pop("document", None)
    print("[rents-housing] " + json.dumps(out, separators=(",", ":"), ensure_ascii=False))
    return out

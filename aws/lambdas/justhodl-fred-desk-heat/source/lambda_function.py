"""justhodl-fred-desk-heat: heat maps for two FRED desks of the site.

securities-held-outright.html: every security the Fed holds outright (H.4.1), totals, Treasuries by type and every
maturity bucket, weekly since 2002 and further back where the Fed's long record agrees -> data/soma-heat.json.
ice-bofa-indices.html: all 48 ICE BofA bond indexes the desk carries, spreads, yields and total returns by rating,
maturity and region -> data/bofa-heat.json.

Reads only FRED series the warehouse keeps, through the site's resolver. Each document is built and written on its own:
one desk failing never stops the other, and a document is not written when its required series cannot be read.
Event {"desk": "soma" | "bofa" | "all", "dry_run": true} (default all, written).
"""
try:  # the site's sign-in door (aws/shared/jh_pass): our own addresses are told who is asking
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001 - never blocks the engine
    pass
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import os
import time
import urllib.parse
import urllib.request

import fh_common as C
import soma_heat
import bofa_heat

ENGINE = "justhodl-fred-desk-heat"
VERSION = "1.0.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
RESOLVER = os.environ.get("JH_RESOLVER", "https://justhodl-data-proxy.raafouis.workers.dev")
CLIENT = "JustHodl-FredDeskHeat/1.0"
DESKS = {"soma": (soma_heat, "data/soma-heat.json"), "bofa": (bofa_heat, "data/bofa-heat.json")}


def series(sid, timeout=60):
    """[[date, value], ...] of a FRED series as the site's resolver serves it from the warehouse."""
    url = RESOLVER + "/series?id=" + urllib.parse.quote("FRED:" + sid)
    last = None
    for attempt in range(3):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": CLIENT}), timeout=timeout) as resp:
                doc = json.loads(resp.read())
            rows = C.clean(doc.get("obs") or [])
            if not rows:
                raise ValueError("%s: nothing served" % sid)
            return [list(r) for r in rows]
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1.5 * (attempt + 1))
    raise last


def gather(ids, serve=series, workers=6):
    raw, missing = {}, []

    def one(sid):
        try:
            return sid, serve(sid), None
        except Exception as e:  # noqa: BLE001
            return sid, None, "%s (%s)" % (sid, type(e).__name__)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        for sid, rows, err in pool.map(one, ids):
            if rows:
                raw[sid] = rows
            else:
                missing.append(err)
    return raw, missing


def run_desk(s3, key, serve=series, dry=False, now=None, log=print, workers=6):
    mod, out_key = DESKS[key]
    t0 = time.time()
    raw, missing = gather(mod.NEEDED, serve=serve, workers=workers)
    lacking = [k for k in mod.REQUIRED if not raw.get(k)]
    if lacking:
        out = {"desk": key, "ok": False, "written": False, "reason": "required series missing: " + ", ".join(lacking), "inputs_missing": missing}
        log("[fred-desk-heat] " + json.dumps(out, separators=(",", ":")))
        return out, None
    doc = mod.build(raw, (now or datetime.now(timezone.utc)).strftime("%Y-%m-%dT%H:%M:%SZ"))
    doc["engine"], doc["inputs_missing"] = ENGINE, missing
    doc["kept_by"] = "the warehouse (FRED series), through the site's resolver"
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode()
    if not dry:
        s3.put_object(Bucket=BUCKET, Key=out_key, Body=body, ContentType="application/json", CacheControl="public, max-age=300")
    out = {"desk": key, "ok": True, "written": not dry, "key": out_key, "as_of": doc.get("as_of"), "rows": len(doc.get("rows") or []),
           "missing_rows": len(doc.get("missing") or []), "inputs_missing": missing, "bytes": len(body), "seconds": round(time.time() - t0, 1)}
    log("[fred-desk-heat] " + json.dumps(out, separators=(",", ":")))
    return out, doc


def run(s3, desk="all", serve=series, dry=False, now=None, log=print, workers=6):
    keys = list(DESKS) if desk in (None, "", "all") else [desk]
    results = []
    for k in keys:
        if k not in DESKS:
            results.append({"desk": k, "ok": False, "reason": "unknown desk"})
            continue
        try:
            out, _ = run_desk(s3, k, serve=serve, dry=dry, now=now, log=log, workers=workers)
        except Exception as e:  # noqa: BLE001  one desk failing never stops the other
            out = {"desk": k, "ok": False, "written": False, "reason": "%s: %s" % (type(e).__name__, str(e)[:300])}
            log("[fred-desk-heat] " + json.dumps(out, separators=(",", ":")))
        results.append(out)
    return {"engine": ENGINE, "version": VERSION, "dry_run": bool(dry), "ok": all(r.get("ok") for r in results), "desks": results}


def lambda_handler(event, context):
    import boto3
    event = event if isinstance(event, dict) else {}
    return run(boto3.client("s3"), desk=event.get("desk") or "all", dry=bool(event.get("dry_run")))

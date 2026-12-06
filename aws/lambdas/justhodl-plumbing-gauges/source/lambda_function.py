"""justhodl-plumbing-gauges: thirteen plumbing gauges the fleet did not watch, each read against its own record.

Reads the warehouse only - the two documents justhodl-plumbing-sources keeps (reserve demand elasticity, daylight
overdrafts), the OFR hedge-fund-monitor series justhodl-ofr-stfm keeps, and the Treasury par yields the site's own
resolver serves - and writes data/plumbing-gauges.json. No provider is asked. A gauge whose input is missing is left
out and named; the document is not written with fewer than six gauges. {"dry_run": true} builds and writes nothing.
"""
from datetime import datetime, timezone
import gzip
import json
import os
import time
import urllib.parse
import urllib.request

import gauge_math as G
import gauges as B

ENGINE = "justhodl-plumbing-gauges"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
OUT = "data/plumbing-gauges.json"
RDE_KEY = "data/warm/plumbing-sources/reserve-demand-elasticity.json"
DLOD_KEY = "data/warm/plumbing-sources/daylight-overdrafts.json"
OFR_SERIES = "data/warm/ofr-hfm/series/%s.json.gz"
RESOLVER = os.environ.get("JH_RESOLVER", "https://justhodl-data-proxy.raafouis.workers.dev")
CLIENT = "JustHodl-PlumbingGauges/1.0"
MNEMONICS = (["TFF-LF_TREAS_SHORT_POS10YREQV"] + ["TFF-LF_%s_SHORT_POS10YREQV" % p for p in B.BASIS_PARTS]
             + ["FPF-ALLQHF_GAV_SUM", "FPF-ALLQHF_NAV_SUM", "FPF-BORROW_REPO_SUM", "FPF-ALLQHF_FINANCINGLIQUIDTYLE1_PERCENT", "FPF-STRATEGY_RV_LEVERAGERATIO_GAVWMEAN",
                "FPF-BORROW_REPO_GAVN10_PERCENT", "SCOOS-NET_HF_CREDITTERMS", "SCOOS-NET_HF_LEVERAGEUSE"])


def read_bucket(s3, key):
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def yields(sid, timeout=60):
    """[[date, value], ...] of a Treasury par yield as the site's resolver serves it from the warehouse."""
    url = RESOLVER + "/series?id=" + urllib.parse.quote("fred:" + sid)
    last = None
    for attempt in range(3):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": CLIENT}), timeout=timeout) as resp:
                doc = json.loads(resp.read())
            rows = []
            for row in doc.get("obs") or doc.get("bars") or []:
                d, v = (row[0], row[1]) if isinstance(row, list) else (row.get("time") or row.get("date"), row.get("close", row.get("value")))
                try:
                    v = float(v)
                except (TypeError, ValueError):
                    continue
                if d and v == v:
                    rows.append([str(d)[:10], v])
            if len(rows) < 1000:
                raise ValueError("%s: only %d observations served" % (sid, len(rows)))
            return rows
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1.5 * (attempt + 1))
    raise last


def gather(s3, serve=yields, log=print, pause=0.2):
    """Everything the gauges read, and what could not be read."""
    inputs, missing = {"ofr": {}}, []
    for name, key in (("rde", RDE_KEY), ("dlod", DLOD_KEY)):
        try:
            inputs[name] = read_bucket(s3, key)
        except Exception as e:  # noqa: BLE001
            missing.append("%s (%s)" % (key, type(e).__name__))
    for m in MNEMONICS:
        try:
            doc = read_bucket(s3, OFR_SERIES % m)
            inputs["ofr"][m] = doc.get(m) if isinstance(doc.get(m), dict) else (doc.get("payload") or {}).get(m) or doc
        except Exception as e:  # noqa: BLE001
            missing.append("%s (%s)" % (m, type(e).__name__))
    cmt = {}
    for sid, _ in G.MATURITIES:
        try:
            cmt[sid] = serve(sid)
        except Exception as e:  # noqa: BLE001
            missing.append("%s (%s)" % (sid, type(e).__name__))
        time.sleep(pause)
    if len(cmt) >= G.FIT_NEED:
        inputs["curve"] = G.curve_errors(cmt)
    return inputs, missing


def run(s3, serve=yields, dry=False, log=print, pause=0.2):
    generated = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    inputs, missing = gather(s3, serve=serve, log=log, pause=pause)
    doc = B.build(inputs, generated)
    doc.update(engine=ENGINE, version=VERSION, inputs_missing=missing,
               kept_by={"reserve demand elasticity and daylight overdrafts": "justhodl-plumbing-sources", "hedge fund monitor series": "justhodl-ofr-stfm",
                        "Treasury par yields": "the warehouse, through the site's resolver"})
    body = json.dumps(doc, separators=(",", ":")).encode()
    if not dry:
        s3.put_object(Bucket=BUCKET, Key=OUT, Body=body, ContentType="application/json", CacheControl="public, max-age=300")
    out = dict(B.summary(doc), ok=True, engine=ENGINE, version=VERSION, dry_run=bool(dry), bytes=len(body), inputs_missing=missing)
    log("[plumbing-gauges] " + json.dumps(out, separators=(",", ":")))
    return out, doc


def lambda_handler(event, context):
    import boto3
    event = event if isinstance(event, dict) else {}
    out, _ = run(boto3.client("s3"), dry=bool(event.get("dry_run")))
    return out

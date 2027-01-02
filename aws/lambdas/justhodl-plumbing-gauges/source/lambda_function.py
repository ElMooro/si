"""justhodl-plumbing-gauges: twenty-three plumbing gauges the fleet did not watch, each read against its own record.

Reads the warehouse only - the two documents justhodl-plumbing-sources keeps (reserve demand elasticity, daylight
overdrafts), the OFR hedge-fund-monitor series justhodl-ofr-stfm keeps, the repo board's histories (the overnight repo
rate over the Fed's target, Italy's yield over Germany's), the two official ten-year yield files, the CISS engine's
dollar-shortage document, and the series the site's own resolver serves (Treasury par yields, the Fed's exchange rates,
bill rate and target, ICE BofA yields to worst) - and writes data/plumbing-gauges.json. No provider is asked. A gauge
whose input is missing is left out and named; the document is not written with fewer than six gauges.
{"dry_run": true} builds and writes nothing.
"""
try:  # the site's sign-in door (aws/shared/jh_pass): our own addresses are told who is asking
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001 - never blocks the engine
    pass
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
VERSION = "1.1.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
OUT = "data/plumbing-gauges.json"
RDE_KEY = "data/warm/plumbing-sources/reserve-demand-elasticity.json"
DLOD_KEY = "data/warm/plumbing-sources/daylight-overdrafts.json"
OFR_SERIES = "data/warm/ofr-hfm/series/%s.json.gz"
RESOLVER = os.environ.get("JH_RESOLVER", "https://justhodl-data-proxy.raafouis.workers.dev")
CLIENT = "JustHodl-PlumbingGauges/1.1"
REPO_HISTORY = "data/repo-history/%s.json"
OFFICIAL_YIELD = "data/warm/official-yields/%s.json"
DOLLAR_SHORTAGE = "data/ciss-dollar-shortage.json"
TARGETS = ("DFEDTAR", "DFEDTARU", "DFEDTARL")
MNEMONICS = (["TFF-LF_TREAS_SHORT_POS10YREQV"] + ["TFF-LF_%s_SHORT_POS10YREQV" % p for p in B.BASIS_PARTS]
             + ["FPF-ALLQHF_GAV_SUM", "FPF-ALLQHF_NAV_SUM", "FPF-BORROW_REPO_SUM", "FPF-ALLQHF_FINANCINGLIQUIDTYLE1_PERCENT", "FPF-STRATEGY_RV_LEVERAGERATIO_GAVWMEAN",
                "FPF-BORROW_REPO_GAVN10_PERCENT", "SCOOS-NET_HF_CREDITTERMS", "SCOOS-NET_HF_LEVERAGEUSE"])


def read_bucket(s3, key):
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def yields(sid, timeout=60):
    """[[date, value], ...] of a FRED series as the site's resolver serves it from the warehouse."""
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

    served = {}
    for sid in B.FX_LEGS + tuple(y[1] for y in B.YIELDS) + ("DTB4WK",) + TARGETS:
        try:
            served[sid] = serve(sid)
        except Exception as e:  # noqa: BLE001
            missing.append("%s (%s)" % (sid, type(e).__name__))
        time.sleep(pause)
    inputs["fx"] = {sid: served[sid] for sid in B.FX_LEGS if sid in served}
    inputs["ytw"] = {y[1]: served[y[1]] for y in B.YIELDS if y[1] in served}
    if "DTB4WK" in served and all(t in served for t in TARGETS):
        inputs["bill4w"] = G.over_target(served["DTB4WK"], G.policy_target(served["DFEDTAR"], served["DFEDTARU"], served["DFEDTARL"]))

    def history(name):
        doc = read_bucket(s3, REPO_HISTORY % name)
        return [(str(d)[:10], float(v)) for d, v in zip(doc.get("dates") or [], doc.get("values") or []) if v is not None]

    def official(name):
        doc = read_bucket(s3, OFFICIAL_YIELD % name)
        return [(str(o["date"])[:10], float(o["value"])) for o in doc.get("observations") or [] if o.get("value") is not None]

    try:
        inputs["repo_target"] = history("D_REPO_TARGET")
    except Exception as e:  # noqa: BLE001
        missing.append("D_REPO_TARGET (%s)" % type(e).__name__)
    try:
        banked = history("D_BTP_BUND_D")
        try:
            italy, germany = official("it-10y-tv"), official("de-10y-bbk")
        except Exception as e:  # noqa: BLE001
            italy, germany = [], []
            missing.append("official ten-year yields (%s)" % type(e).__name__)
        rows, note = G.splice_spread(banked, italy, germany)
        inputs["btp"] = rows
        inputs["btp_note"] = ("The repo board's banked daily spread to %s%s." % (note["banked_to"], (
            "; from then on Italy's ten-year yield less the Bundesbank's Bund yield, the two official files the bond war room keeps "
            "(where the two overlap they differ by %s bp at the median over %d days)" % (note["overlap_gap"], note["overlap_days"])) if note["joined"] else
            "; the official yields could not be joined to it, so it ends there"))
    except Exception as e:  # noqa: BLE001
        missing.append("D_BTP_BUND_D (%s)" % type(e).__name__)
    try:
        series = ((read_bucket(s3, DOLLAR_SHORTAGE).get("series") or {}).get("AUX_FX_EA")) or {}
        inputs["fx_claims"] = [(str(d)[:10], float(v)) for d, v in zip(series.get("d") or [], series.get("v") or []) if v is not None]
    except Exception as e:  # noqa: BLE001
        missing.append("AUX_FX_EA (%s)" % type(e).__name__)
    return inputs, missing


def run(s3, serve=yields, dry=False, log=print, pause=0.2):
    generated = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    inputs, missing = gather(s3, serve=serve, log=log, pause=pause)
    doc = B.build(inputs, generated)
    doc.update(engine=ENGINE, version=VERSION, inputs_missing=missing,
               kept_by={"reserve demand elasticity and daylight overdrafts": "justhodl-plumbing-sources", "hedge fund monitor series": "justhodl-ofr-stfm",
                        "Treasury par yields, exchange rates, bill rate, the Fed's target, ICE BofA yields": "the warehouse, through the site's resolver",
                        "overnight repo rate over the target and the banked BTP-Bund history": "justhodl-repo (the repo board)",
                        "official ten-year yields of Italy and Germany": "justhodl-bond-warroom", "Eurosystem foreign-currency claims": "justhodl-ciss-stress"})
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

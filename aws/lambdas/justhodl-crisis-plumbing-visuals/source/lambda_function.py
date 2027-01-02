"""justhodl-crisis-plumbing-visuals - charts, heat map and a plain-words read for the Crisis Plumbing Research page.

Khalid, 2026-12-16: "I think this engine needs your attention and you need to add visuals to help digest the data
easier".

Reads the Crisis Plumbing Research packet (data/crisis-plumbing.json, written by justhodl-crisis-plumbing), each
measure's verified history shard from that packet, the same series from the site's warehouse resolver for the years
the packet does not keep (ICE BofA spreads since 1996, daily rates before 2011), US recession months (FRED USREC) and
the plumbing gauges' headline (data/plumbing-gauges.json). Writes data/crisis-plumbing-visuals.json: month-by-month
series since 1996 with year-over-year change, the page's exact-date spreads since they exist, a stress rank for every
measure with a clear stress direction, a heat map and a plain-words read. Free sources already in the system only; no
paid provider and no AI. Nothing is filled in or carried forward."""
try:  # the site's sign-in door (aws/shared/jh_pass): our own addresses are told who is asking
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001 - never blocks the engine
    pass
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gzip
import json
import os
import time
import urllib.parse
import urllib.request

import boto3
from botocore.config import Config

import cpv_build as B

ENGINE = "justhodl-crisis-plumbing-visuals"
VERSION = "1.0.0"
S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
PACKET = "data/crisis-plumbing.json"
GAUGES = "data/plumbing-gauges.json"
DOCUMENT = "data/crisis-plumbing-visuals.json"
RESOLVER = os.environ.get("JH_RESOLVER", "https://justhodl-data-proxy.raafouis.workers.dev")
OFR_CSV = "https://www.financialresearch.gov/financial-stress-index/data/fsi.csv"
CLIENT = "justhodl-crisis-plumbing-visuals/1.0"
EXTRA = ["IOER", "USREC"]

_S3 = None


def s3():
    global _S3
    if _S3 is None:
        _S3 = boto3.client("s3", config=Config(retries={"max_attempts": 4, "mode": "standard"}, max_pool_connections=24))
    return _S3


def get_json(key):
    body = s3().get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()
    if body[:2] == b"\x1f\x8b":
        body = gzip.decompress(body)
    return json.loads(body)


def http(url, timeout=60):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": CLIENT}), timeout=timeout) as resp:
        return resp.read()


def warehouse(sid):
    """[[date, value]] of a FRED series as the site's resolver serves it from the warehouse."""
    url = RESOLVER + "/series?id=" + urllib.parse.quote("fred:" + sid)
    last = None
    for attempt in range(3):
        try:
            doc = json.loads(http(url))
            rows = []
            for row in doc.get("obs") or doc.get("bars") or []:
                d, v = (row[0], row[1]) if isinstance(row, list) else (row.get("time") or row.get("date"), row.get("close", row.get("value")))
                rows.append([d, v])
            return B.clean(rows)
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1.5 * (attempt + 1))
    raise last


def shard(row):
    """The packet's own hash-named history shard for one measure, as [[date, value]]."""
    h = (row or {}).get("history") or {}
    key = h.get("key")
    if not key:
        return []
    doc = get_json(key)
    cols = doc.get("columns") or ["date", "value_decimal"]
    i_d, i_v = cols.index("date"), cols.index("value_decimal")
    return B.clean([[x[i_d], x[i_v]] for x in doc.get("rows") or [] if x[i_v] is not None])


def ofr_csv():
    """OFR Financial Stress Index columns from the OFR's free daily CSV (fallback when the packet shard is missing)."""
    txt = http(OFR_CSV).decode("utf-8", "ignore")
    lines = [l for l in txt.splitlines() if l.strip()]
    head = [h.strip().lower().replace(" ", "_") for h in lines[0].split(",")]
    out = {("ofr_fsi:" + h): [] for h in head[1:]}
    for ln in lines[1:]:
        c = [x.strip() for x in ln.split(",")]
        d = c[0]
        if "/" in d:
            mo, dy, yr = d.split("/")
            d = "%04d-%02d-%02d" % (int(yr), int(mo), int(dy))
        for i, h in enumerate(head[1:], start=1):
            if i < len(c) and c[i] not in ("", "NA", "."):
                out["ofr_fsi:" + h].append([d, c[i]])
    return {k: B.clean(v) for k, v in out.items()}


def lambda_handler(event=None, context=None):
    t0 = time.time()
    packet = get_json(PACKET)
    rows = packet.get("measurements") or {}
    ids = [sid for sid in B.MEASURES if not sid.startswith("ofr_fsi:")] + EXTRA
    deep, fresh, errors = {}, {}, {}

    def pull(sid):
        try:
            return sid, warehouse(sid), None
        except Exception as e:  # noqa: BLE001
            return sid, [], str(e)[:120]

    def pull_shard(sid):
        try:
            return sid, shard(rows.get(sid)), None
        except Exception as e:  # noqa: BLE001
            return sid, [], str(e)[:120]

    with ThreadPoolExecutor(max_workers=8) as pool:
        for sid, got, err in pool.map(pull, ids):
            deep[sid] = got
            if err:
                errors["warehouse:" + sid] = err
        for sid, got, err in pool.map(pull_shard, [s for s in B.MEASURES if s in rows]):
            fresh[sid] = got
            if err:
                errors["shard:" + sid] = err
    if any(s.startswith("ofr_fsi:") and not fresh.get(s) for s in B.MEASURES):
        try:
            for k, v in ofr_csv().items():
                if k in B.MEASURES and not fresh.get(k):
                    fresh[k] = v
        except Exception as e:  # noqa: BLE001
            errors["ofr_csv"] = str(e)[:120]
    histories, sources = {}, {}
    for sid in list(B.MEASURES) + ["IOER"]:
        d, f = deep.get(sid) or [], fresh.get(sid) or []
        merged = B.merge(d, f)
        if merged:
            histories[sid] = merged
        sources[sid] = {"warehouse": len(d), "warehouse_first": d[0][0] if d else None,
                        "packet": len(f), "packet_first": f[0][0] if f else None,
                        "last": merged[-1][0] if merged else None}
    try:
        gauges = get_json(GAUGES)
    except Exception as e:  # noqa: BLE001
        gauges, errors["gauges"] = None, str(e)[:120]
    now = datetime.now(timezone.utc)
    doc = B.build(packet, histories, gauges, deep.get("USREC") or [], now.isoformat(timespec="seconds"),
                  now.date().isoformat())
    doc["version"] = VERSION
    doc["sources"] = sources
    doc["errors"] = errors
    doc["seconds"] = round(time.time() - t0, 1)
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode("utf-8")
    s3().put_object(Bucket=S3_BUCKET, Key=DOCUMENT, Body=body, ContentType="application/json", CacheControl="max-age=600")
    out = {"ok": True, "bytes": len(body), "ranked": doc["read"]["ranked"], "state": doc["read"]["state"],
           "errors": len(errors), "seconds": doc["seconds"]}
    print(json.dumps(out))
    return out

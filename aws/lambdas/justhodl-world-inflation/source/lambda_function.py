"""justhodl-world-inflation - every country's consumer price inflation beside its central bank's rate, the way Bloomberg's world inflation
monitor shows it: inflation now, 3 months and a year ago, how it ranks in its own history since 1996, the policy rate, the real policy rate
(rate less inflation), the currency against the dollar, the world year by year since 1960, and a test of whether high real rates came before
stronger currencies.

Khalid, 2026-12-31 02:55 UTC: "Keep adding all the bloomberg tools to my system . The ones missing from my system". Sources: the BIS bulk
files for consumer prices (WS_LONG_CPI), central bank policy rates (WS_CBPOL) and US dollar exchange rates (WS_XRU). BIS terms of permitted
use of statistics: use is unrestricted provided the BIS is cited as the source and the use is not misleading. Daily; writes only on change.
"""
from __future__ import annotations

from datetime import datetime, timezone
import gzip
import hashlib
import io
import json
import math
import os
import time
import urllib.request
import zipfile

import wc_build as B

ENGINE = "justhodl-world-inflation"
VERSION = "1.0.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/world-inflation.json"
STATE = "data/world-inflation/_state.json"
BULK = "https://data.bis.org/static/bulk/%s_csv_flat.zip"
UA = "Mozilla/5.0 (JustHodl world inflation)"
CREDIT = "Source: Bank for International Settlements (BIS), consumer prices, central bank policy rates and US dollar exchange rates statistics (data.bis.org). Arranged and tested by JustHodl."
SOURCE = [{"name": "BIS consumer prices (WS_LONG_CPI)", "url": "https://data.bis.org/topics/CPI"},
          {"name": "BIS central bank policy rates (WS_CBPOL)", "url": "https://data.bis.org/topics/CBPOL"},
          {"name": "BIS US dollar exchange rates (WS_XRU)", "url": "https://data.bis.org/topics/XRU"}]


def s3():
    import boto3
    return boto3.client("s3")


def get_json(client, key):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    except Exception:  # noqa: BLE001
        return None


def put_json(client, key, obj, gz=True, max_age=3600):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body, 6)
        extra["ContentEncoding"] = "gzip"
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)
    return len(body)


def fetch(url, tries=3):
    last = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=180) as r:
                return r.read()
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(5 * (k + 1))
    raise last


def flat(flow):
    """the flow's CSV as an open text file, read line by line (the dollar exchange rate file is over 300 MB unzipped)"""
    z = zipfile.ZipFile(io.BytesIO(fetch(BULK % flow)))
    return io.TextIOWrapper(z.open(z.namelist()[0]), encoding="utf-8-sig", errors="replace", newline="")


def policy_rates(text):
    """-> {area: {YYYY-MM: rate at month end}} (monthly where given, else the last daily value of the month); blanks skipped"""
    mon, day = {}, {}
    for r in B.flat_rows(text):
        v = B.num(r.get("OBS_VALUE"))
        if v is None or not math.isfinite(v):
            continue
        f, a, p = B.code(r.get("FREQ")), B.code(r.get("REF_AREA")), (r.get("TIME_PERIOD") or "").strip()
        if f == "M" and len(p) == 7:
            mon.setdefault(a, {})[p] = v
        elif f == "D" and len(p) == 10:
            cur = day.setdefault(a, {}).get(p[:7])
            if cur is None or p >= cur[0]:
                day[a][p[:7]] = (p, v)
    out = {}
    for a in set(mon) | set(day):
        d = {m: pv[1] for m, pv in day.get(a, {}).items()}
        d.update({m: v for m, v in mon.get(a, {}).items() if m not in d})
        out[a] = dict(sorted(d.items()))
    return out


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    client = s3()
    now = datetime.now(timezone.utc)
    cpi, names = B.read_cpi(flat("WS_LONG_CPI"))
    pol = policy_rates(flat("WS_CBPOL"))
    fx = B.read_fx(flat("WS_XRU"))
    log("cpi areas %d, policy %d, fx %d in %.0f s" % (len(cpi), len(pol), len(fx), time.time() - t0))
    if len(cpi) < 40 or "US" not in cpi:
        raise RuntimeError("too few consumer price series: %d" % len(cpi))
    doc = B.build(cpi, names, pol, fx, now.date())
    stamp = hashlib.sha256(json.dumps([doc["newest"], [(r["a"], r["m"], r["cpi"], r["rate"], r["fx_m"]) for r in doc["rows"]], VERSION]).encode()).hexdigest()[:16]
    old = get_json(client, STATE) or {}
    if old.get("stamp") == stamp and not event.get("force"):
        log("nothing new")
        return {"ok": True, "unchanged": True}
    generated = now.isoformat(timespec="seconds")
    doc.update({"engine": ENGINE, "version": VERSION, "generated_at": generated, "source": SOURCE, "credit": CREDIT,
                "note": "Inflation is the consumer price change on a year as the BIS publishes it. The real policy rate is the central bank's rate at the month's end less that inflation. Currencies are against the US dollar at month ends (positive means the currency rose); euro members show the euro."})
    if event.get("dry"):
        return {"dry": True, "read": doc["read"], "counts": doc["counts"], "test": doc["test"], "newest": doc["newest"]}
    size = put_json(client, DOC, doc, max_age=1800)
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "stamp": stamp, "doc_bytes": size, "newest": doc["newest"], "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False, max_age=300)
    log("wrote %d bytes; %s" % (size, doc["read"]))
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)

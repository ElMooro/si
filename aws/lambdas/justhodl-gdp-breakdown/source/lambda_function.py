"""justhodl-gdp-breakdown - what drove US growth each quarter, the way Bloomberg breaks down each GDP release: the BEA's contributions to the
percent change in real GDP from consumer spending, investment, inventories, trade and government (and their parts), core demand, GDP against
GDI, the Atlanta Fed's nowcast, every year since 1930, and a test of whether core demand said more about the next quarter than GDP itself.

Khalid, 2026-12-30 14:41 UTC: "Keep adding whatever data and tools my system is missing from bloomberg". Source: BEA national accounts and the
Atlanta Fed's GDPNow through FRED (public domain; FRED key already in the system). Writes data/gdp-breakdown.json on change. Daily, seconds.
"""
from __future__ import annotations

from datetime import datetime, timezone
import gzip
import hashlib
import json
import os
import time
import urllib.parse
import urllib.request

import gd_build as B

ENGINE = "justhodl-gdp-breakdown"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/gdp-breakdown.json"
STATE = "data/gdp-breakdown/_state.json"
FRED = "https://api.stlouisfed.org/fred/series/observations?"
UA = "Mozilla/5.0 (JustHodl GDP breakdown)"
SOURCE = [{"name": "U.S. Bureau of Economic Analysis, National Income and Product Accounts table 1.1.2 (contributions to percent change in real GDP) and table 1.1.1, through FRED", "url": "https://www.bea.gov/data/gdp/gross-domestic-product"},
          {"name": "Federal Reserve Bank of Atlanta, GDPNow, through FRED", "url": "https://www.atlantafed.org/cqer/research/gdpnow"}]


def secret(names, params):
    try:
        from managed_secret import managed_secret
        return managed_secret(names, params) or ""
    except Exception:  # noqa: BLE001
        return ""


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


def fred(sid, key, tries=3):
    last = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(FRED + urllib.parse.urlencode({"series_id": sid, "api_key": key, "file_type": "json"}), headers={"User-Agent": UA}), timeout=90) as r:
                d = json.loads(r.read())
            out = {}
            for o in d.get("observations") or []:
                try:
                    out[o["date"]] = float(o["value"])
                except (TypeError, ValueError, KeyError):
                    continue
            return out
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(3 * (k + 1))
    raise last


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    client = s3()
    now = datetime.now(timezone.utc)
    key = secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    ids = [c for c, _n, _l in B.PARTS] + [c for c, _n in B.GROWTH] + [B.YOY, B.ANNUAL, B.NOW]
    series = {}
    for sid in ids:
        try:
            series[sid] = fred(sid, key)
        except Exception as e:  # noqa: BLE001
            log("FRED %s: %s" % (sid, str(e)[:100]))
    if not series.get("A191RL1Q225SBEA") or sum(1 for c, _n, _l in B.PARTS if series.get(c)) < 15:
        raise RuntimeError("too few GDP series")
    doc = B.build(series, now.date())
    stamp = hashlib.sha256(json.dumps([doc["newest"], doc["gdp"], (doc["now"] or [[None]])[-1], [r["v"] for r in doc["rows"]], VERSION]).encode()).hexdigest()[:16]
    old = get_json(client, STATE) or {}
    if old.get("stamp") == stamp and not event.get("force"):
        log("nothing new")
        return {"ok": True, "unchanged": True}
    generated = now.isoformat(timespec="seconds")
    doc.update({"engine": ENGINE, "version": VERSION, "generated_at": generated, "source": SOURCE,
                "note": "Contributions are the BEA's: percentage points of the quarter's annual-rate growth in real GDP that each part added or took away. They add up to GDP growth, give or take rounding. Imports count against GDP because they are already in spending."})
    if event.get("dry"):
        return {"dry": True, "read": doc["read"], "test": doc["test"], "newest": doc["newest"]}
    size = put_json(client, DOC, doc, max_age=1800)
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "stamp": stamp, "doc_bytes": size, "newest": doc["newest"], "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False, max_age=300)
    log("wrote %d bytes; %s" % (size, doc["read"]))
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)

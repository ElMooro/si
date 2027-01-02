"""justhodl-fx-intervention - every yen intervention by Japan since April 1991 (Bloomberg tracks these, JustHodl now too).

Khalid, 2026-12-30 14:41 UTC: "Keep adding whatever data and tools my system is missing from bloomberg". Sources:
  Japan Ministry of Finance, Foreign Exchange Intervention Operations (CSV, every day since April 1991, amounts in 100 million yen),
  published under the Public Data License 1.0 (PDL 1.0, compatible with CC BY 4.0): JustHodl cites it and says it processed it
  dollar-yen daily (DEXJPUS, the Fed's noon buying rate) through FRED
Writes data/fx-intervention.json only when the MOF file or the rate changed. Daily, a few seconds.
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

import fi_build as B

ENGINE = "justhodl-fx-intervention"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/fx-intervention.json"
STATE = "data/fx-intervention/_state.json"
MOF = "https://www.mof.go.jp/english/policy/international_policy/reference/feio/foreign_exchange_intervention_operations.csv"
FRED = "https://api.stlouisfed.org/fred/series/observations?"
UA = "Mozilla/5.0 (JustHodl intervention book)"
CREDIT = ("Source: Ministry of Finance Japan website, Foreign Exchange Intervention Operations (https://www.mof.go.jp/english/policy/international_policy/reference/feio/index.html), "
          "Public Data License 1.0. Processed by JustHodl: grouped into episodes and set against the dollar-yen rate.")
SOURCE = [{"name": "Ministry of Finance Japan, Foreign Exchange Intervention Operations (Public Data License 1.0)", "url": "https://www.mof.go.jp/english/policy/international_policy/reference/feio/index.html", "credit": CREDIT},
          {"name": "Dollar-yen noon buying rate in New York (DEXJPUS) through FRED", "url": "https://fred.stlouisfed.org/series/DEXJPUS"}]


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


def fetch(url, tries=3):
    last = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=60) as r:
                return r.read()
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(3 * (k + 1))
    raise last


def rates(key, log):
    d = json.loads(fetch(FRED + urllib.parse.urlencode({"series_id": "DEXJPUS", "api_key": key, "file_type": "json", "observation_start": "1985-01-01"})))
    out = {}
    for o in d.get("observations") or []:
        try:
            out[o["date"]] = float(o["value"])
        except (TypeError, ValueError, KeyError):
            continue
    log("dollar-yen %d days, %s to %s" % (len(out), min(out) if out else None, max(out) if out else None))
    return out


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    client = s3()
    now = datetime.now(timezone.utc)
    raw = fetch(MOF)
    text = raw.decode("cp932", "replace")
    days = B.parse(text)
    if len(days) < 300 or days[0]["d"] > "1991-06-01":
        raise RuntimeError("intervention file not read as expected: %d days from %s" % (len(days), days[0]["d"] if days else None))
    key = secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    rt = rates(key, log)
    stamp = hashlib.sha256(raw + max(rt).encode()).hexdigest()[:16]
    old = get_json(client, STATE) or {}
    if old.get("stamp") == stamp and old.get("version") == VERSION and not event.get("force"):
        log("nothing new (file and rate unchanged)")
        return {"ok": True, "unchanged": True}
    doc = B.build(days, rt, now.date())
    generated = now.isoformat(timespec="seconds")
    doc.update({"engine": ENGINE, "version": VERSION, "generated_at": generated, "source": SOURCE, "credit": CREDIT,
                "note": "Amounts are what the Ministry of Finance reports for each day, in billions of yen. Interventions in the same direction within 30 days of each other are one episode. The rate is the Fed's noon buying rate in New York; moves are measured from the day before an episode began."})
    if event.get("dry"):
        return {"dry": True, "read": doc["read"], "test": doc["test"]}
    size = put_json(client, DOC, doc, max_age=1800)
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "stamp": stamp, "doc_bytes": size, "days": len(days), "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False, max_age=300)
    log("wrote %d bytes; %s" % (size, doc["read"]))
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)

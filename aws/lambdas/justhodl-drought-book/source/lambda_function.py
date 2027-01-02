"""justhodl-drought-book - US drought by state and farm belt (the drought part of Bloomberg WETR for JustHodl).

Khalid, 2026-12-30 14:41 UTC: "Keep adding whatever data and tools my system is missing from bloomberg". Free source only:
  US Drought Monitor data services (NDMC, USDA, NOAA, NASA; its Permission page authorizes third-party use, commercial or not,
  with the credit line in ATTRIBUTION): weekly share of the lower 48 and of each
  state in each drought level since January 2000, and the official Drought Severity and Coverage Index
  IMF commodity prices through FRED (corn, soybeans, wheat, beef) for the crop link
States are read whole once into a private bank (drought-book-bank/v1/states.json.gz); each day re-reads the last ten weeks.
The map comes out on Thursdays, so most days nothing changes and nothing is written. Writes data/drought-book.json.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import gzip
import json
import os
import time
import urllib.parse
import urllib.request

import dr_build as B

ENGINE = "justhodl-drought-book"
VERSION = "1.0.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/drought-book.json"
STATE = "data/drought-book/_state.json"
BANK = "drought-book-bank/v1/states.json.gz"
API = "https://usdmdataservices.unl.edu/api/"
FRED = "https://api.stlouisfed.org/fred/series/observations?"
FIRST = date(2000, 1, 1)
UA = "Mozilla/5.0 (JustHodl drought book)"
ATTRIBUTION = ("The U.S. Drought Monitor is jointly produced by the National Drought Mitigation Center at the University of Nebraska-Lincoln, "
               "the U.S. Department of Agriculture, the National Oceanic and Atmospheric Administration and NASA. Data courtesy of NDMC, via https://droughtmonitor.unl.edu.")
SOURCE = [{"name": "U.S. Drought Monitor (NDMC at the University of Nebraska-Lincoln, USDA, NOAA, NASA): authorized for third-party use with credit", "url": "https://droughtmonitor.unl.edu/", "credit": ATTRIBUTION},
          {"name": "IMF primary commodity prices through FRED (corn, soybeans, wheat, beef)", "url": "https://fred.stlouisfed.org/"}]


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
    except Exception:  # noqa: BLE001
        return None
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    try:
        return json.loads(raw)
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


def fetch(url, timeout=90, tries=3):
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read().decode("utf-8", "replace"))
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(3 * (k + 1))
    raise last


def us_date(d):
    return "%d/%d/%d" % (d.month, d.day, d.year)


def read_area(kind, aoi, start, end):
    url = API + "%s/GetDroughtSeverityStatisticsByAreaPercent?aoi=%s&startdate=%s&enddate=%s&statisticsType=1" % (kind, aoi, us_date(start), us_date(end))
    return B.rows_to_weeks(fetch(url))


def read_dsci(start, end):
    try:
        rows = fetch(API + "USStatistics/GetDSCI?aoi=us&startdate=%s&enddate=%s&statisticsType=1" % (us_date(start), us_date(end)))
    except Exception:  # noqa: BLE001
        return {}
    return {str(r.get("mapDate"))[:10]: r.get("dsci") for r in rows or [] if r.get("name") == "CONUS"}


def fred_monthly(series, key, log):
    if not key:
        return {}
    try:
        with urllib.request.urlopen(urllib.request.Request(FRED + urllib.parse.urlencode(
                {"series_id": series, "api_key": key, "file_type": "json", "observation_start": "1999-01-01"}), headers={"User-Agent": UA}), timeout=60) as r:
            d = json.loads(r.read())
    except Exception as e:  # noqa: BLE001
        log("%s not read (%s)" % (series, type(e).__name__))
        return {}
    out = {}
    for o in d.get("observations") or []:
        try:
            out[o["date"][:7]] = float(o["value"])
        except (TypeError, ValueError, KeyError):
            continue
    return out


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    client = s3()
    now = datetime.now(timezone.utc)
    today = now.date()
    bank = None if event.get("fresh") else get_json(client, BANK)
    whole = not bank or not bank.get("states")
    start = FIRST if whole else today - timedelta(days=70)
    bank = bank or {"national": {}, "states": {}}
    national = B.merge(bank.get("national"), read_area("USStatistics", "us", start, today))

    def one(st):
        fips, abbr, _ = st
        try:
            w = read_area("StateStatistics", str(fips), start, today)
            if not w and fips < 10:                     # the service may want the two-digit form
                w = read_area("StateStatistics", "%02d" % fips, start, today)
            return abbr, w
        except Exception as e:  # noqa: BLE001
            log("%s not read (%s)" % (abbr, type(e).__name__))
            return abbr, {}
    with ThreadPoolExecutor(max_workers=6 if whole else 8) as ex:
        got = dict(ex.map(one, B.STATES))
    states = {a: B.merge((bank.get("states") or {}).get(a), got.get(a)) for _, a, _ in B.STATES}
    missing = [a for a, w in states.items() if not w]
    log("national %d weeks (%s to %s); states read %d, missing %s; whole history: %s" % (
        len(national), min(national) if national else None, max(national) if national else None, sum(1 for v in got.values() if v), missing, whole))
    if len(national) < 52 * 20 or len(missing) > 2:
        raise RuntimeError("drought history too short or states missing: %d weeks, missing %s" % (len(national), missing))
    last = max(national)
    old = get_json(client, STATE) or {}
    if old.get("week") == last and old.get("version") == VERSION and not whole and not event.get("force"):
        log("week %s already written; nothing new" % last)
        return {"ok": True, "unchanged": True, "week": last}
    key = secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    prices = {spec["price"]: fred_monthly(spec["price"], key, log) for spec in B.BELTS.values()}
    dsci_nat = read_dsci(today - timedelta(days=400), today)
    doc = B.build(national, states, dsci_nat, prices, today)
    generated = now.isoformat(timespec="seconds")
    doc.update({"engine": ENGINE, "version": VERSION, "generated_at": generated, "source": SOURCE,
                "note": "Shares are of land area. D1 is moderate drought, D2 severe, D3 extreme, D4 exceptional; D0 is abnormally dry. Each farm belt is its ten biggest producing states, each counted the same. The Drought Monitor began in January 2000."})
    if event.get("dry"):
        return {"dry": True, "read": doc["read"], "tests": {b: t["verdict"] for b, t in doc["tests"].items()}}
    put_json(client, BANK, {"national": national, "states": states, "at": generated}, max_age=60)
    size = put_json(client, DOC, doc, max_age=1800)
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "week": last, "doc_bytes": size, "whole": whole,
             "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False, max_age=300)
    log("wrote %d bytes in %.1f s; %s" % (size, time.time() - t0, doc["read"]))
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)

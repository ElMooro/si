"""justhodl-weather-book - US heating and cooling demand against normal (Bloomberg WETR for JustHodl).

Khalid, 2026-12-30 03:24 UTC: "Keep adding all the features from Bloomberg that my system dont have yet and dont stop until you
add all of them one by one". Free, public-domain sources only:
  NOAA Climate Prediction Center weighted degree days, daily since 1981, lower 48 and nine census divisions:
    heating days weighted by gas-heated homes, heating and cooling days weighted by population; and its 7-day forecast files
  Henry Hub natural gas spot price through FRED (DHHNGSP), for the gas link
Past years are read once into a private bank (weather-book-bank/v1/<kind>/<year>.json); each day re-reads this year, last year
and the forecast. Writes data/weather-book.json. About 20 seconds a day.
"""
from __future__ import annotations

from datetime import datetime, timezone
import gzip
import json
import os
import re
import time
import urllib.parse
import urllib.request

import wx_build as B

ENGINE = "justhodl-weather-book"
VERSION = "1.0.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/weather-book.json"
STATE = "data/weather-book/_state.json"
BANK = "weather-book-bank/v1/%s/%d.json"
BASE = "https://ftp.cpc.ncep.noaa.gov/htdocs/degree_days/weighted/"
FRED = "https://api.stlouisfed.org/fred/series/observations?"
FIRST_YEAR = 1984          # ten years before 1996 for the first normals, a little more for the thirty-year view
UA = "JustHodl-WeatherBook/1.0"
SOURCE = [{"name": "NOAA Climate Prediction Center, weighted heating and cooling degree days and 7-day forecasts (public domain)", "url": "https://www.cpc.ncep.noaa.gov/products/analysis_monitoring/cdus/degree_days/"},
          {"name": "Henry Hub natural gas spot price (EIA) through FRED", "url": "https://fred.stlouisfed.org/series/DHHNGSP"}]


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


def fetch(url, timeout=60, tries=3):
    last = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=timeout) as r:
                return r.read().decode("utf-8", "replace")
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(2 * (k + 1))
    raise last


def year_table(client, kind, year, fresh, log):
    key = BANK % (kind, year)
    if not fresh:
        got = get_json(client, key)
        if got:
            return got
    try:
        t = B.parse(fetch(BASE + "daily_data/%d/%s.txt" % (year, B.SERIES[kind])))
    except Exception as e:  # noqa: BLE001
        log("%s %d not read (%s)" % (kind, year, type(e).__name__))
        return get_json(client, key) or {}
    if t:
        put_json(client, key, t, max_age=60)
    return t


def forecast(log):
    """CPC's 7-day forecast files, read the same way as the daily files; {} when the layout isn't the expected one"""
    out = {}
    root = BASE + "daily_forecasts_7day/"
    files, where = [], root
    for sub in ("latest/", ""):                 # CPC keeps the newest files under latest/ and older ones under the year
        try:
            files = re.findall(r'href="([^"?/]+\.txt)"', fetch(root + sub))
        except Exception as e:  # noqa: BLE001
            log("forecast list %s not read (%s)" % (sub or "/", type(e).__name__))
            continue
        if files:
            where = root + sub
            break
    if not files:
        log("no forecast files found")
        return out
    log("forecast files: %s" % files[:12])
    for kind, name in B.SERIES.items():
        f = next((x for x in files if x.startswith(name)), None) or next((x for x in files if name.split(".")[0] in x and name.split(".")[1] in x), None)
        if not f:
            continue
        try:
            out[kind] = B.parse(fetch(where + f))
        except Exception as e:  # noqa: BLE001
            log("forecast %s not read (%s)" % (kind, type(e).__name__))
    return {k: v for k, v in out.items() if v}


def gas_prices(key, log):
    if not key:
        return {}
    try:
        d = json.loads(fetch(FRED + urllib.parse.urlencode({"series_id": "DHHNGSP", "api_key": key, "file_type": "json", "observation_start": "1997-01-01"})))
    except Exception as e:  # noqa: BLE001
        log("gas price not read (%s)" % type(e).__name__)
        return {}
    by = {}
    for o in d.get("observations") or []:
        try:
            by.setdefault(o["date"][:7], []).append(float(o["value"]))
        except (TypeError, ValueError, KeyError):
            continue
    return {m: round(sum(v) / len(v), 3) for m, v in by.items() if len(v) >= 10}


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    client = s3()
    now = datetime.now(timezone.utc)
    today = now.date()
    data = {}
    for kind in B.SERIES:
        years = []
        for y in range(FIRST_YEAR, today.year + 1):
            years.append(year_table(client, kind, y, fresh=(y >= today.year - 1) or bool(event.get("fresh")), log=log))
        data[kind] = B.merge(years)
        log("%s: %d regions, CONUS days %d" % (kind, len(data[kind]), len((data[kind].get("CONUS") or {}))))
    fc = forecast(log)
    prices = gas_prices(secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",)), log)
    doc = B.build(data, fc, prices, today)
    if not doc["regions"] or not (doc["regions"][0].get("gas") or {}).get("week"):
        raise RuntimeError("no national heating days read")
    generated = now.isoformat(timespec="seconds")
    doc.update({"engine": ENGINE, "version": VERSION, "generated_at": generated, "source": SOURCE, "forecast_read": bool(fc),
                "note": "Normal is the same days averaged over the ten years before. A heating winter runs July 1 to June 30; cooling counts the calendar year. Gas-weighted heating days follow the homes that heat with gas, the ones that move natural gas demand."})
    if event.get("dry"):
        return {"dry": True, "us": doc["regions"][0].get("gas", {}).get("week"), "link": doc.get("gas_price_link")}
    size = put_json(client, DOC, doc, max_age=1800)
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "doc_bytes": size, "forecast": bool(fc), "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False, max_age=300)
    log("wrote %d bytes in %.1f s" % (size, time.time() - t0))
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)

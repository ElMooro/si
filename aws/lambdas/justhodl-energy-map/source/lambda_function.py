"""justhodl-energy-map - every US power plant on a map, from EIA's monthly generator inventory (Bloomberg BMAP for JustHodl).

Khalid, 2026-12-30 03:24 UTC: "Keep adding all the features from Bloomberg that my system dont have yet and dont stop until you
add all of them one by one". Free, official, public-domain sources:
  EIA API v2 electricity/operating-generator-capacity (form EIA-860M): every generator in the US with its plant, place, fuel,
    capacity, start month and planned retirement, monthly since 2008. The newest month is read every run (about 30,000 rows);
    each December since 2008 is read once and kept as capacity by fuel (new-years mix).
  Census Bureau cartographic boundary file of the states (cb_2023_us_state_20m.zip), read once, for the outline.
Writes data/energy-map.json. Private: energy-map-bank/v1/.
"""
from __future__ import annotations

try:  # the site's sign-in door (aws/shared/jh_pass)
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001
    pass
from datetime import datetime, timezone
import gzip
import json
import os
import time
import urllib.parse
import urllib.request

import em_build as B
import em_geo as G

ENGINE = "justhodl-energy-map"
VERSION = "1.0.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/energy-map.json"
STATE = "energy-map-bank/v1/_state.json"
OUTLINE = "energy-map-bank/v1/outline.json"
API = "https://api.eia.gov/v2/electricity/operating-generator-capacity"
CENSUS = "https://www2.census.gov/geo/tiger/GENZ2023/shp/cb_2023_us_state_20m.zip"
FIRST_YEAR = 2008
UA = "JustHodl-EnergyMap/1.0"
SOURCE = [{"name": "US Energy Information Administration, monthly generator inventory (form EIA-860M), API v2 (public domain)", "url": "https://www.eia.gov/electricity/data/eia860m/"},
          {"name": "US Census Bureau, cartographic boundary file of the states (public domain)", "url": "https://www.census.gov/geographies/mapping-files/time-series/geo/cartographic-boundary.html"}]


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
            # EIA's gateway answers 403 to a named client even with a good key (eia-energy-agent, ops 15021): ask with urllib's own name there
            req = urllib.request.Request(url, headers={} if "://api.eia.gov/" in url else {"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(3 * (k + 1))
    raise last


def month_rows(key, period, cols):
    """every generator row for one month"""
    out, off = [], 0
    while True:
        q = [("api_key", key), ("frequency", "monthly"), ("start", period), ("end", period), ("length", 5000), ("offset", off)] + [("data[]", c) for c in cols]
        d = json.loads(fetch(API + "/data/?" + urllib.parse.urlencode(q)))["response"]
        rows = d.get("data") or []
        out.extend(rows)
        total = int(d.get("total") or 0)
        off += len(rows)
        if not rows or off >= total:
            return out
        time.sleep(0.3)


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    budget = 780.0
    if context is not None and hasattr(context, "get_remaining_time_in_millis"):
        budget = min(budget, context.get_remaining_time_in_millis() / 1000.0 - 60)
    client = s3()
    now = datetime.now(timezone.utc)
    key = secret(("EIA_API_KEY",), ("/justhodl/eia/api-key",))
    if not key:
        raise RuntimeError("missing EIA key")
    meta = json.loads(fetch(API + "?" + urllib.parse.urlencode({"api_key": key})))["response"]
    cols = list((meta.get("data") or {}).keys())
    period = meta.get("endPeriod")
    log("EIA: months %s to %s, columns %s" % (meta.get("startPeriod"), period, cols))
    rows = month_rows(key, period, cols)
    log("newest month %s: %d generator rows" % (period, len(rows)))
    if len(rows) < 10000:
        raise RuntimeError("too few generators for %s: %d" % (period, len(rows)))

    state = get_json(client, STATE) or {}
    years = state.get("years") or {}
    for y in range(FIRST_YEAR, int(period[:4])):
        p = "%d-12" % y
        if p in years:
            continue
        if time.time() - t0 > budget * 0.6:
            break
        try:
            years[p] = B.by_fuel(month_rows(key, p, ["nameplate-capacity-mw"]))
            log("year %s banked" % p)
        except Exception as e:  # noqa: BLE001
            log("year %s: %s" % (p, str(e)[:120]))
    state.update({"engine": ENGINE, "version": VERSION, "years": years, "updated_at": now.isoformat(timespec="seconds")})
    put_json(client, STATE, state, gz=False, max_age=0)

    outline = get_json(client, OUTLINE)
    if not outline:
        st = G.states_from_zip(fetch(CENSUS))
        outline = {"states": {k: [[list(p) for p in ring] for ring in rings] for k, rings in st.items()}}
        put_json(client, OUTLINE, outline)
        log("outline read: %d states" % len(st))
    states_geo = {k: [[tuple(p) for p in ring] for ring in rings] for k, rings in outline["states"].items()}
    frame, paths = G.outline(states_geo)

    pm = B.plants(rows)
    bf = B.by_fuel(rows)
    added, retiring = B.flows(rows, period)
    hist = dict(years)
    hist[period] = bf
    pts = B.map_points(pm, frame, min_mw=2.0)
    top = sorted(pm.values(), key=lambda p: -p["mw"])[:60]
    doc = {
        "engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"), "period": period,
        "total_mw": sum(bf.values()), "by_fuel": bf, "added_12m": added, "retiring_24m": retiring, "planned_24m": B.planned(rows, period),
        "fuels": B.ORDER, "colors": B.COLORS,
        "outline": {"w": G.W, "h": G.H, "paths": paths},
        "points": pts, "point_cols": ["x", "y", "mw", "fuel", "name", "state", "plant"],
        "states": B.states(pm), "state_cols": ["state", "plants", "mw", "fuel_share", "main_fuel"],
        "top": [[p["name"], p["st"], p["fuel"], p["mw"], p["gens"], p["retire_first"]] for p in top],
        "history": B.history_rows(hist), "history_cols": ["period", "total_mw"] + B.ORDER,
        "coverage": {"generators": len(rows), "plants": len(pm), "mapped": len(pts), "years": sorted(years)},
        "source": SOURCE,
        "method": ["Capacity is each generator's nameplate capacity (summer capacity when blank), counted while it operates or stands by.",
                   "A plant's fuel is the fuel of most of its capacity; the dot's size follows its capacity.",
                   "Started in the last 12 months: generators whose first operating month falls in the 12 months to the newest month.",
                   "Retiring: operating generators with a planned retirement month in the next 24 months, as their owners report it."],
        "limitations": ["EIA's monthly inventory covers plants of 1 MW or more; rooftop solar is not in it.",
                        "Alaska, Hawaii and Puerto Rico are counted in the totals but not drawn on the lower-48 map."],
    }
    doc["read"] = B.read_line(doc)
    size = put_json(client, DOC, doc, max_age=3600)
    log("wrote %d bytes in %.1f s" % (size, time.time() - t0))
    return {"engine": ENGINE, "version": VERSION, "ok": True, "period": period, "plants": len(pm), "mapped": len(pts), "years": len(years),
            "left": len([y for y in range(FIRST_YEAR, int(period[:4])) if "%d-12" % y not in years]), "doc_bytes": size, "elapsed_seconds": round(time.time() - t0, 1)}


def lambda_handler(event, context):
    return run(event, context)

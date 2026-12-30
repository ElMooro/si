"""justhodl-power-world - electricity by country and fuel, and electric car sales by country (BloombergNEF-style power and EV data
for JustHodl).

Khalid, 2026-12-30 14:41 UTC: "Keep adding whatever data and tools my system is missing from bloomberg". Source: Ember (CC BY 4.0,
attribution on the page): monthly electricity by country and fuel since 1998 (88 areas), yearly since 1985 (224 areas, with
capacity), monthly car registrations by drivetrain since 2005 (59 countries) and today's electric car fleet. Ember updates twice a
month; the engine reads each file only when its Last-Modified changes.
Writes data/power-world.json and data/power-world/a/<slug>.json (one per area).
"""
from __future__ import annotations

try:  # the site's sign-in door (aws/shared/jh_pass)
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001
    pass
from datetime import datetime, timezone
import csv
import gzip
import io
import json
import os
import re
import time
import urllib.request

import pw_build as B

ENGINE = "justhodl-power-world"
VERSION = "1.0.0"
RULES = 1  # bump to make every run rebuild even when Ember's files are unchanged
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/power-world.json"
AREA = "data/power-world/a/%s.json"
STATE = "power-world-bank/v1/_state.json"
BASE = "https://files.ember-energy.org/public-downloads/"
FILES = {"monthly": BASE + "generation/outputs/release_generation_monthly_global.csv",
         "yearly": BASE + "generation/outputs/release_generation_yearly_global.csv",
         "ev": BASE + "transport/outputs/monthly_ev_sales.csv",
         "fleet": BASE + "transport/outputs/monthly_ev_fleet_impact.csv"}
UA = "JustHodl-PowerWorld/1.0"
SOURCE = [{"name": "Ember, Monthly and Yearly Electricity Data (CC BY 4.0)", "url": "https://ember-energy.org/data/monthly-electricity-data"},
          {"name": "Ember, Monthly EV Sales Data (CC BY 4.0)", "url": "https://ember-energy.org/data/monthly-ev-sales-data"}]
KEY_AREAS = ["World", "United States", "China", "India", "EU", "Japan", "Germany", "United Kingdom", "Brazil", "South Korea"]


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


def head(url):
    req = urllib.request.Request(url, method="HEAD", headers={"User-Agent": UA})
    with urllib.request.urlopen(req, timeout=40) as r:
        return r.headers.get("Last-Modified") or r.headers.get("ETag") or ""


def reader(url, tries=3):
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=180) as r:
                raw = r.read()
            return csv.DictReader(io.StringIO(raw.decode("utf-8-sig", "replace")))
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(5 * (k + 1))
    raise last


def slug(a):
    return re.sub(r"[^a-z0-9]+", "-", a.lower()).strip("-")


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    client = s3()
    now = datetime.now(timezone.utc)
    state = get_json(client, STATE) or {}
    marks = {}
    for k, u in FILES.items():
        try:
            marks[k] = head(u)
        except Exception as e:  # noqa: BLE001
            log("head %s: %s" % (k, str(e)[:120]))
            marks[k] = ""
    same = all(marks.get(k) and marks.get(k) == (state.get("marks") or {}).get(k) for k in FILES) and state.get("rules") == RULES
    if same and not event.get("force"):
        log("Ember files unchanged since %s; nothing to do" % state.get("updated_at"))
        return {"engine": ENGINE, "version": VERSION, "ok": True, "skipped": True}

    mdata, mmeta = B.gen_rows(reader(FILES["monthly"]), "Date")
    log("monthly: %d areas, World present: %s" % (len(mdata), B.WORLD in mdata))
    ydata, ymeta = B.gen_rows(reader(FILES["yearly"]), "Year")
    log("yearly: %d areas" % len(ydata))
    edata, emeta = B.ev_rows(reader(FILES["ev"]))
    fleet = B.fleet_rows(reader(FILES["fleet"]))
    log("cars: %d areas, fleet %d" % (len(edata), len(fleet)))

    countries = B.countries(mdata, mmeta)
    ev = B.ev_table(edata, emeta, fleet)
    world_y = ydata.get(B.WORLD) or {}
    doc = {
        "engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"),
        "countries": countries, "country_cols": B.COUNTRY_COLS,
        "ev": ev, "ev_cols": B.EV_COLS,
        "world_monthly": B.monthly_series(mdata.get(B.WORLD) or {}), "monthly_cols": B.MONTHLY_COLS,
        "world_yearly": B.yearly_series(world_y), "yearly_cols": B.YEARLY_COLS,
        "world_fuels": B.fuel_mix(world_y), "fuels": B.FUEL_NAMES,
        "key_yearly": {a: B.yearly_series(ydata[a]) for a in KEY_AREAS if a in ydata},
        "ev_world": B.ev_series(edata.get(B.WORLD) or {}), "ev_series_cols": B.EV_SERIES_COLS,
        "ev_fleet_world": fleet.get(B.WORLD),
        "source": SOURCE,
        "method": ["Every figure is Ember's own (CC BY 4.0): national statistics offices, grid operators, Eurostat, EIA, the Energy Institute and China's statistics bureau, gathered by Ember.",
                   "The country table sums the 12 newest months each country has published and compares them with the 12 months before, so a seasonal month never moves the change.",
                   "Clean means nuclear plus every renewable source; wind and solar are also shown alone.",
                   "Carbon intensity is grams of CO2 equivalent per kilowatt-hour made, over the 12 months.",
                   "Electric cars are battery and plug-in hybrid cars together, as a share of all new cars registered; plain hybrids count as combustion cars.",
                   "Yearly history goes back to 1985 for large countries (2000 for most), monthly to 1998 for some and to 2015 or later for most."],
        "limitations": ["Countries publish two to six weeks after a month ends, some later, so the newest month differs by country; each row shows its own.",
                        "Monthly figures cover 88 areas, more than 90% of world demand; small countries are in the yearly file only.",
                        "Car sales cover 59 countries; the world line is their sum, not every country's."],
        "coverage": {"monthly_areas": len(mdata), "yearly_areas": len(ydata), "car_areas": len(edata),
                     "first_month": min((d for c in mdata.values() for d in c), default=None), "first_year": min((int(y) for c in ydata.values() for y in c), default=None)},
    }
    doc["read"] = B.read_line(doc)
    size = put_json(client, DOC, doc)
    names = sorted(set([r[0] for r in countries]) | set(r[0] for r in ev) | set(a for a in ydata if ymeta.get(a, {}).get("type") == "Region"))
    n = 0
    for a in names:
        put_json(client, AREA % slug(a), {"area": a, "generated_at": doc["generated_at"],
                                            "monthly": B.monthly_series(mdata.get(a) or {}), "monthly_cols": B.MONTHLY_COLS,
                                            "yearly": B.yearly_series(ydata.get(a) or {}), "yearly_cols": B.YEARLY_COLS,
                                            "fuels_yearly": B.fuel_mix(ydata.get(a) or {}), "fuels": B.FUEL_NAMES,
                                            "ev": B.ev_series(edata.get(a) or {}), "ev_cols": B.EV_SERIES_COLS, "fleet": fleet.get(a)})
        n += 1
    state.update({"engine": ENGINE, "version": VERSION, "rules": RULES, "marks": marks, "updated_at": now.isoformat(timespec="seconds"), "areas": n})
    put_json(client, STATE, state, gz=False, max_age=0)
    log("wrote %d bytes, %d area files, in %.1f s" % (size, n, time.time() - t0))
    return {"engine": ENGINE, "version": VERSION, "ok": True, "countries": len(countries), "cars": len(ev), "areas": n,
            "doc_bytes": size, "elapsed_seconds": round(time.time() - t0, 1)}


def lambda_handler(event, context):
    return run(event, context)

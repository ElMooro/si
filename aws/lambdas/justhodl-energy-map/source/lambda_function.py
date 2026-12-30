"""justhodl-energy-map - every US power plant on a map, from EIA's monthly generator inventory (Bloomberg BMAP for JustHodl).

Khalid, 2026-12-30 03:24 UTC: "Keep adding all the features from Bloomberg that my system dont have yet and dont stop until you
add all of them one by one". Free, official, public-domain sources:
  EIA API v2 electricity/operating-generator-capacity (form EIA-860M): every generator in the US with its plant, place, fuel,
    capacity, start month and planned retirement, monthly since 2008. The newest month is read every run (about 30,000 rows);
    each December since 2008 is read once and kept as capacity by fuel (new-years mix).
  Census Bureau cartographic boundary file of the states (cb_2023_us_state_20m.zip), read once, for the outline.
  EIA Refinery Capacity Report (form EIA-820): every operable refinery on January 1, each year since 1994 (1996 and 1998 were not
    published), read once a year and kept; the newest year is read again weekly. Census places gazetteer (2023) for each
    refinery's city.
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
import em_xl as X
import er_build as R
import eg_build as GB

ENGINE = "justhodl-energy-map"
VERSION = "1.2.2"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/energy-map.json"
STATE = "energy-map-bank/v1/_state.json"
OUTLINE = "energy-map-bank/v1/outline.json"
API = "https://api.eia.gov/v2/electricity/operating-generator-capacity"
CENSUS = "https://www2.census.gov/geo/tiger/GENZ2023/shp/cb_2023_us_state_20m.zip"
FIRST_YEAR = 2008
REF = "https://www.eia.gov/petroleum/refinerycapacity/"
REF_BANK = "energy-map-bank/v1/refineries/"
PLACES = "energy-map-bank/v1/places.json"
GAZ = "https://www2.census.gov/geo/docs/maps-data/data/gazetteer/2023_Gazetteer/2023_Gaz_place_national.zip"
REF_FIRST = 1994
SP500 = "data/sp500.json"
LNG_FILE = "https://www.eia.gov/naturalgas/U.S.liquefactioncapacity.xlsx"
PIPE_FILE = "https://www.eia.gov/naturalgas/pipelines/EIA-StatetoStateCapacity.xlsx"
GAS_BANK = "energy-map-bank/v1/gas.json"
EXPORTS_API = "https://api.eia.gov/v2/natural-gas/move/poe2/data/"
UA = "JustHodl-EnergyMap/1.0"
SOURCE = [{"name": "US Energy Information Administration, monthly generator inventory (form EIA-860M), API v2 (public domain)", "url": "https://www.eia.gov/electricity/data/eia860m/"},
          {"name": "US Census Bureau, cartographic boundary file of the states (public domain)", "url": "https://www.census.gov/geographies/mapping-files/time-series/geo/cartographic-boundary.html"},
          {"name": "US Energy Information Administration, Refinery Capacity Report (form EIA-820), January 1 of each year since 1994 (public domain)", "url": "https://www.eia.gov/petroleum/refinerycapacity/"},
          {"name": "US Energy Information Administration, US liquefaction capacity and state-to-state pipeline capacity files; LNG exports by country, API v2 (public domain)", "url": "https://www.eia.gov/naturalgas/data.php"},
          {"name": "US Census Bureau, gazetteer of places, 2023 (public domain)", "url": "https://www.census.gov/geographies/reference-files/time-series/geo/gazetteer-files.html"}]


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
            req = urllib.request.Request(url, headers={} if "eia.gov/" in url else {"User-Agent": UA})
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


def sp500_members(doc):
    mem = (doc or {}).get("members") or []
    if isinstance(mem, dict):
        return {str(t).upper().replace(".", "-") for t in mem if t}
    out = set()
    for m in mem:
        t = (m.get("ticker") or m.get("symbol")) if isinstance(m, dict) else (m[0] if isinstance(m, list) and m else m)
        if t:
            out.add(str(t).upper().replace(".", "-"))
    return out


def ref_file(year):
    """EIA's refinery list for January 1 of a year: the newest sits at the top level, older ones in the archive"""
    yy = "%02d" % (year % 100)
    for name in ("refcap%s.xlsx" % yy, "archive/%d/refcap%s.xlsx" % (year, yy), "archive/%d/refcap%s.xls" % (year, yy)):
        try:
            return name, fetch(REF + name, timeout=60, tries=1)
        except Exception as e:  # noqa: BLE001
            if "404" not in str(e) and "403" not in str(e):
                raise
    return None, None


def refineries(client, now, frame, t0, budget, log):
    st = get_json(client, REF_BANK + "_state.json") or {}
    have = st.get("years") or {}           # {year: read_at}
    missing = st.get("missing") or {}      # {year: last tried}
    today = now.date().isoformat()
    newest = max([int(y) for y in have] or [0])
    for year in range(REF_FIRST, now.year + 2):
        y = str(year)
        if time.time() - t0 > budget * 0.8:
            break
        if y in have and not (year == newest and have[y][:10] < (now.date().fromordinal(now.date().toordinal() - 7)).isoformat()):
            continue
        if y in missing and missing[y][:7] == today[:7] and year < now.year:
            continue
        if year > now.year and y in missing and missing[y] == today:
            continue
        try:
            name, raw = ref_file(year)
        except Exception as e:  # noqa: BLE001
            log("refineries %s: %s" % (y, str(e)[:120]))
            continue
        if raw is None:
            missing[y] = today
            continue
        try:
            rows = R.compact(R.refineries(X.first_sheet(raw)))
        except Exception as e:  # noqa: BLE001
            import traceback
            log("refineries %s: could not read %s: %s | %s" % (y, name, str(e)[:120], traceback.format_exc()[-600:].replace("\n", " / ")))
            missing[y] = today
            continue
        if len(rows) < 80:
            log("refineries %s: only %d read from %s, left out" % (y, len(rows), name))
            missing[y] = today
            continue
        put_json(client, REF_BANK + y + ".json", {"year": year, "file": name, "rows": rows, "read_at": now.isoformat(timespec="seconds")}, max_age=0)
        have[y] = now.isoformat(timespec="seconds")
        missing.pop(y, None)
        newest = max(newest, year)
        log("refineries %s: %d from %s" % (y, len(rows), name))
        put_json(client, REF_BANK + "_state.json", {"years": have, "missing": missing}, gz=False, max_age=0)
    put_json(client, REF_BANK + "_state.json", {"years": have, "missing": missing}, gz=False, max_age=0)
    if not have:
        return None
    years = {}
    for y in sorted(have, key=int):
        d = get_json(client, REF_BANK + y + ".json")
        if d and d.get("rows"):
            years[y] = d["rows"]
    if not years:
        return None
    last = max(years, key=int)
    rows = years[last]
    places = get_json(client, PLACES)
    if not places:
        import zipfile
        import io
        z = zipfile.ZipFile(io.BytesIO(fetch(GAZ)))
        places = R.gazetteer(z.read(z.namelist()[0]).decode("latin-1"))
        put_json(client, PLACES, places, max_age=0)
        log("places read: %d" % len(places))
    members = sp500_members(get_json(client, SP500))
    # data/sp500.json held 483 names without XOM on Dec 30 (ops 15062): the company book's full member list is added
    members |= {str(i.get("t") or "").upper() for i in ((get_json(client, "data/company-book.json") or {}).get("index") or []) if i.get("t")}
    log("S&P 500 members read: %d (XOM %s)" % (len(members), "XOM" in members))
    pts, miss = R.points(rows, places, frame, members)
    prev = years.get(str(int(last) - 1))
    if miss:
        log("refineries not placed: %s" % miss[:40])
    hist = R.history(years)
    tot = sum(r[4] for r in rows)
    ref = {"year": int(last), "as_of": "%s-01-01" % last, "count": len(rows), "total_bpd": tot, "operating_bpd": sum(r[5] for r in rows),
           "idle_bpd": sum(r[6] for r in rows), "by_padd": R.by_padd(rows), "padd_cols": ["padd", "region", "refineries", "bpd"],
           "by_company": R.by_company(rows, members)[:30], "company_cols": ["company", "ticker", "refineries", "bpd"],
           "points": pts, "point_cols": ["x", "y", "bpd", "company", "site", "state", "ticker"],
           "list": [[R.company_name(r[0]), R.ticker_of(r[0], members), r[2].title(), r[1], r[3], r[4], r[5], r[6]] for r in rows],
           "list_cols": ["company", "ticker", "site", "state", "padd", "bpd", "operating_bpd", "idle_bpd"],
           "history": hist, "history_cols": ["year", "refineries", "bpd", "operating_bpd", "change_bpd"],
           "changes": R.changes(rows, prev) if prev else {"closed": [], "opened": [], "changed": []},
           "placed": len(pts), "unplaced": miss[:60], "years_missing": sorted(int(y) for y in missing if int(y) <= int(last))}
    ref["read"] = R.read_line(ref)
    return ref


def gas(client, key, now, frame, states_geo, log):
    """LNG export plants, pipeline capacity between states since 1990 and LNG exports; the two EIA files are read again weekly"""
    bank = get_json(client, GAS_BANK) or {}
    week_ago = (now.date().fromordinal(now.date().toordinal() - 7)).isoformat()
    if not bank.get("read_at") or bank["read_at"][:10] < week_ago or bank.get("rules") != GB.RULES:
        trains = GB.lng_trains(X.first_sheet(fetch(LNG_FILE)))
        pp = GB.pipes(X.first_sheet(fetch(PIPE_FILE, timeout=120)))
        if len(trains) < 20 or len(pp) < 20:
            raise RuntimeError("gas files too short: %d trains, %d pipeline years" % (len(trains), len(pp)))
        bank = {"read_at": now.isoformat(timespec="seconds"), "rules": GB.RULES, "trains": trains,
                "pipes": {str(y): [[a, b, round(v)] for (a, b), v in d.items()] for y, d in pp.items()}}
        put_json(client, GAS_BANK, bank, max_age=0)
        log("gas files read: %d LNG trains, pipeline years %d-%d, statuses %s" % (len(trains), min(pp), max(pp), sorted({t["status"] for t in trains})))
    trains = bank["trains"]
    pp = {int(y): {(a, b): v for a, b, v in rows} for y, rows in bank["pipes"].items()}
    months, countries = [], []
    try:
        q = [("api_key", key), ("frequency", "monthly"), ("data[]", "value"), ("facets[process][]", "ENG"), ("start", "2016-01"), ("length", 5000), ("offset", 0)]
        rows = []
        while True:
            d = json.loads(fetch(EXPORTS_API + "?" + urllib.parse.urlencode(q)))["response"]
            got = d.get("data") or []
            rows += got
            q[-1] = ("offset", q[-1][1] + len(got))
            if not got or q[-1][1] >= int(d.get("total") or 0):
                break
        months, countries = GB.exports(rows)
        log("LNG exports: %d rows, %d months" % (len(rows), len(months)))
    except Exception as e:  # noqa: BLE001
        log("LNG exports not read: %s" % str(e)[:160])
    places = get_json(client, PLACES) or {}
    plist = GB.plants(trains)
    cen = GB.centers(states_geo, frame)
    g = {"operating_bcfd": round(sum(p["operating_bcfd"] for p in plist), 2), "building_bcfd": round(sum(p["building_bcfd"] for p in plist), 2),
         "plants": plist, "points": GB.plant_points(plist, places, frame), "point_cols": ["x", "y", "bcfd", "project", "state", "operating_bcfd", "building_bcfd"],
         "capacity_years": GB.capacity_years(trains, now.date()), "capacity_cols": ["year", "operating_bcfd", "added_bcfd", "due_bcfd"],
         "exports_months": months, "exports_countries": countries,
         "pipe_years": GB.pipe_years(pp), "pipe_cols": ["year", "mmcfd", "links", "change"],
         "pipe_links": GB.pipe_links(pp, cen), "link_cols": ["x1", "y1", "x2", "y2", "mmcfd", "from", "to"],
         "state_flows": GB.state_flows(pp)[:50], "flow_cols": ["state", "in_mmcfd", "out_mmcfd", "net_mmcfd"]}
    g["read"] = GB.read_line(g)
    return g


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
    try:
        doc["refineries"] = refineries(client, now, frame, t0, budget, log)
    except Exception as e:  # noqa: BLE001
        import traceback
        log("refineries: %s | %s" % (str(e)[:200], traceback.format_exc()[-700:].replace("\n", " / ")))
        old = get_json(client, DOC) or {}
        doc["refineries"] = old.get("refineries")
    try:
        doc["gas"] = gas(client, key, now, frame, states_geo, log)
    except Exception as e:  # noqa: BLE001
        import traceback
        log("gas: %s | %s" % (str(e)[:200], traceback.format_exc()[-600:].replace("\n", " / ")))
        doc["gas"] = (get_json(client, DOC) or {}).get("gas")
    if doc.get("gas"):
        doc["method"].append("Gas: export plants are EIA's liquefaction trains (baseload capacity), drawn at the nearest town; pipeline capacity is EIA's state-to-state table, the sum of every pipeline's capacity from one state into another each year.")
    if doc.get("refineries"):
        doc["method"].append("Refineries: operable crude distillation capacity on January 1, in barrels per calendar day, from EIA's form EIA-820; each refinery is drawn at the center of its city.")
        doc["limitations"].append("Refineries are placed at their city's center, not on the plant itself; a few sites outside any Census place are counted but not drawn.")
    doc["read"] = B.read_line(doc)
    size = put_json(client, DOC, doc, max_age=3600)
    log("wrote %d bytes in %.1f s" % (size, time.time() - t0))
    return {"engine": ENGINE, "version": VERSION, "ok": True, "period": period, "plants": len(pm), "mapped": len(pts), "years": len(years),
            "left": len([y for y in range(FIRST_YEAR, int(period[:4])) if "%d-12" % y not in years]), "doc_bytes": size,
            "refineries": (doc.get("refineries") or {}).get("count"), "lng_plants": len((doc.get("gas") or {}).get("plants") or []),
            "export_months": len((doc.get("gas") or {}).get("exports_months") or []), "refinery_years": len((doc.get("refineries") or {}).get("history") or []), "elapsed_seconds": round(time.time() - t0, 1)}


def lambda_handler(event, context):
    return run(event, context)

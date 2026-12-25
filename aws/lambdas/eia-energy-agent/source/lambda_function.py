"""
eia-energy-agent — US/global energy dashboard feed.

The hard-coded EIA API key was revoked (403). FRED mirrors the core EIA petroleum
& natural-gas data for free, so the engine now pulls its CORE dashboard from FRED
(WTI, Brent, Henry Hub, crude inventories, production, SPR, fuel prices, product
stocks) with a working key. The EIA STEO block (OPEC output, world supply/demand
forecasts) is kept as a BONUS that only populates if a VALID EIA_API_KEY is set —
otherwise it honestly reports that it needs a key. Writes data/eia-energy.json.
Real data only. Also serves the same payload over its HTTP endpoint.
"""
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
import json, os, urllib.error, urllib.request, traceback
from datetime import date, datetime, timedelta

import boto3
from managed_secret import managed_secret

FRED_KEY = os.environ.get("FRED_API_KEY", "")
EIA_KEY = os.environ.get("EIA_API_KEY", "")
S3 = boto3.client("s3", region_name="us-east-1")
BUCKET = "justhodl-dashboard-live"
OUT_KEY = "data/eia-energy.json"

# FRED series (EIA-sourced, still maintained on FRED) -> (label, unit).
# NOTE: FRED discontinued the EIA WEEKLY petroleum-status series (crude stocks,
# production, SPR, product stocks, imports/exports) — those now live only behind
# the EIA API and populate via the eia_petroleum() block when a valid key is set.
FRED_ENERGY = {
    "WTIPUUS":  ("DCOILWTICO",  "WTI Crude ($/bbl)", "$/bbl"),
    "BREPROD":  ("DCOILBRENTEU", "Brent Crude ($/bbl)", "$/bbl"),
    "PRCE_NOM_HENRY": ("DHHNGSP", "Henry Hub Nat Gas ($/MMBtu)", "$/MMBtu"),
    "MGWHUUS":  ("GASREGW",   "US Regular Gasoline ($/gal)", "$/gal"),
    "D2WHUUS":  ("GASDESW",   "US Diesel ($/gal)", "$/gal"),
}

# EIA API series (bonus — populate only with a valid EIA_API_KEY). Free to register
# at eia.gov/opendata; a key is emailed instantly. These are the weekly inventory /
# production numbers plus STEO forecasts (OPEC output, world supply/demand).
EIA_PETROLEUM = {"PET.WCESTUS1.W": "US Crude Inventories ex-SPR (kbbl)",
                 "PET.WCRFPUS2.W": "US Crude Production (kbbl/d)",
                 "PET.WCSSTUS1.W": "US SPR Crude Stocks (kbbl)",
                 "PET.WGTSTUS1.W": "US Gasoline Stocks (kbbl)",
                 "PET.WDISTUS1.W": "US Distillate Stocks (kbbl)",
                 "PET.W_EPC0_SAX_YCUOK_MBBL.W": "Cushing OK Crude Stocks (kbbl)",
                 "PET.WPULEUS3.W": "Refinery Utilization (% operable cap)",
                 "PET.WGFUPUS2.W": "Gasoline Product Supplied / demand (kbbl/d)"}
EIA_NATGAS = {"NG.NW2_EPG0_SWO_R48_BCF.W": "Working Gas in Storage, Lower 48 (Bcf)"}
STEO = {"PAPR_OPEC": "OPEC Crude Production (Mb/d)", "PATC_WORLD": "World Petroleum Consumption (Mb/d)",
        "PASC_WORLD": "World Petroleum Supply (Mb/d)", "PAPR_NON_OPEC": "Non-OPEC Production (Mb/d)"}


def _get(url, timeout=20):
    # the EIA's gateway answers 403 to a browser-style name with a good key (ops 15021): it is asked with urllib's own
    named = {} if "://api.eia.gov/" in url else {"User-Agent": "Mozilla/5.0 (JustHodl energy feed)"}
    req = urllib.request.Request(url, headers=named)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode()


def year_ago(rows):
    """the value a year before the newest one, by date: rows [(period, value)] newest first, day, week or month periods.
    Counting 52 rows back read ten weeks on a daily price and over four years on a monthly forecast."""
    def day(p):
        p = str(p)
        try:
            return date(int(p[:4]), int(p[5:7]), int(p[8:10]) if len(p) >= 10 else 15)
        except ValueError:
            return None
    d0 = day(rows[0][0]) if rows else None
    if not d0:
        return None
    want = d0 - timedelta(days=365)
    best = min(((abs((d - want).days), v) for d, v in ((day(p), v) for p, v in rows) if d), default=None, key=lambda x: x[0])
    return best[1] if best and best[0] <= 10 else None


def fred_metric(sid):
    """Latest value + WoW/MoM + YoY + 52pt history from a FRED series (latest first)."""
    try:
        url = ("https://api.stlouisfed.org/fred/series/observations"
               "?series_id=%s&api_key=%s&file_type=json&sort_order=desc&limit=400" % (sid, FRED_KEY))
        rows = [o for o in json.loads(_get(url)).get("observations", []) if o.get("value") not in (".", "", None)]
        if not rows:
            return {"error": "empty"}
        vals = []
        for o in rows:
            try:
                vals.append((o["date"], float(o["value"])))
            except Exception:
                pass
        if not vals:
            return {"error": "no numeric"}
        cur = vals[0][1]
        prev = vals[1][1] if len(vals) > 1 else None
        yago = year_ago(vals)
        return {"period": vals[0][0], "value": round(cur, 3),
                "chg": round(cur - prev, 3) if prev is not None else None,
                "chg_pct": round((cur - prev) / abs(prev) * 100, 2) if prev else None,
                "yoy": round((cur - yago) / abs(yago) * 100, 2) if yago else None,
                "history": [{"p": d, "v": round(v, 3)} for d, v in vals[:52][::-1]]}
    except Exception as e:
        return {"error": "%s: %s" % (type(e).__name__, str(e)[:80])}


# The same weekly series, already kept by the real-economy collector: read when the EIA refuses this engine.
KEPT = {"PET.W_EPC0_SAX_YCUOK_MBBL.W": "eia_cushing", "PET.WGFUPUS2.W": "eia_gasoline",
        "NG.NW2_EPG0_SWO_R48_BCF.W": "eia_ng_storage"}
_keys = None      # the keys still worth trying in this run


def eia_rows(series_id):
    """The EIA's rows. A key it refuses (403: the copy in the environment can be an old one) is dropped for the rest
    of the run and the one in the parameter store is tried once."""
    global _keys
    if _keys is None:
        stored = managed_secret((), ("/justhodl/eia/api-key",))
        _keys = [k for i, k in enumerate((EIA_KEY, stored)) if k and (i == 0 or k != EIA_KEY)]
        if not _keys:
            raise RuntimeError("needs a valid EIA_API_KEY (free at eia.gov/opendata)")
    while _keys:
        try:
            return json.loads(_get("https://api.eia.gov/v2/seriesid/%s?api_key=%s" % (series_id, _keys[0]))
                              ).get("response", {}).get("data", [])
        except urllib.error.HTTPError as e:
            if e.code != 403:
                raise
            _keys.pop(0)
    raise RuntimeError("the EIA refuses the key (HTTP 403)")


def kept_rows(series_id):
    """Rows of the collector's own copy, or None."""
    leg = KEPT.get(series_id)
    if not leg:
        return None
    try:
        doc = json.loads(S3.get_object(Bucket=BUCKET, Key="data/warm/real-economy/%s.json" % leg)["Body"].read())
        rows = [{"period": o["date"], "value": o["value"]} for o in doc.get("series") or []]
        return rows if doc.get("status") == "OK" and rows else None
    except Exception:
        return None


def eia_v2(series_id):
    """A legacy EIA series id via the v2 /seriesid route, or the collector's copy of it when the EIA refuses."""
    source = "EIA"
    try:
        try:
            rows = eia_rows(series_id)
        except Exception:
            rows, source = kept_rows(series_id), "data/warm/real-economy/%s.json" % KEPT.get(series_id)
            if not rows:
                raise
        rows = sorted([r for r in rows if r.get("value") not in (None, "")], key=lambda r: r.get("period", ""), reverse=True)
        if not rows:
            return {"error": "empty"}
        cur = float(rows[0]["value"])
        prev = float(rows[1]["value"]) if len(rows) > 1 else None
        y = year_ago([(r.get("period"), float(r["value"])) for r in rows])
        return {"period": rows[0].get("period"), "value": round(cur, 3), "read_from": source,
                "chg": round(cur - prev, 3) if prev is not None else None,
                "chg_pct": round((cur - prev) / abs(prev) * 100, 2) if prev else None,
                "yoy": round((cur - y) / abs(y) * 100, 2) if y else None,
                "history": [{"p": r.get("period"), "v": float(r["value"])} for r in rows[:52][::-1]]}
    except Exception as e:
        return {"error": "%s: %s" % (type(e).__name__, str(e)[:80])}


def build():
    global _keys
    _keys = None
    core = {}
    for key, (sid, label, unit) in FRED_ENERGY.items():
        d = fred_metric(sid)
        core[key] = {"name": label, "unit": unit, "fred": sid,
                     **({"data": d} if "error" not in d else {"error": d["error"]})}
    eia = {}
    for sid, label in EIA_PETROLEUM.items():
        d = eia_v2(sid)
        eia[sid] = {"name": label, **({"data": d} if "error" not in d else {"error": d["error"]})}
    steo = {}
    for sid, label in STEO.items():
        d = eia_v2("STEO." + sid + ".M")
        steo[sid] = {"name": label, **({"data": d} if "error" not in d else {"error": d["error"]})}
    natgas = {}
    for sid, label in EIA_NATGAS.items():
        d = eia_v2(sid)
        natgas[sid] = {"name": label, **({"data": d} if "error" not in d else {"error": d["error"]})}

    def grp(keys):
        return {k: core[k] for k in keys if k in core}

    ok = len([v for v in core.values() if v.get("data")])
    return {
        "agent": "eia-energy-agent",
        "generated_at": datetime.utcnow().isoformat() + "Z",
        "source": "FRED (EIA-sourced daily/weekly prices) — live; EIA API blocks (inventories/production/STEO) need a valid EIA key",
        "oil_markets": grp(["WTIPUUS", "BREPROD"]),
        "natural_gas": grp(["PRCE_NOM_HENRY"]),
        "fuel_prices": grp(["MGWHUUS", "D2WHUUS"]),
        "inventories_production": eia,   # populates with a valid EIA key
        "natural_gas_storage": natgas,   # weekly working gas in storage (Bcf) + WoW
        "steo_forecast": steo,           # populates with a valid EIA key
        "all_series": core,
        "metrics_ok": ok, "metrics_err": len(core) - ok,
        "eia_key_present": bool(EIA_KEY),
        "note": None if EIA_KEY else "Live: WTI/Brent/Henry Hub/gasoline/diesel via FRED. Add a free EIA API key (SSM/env EIA_API_KEY) to unlock crude inventories, production, SPR, and OPEC/world supply-demand.",
    }


def lambda_handler(event, context=None):
    h = {"Content-Type": "application/json", "Access-Control-Allow-Origin": "*",
         "Access-Control-Allow-Headers": "Content-Type", "Access-Control-Allow-Methods": "GET, POST, OPTIONS"}
    if isinstance(event, dict) and event.get("requestContext", {}).get("http", {}).get("method") == "OPTIONS":
        return {"statusCode": 200, "headers": h, "body": "{}"}
    path = event.get("rawPath", "") if isinstance(event, dict) else ""
    if "/health" in path:
        return {"statusCode": 200, "headers": h, "body": json.dumps({"status": "healthy", "agent": "eia-energy-agent"})}
    if "/debug" in path:
        return {"statusCode": 200, "headers": h, "body": json.dumps({"debug": True, "wti": fred_metric("DCOILWTICO")}, default=str)}
    try:
        payload = build()
        try:
            S3.put_object(Bucket=BUCKET, Key=OUT_KEY, Body=json.dumps(payload, default=str).encode(),
                          ContentType="application/json", CacheControl="max-age=3600")
            payload["_s3"] = OUT_KEY
        except Exception as se:
            payload["_s3_error"] = str(se)[:150]
        return {"statusCode": 200, "headers": h, "body": json.dumps(payload, default=str)}
    except Exception as e:
        return {"statusCode": 500, "headers": h, "body": json.dumps({"error": str(e), "trace": traceback.format_exc()})}

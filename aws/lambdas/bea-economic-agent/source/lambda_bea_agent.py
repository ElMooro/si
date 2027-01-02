"""
bea-economic-agent — Bureau of Economic Analysis desk. The source behind real GDP,
the Fed's preferred inflation gauge (PCE & core PCE price indexes), and personal
income / the saving rate. Persists to S3 (data/bea-economic.json).

Key from env BEA_API_KEY (SSM + Lambda env; not hardcoded). Real data only.
"""
import os
import json
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

import boto3

S3 = boto3.client("s3", region_name="us-east-1")
BUCKET = "justhodl-dashboard-live"
OUT_KEY = "data/bea-economic.json"
API_KEY = os.environ.get("BEA_API_KEY", "")
BASE = "https://apps.bea.gov/api/data"
WAITS = (2, 4)        # the agency's service is often busy (HTTP 503) for a moment: ask twice more
KEEP_DAYS = 45        # a block without an answer keeps its last reading this long, with the day it was read
BLOCKS = ("gdp", "gdp_gdi", "gdp_contributions_pp", "corporate_profits", "pce_inflation", "income")


def bea_table(table, frequency):
    now = datetime.now(timezone.utc)
    years = ",".join(str(now.year - i) for i in range(3))
    params = {
        "UserID": API_KEY, "method": "GetData", "datasetname": "NIPA",
        "TableName": table, "Frequency": frequency, "Year": years, "ResultFormat": "json",
    }
    url = BASE + "?" + urllib.parse.urlencode(params)
    req = urllib.request.Request(url, headers={"User-Agent": "JustHodl/bea"})
    for wait in WAITS + (None,):
        try:
            with urllib.request.urlopen(req, timeout=40) as r:
                resp = json.loads(r.read())
            break
        except urllib.error.HTTPError as e:
            if e.code < 500 or wait is None:
                raise
            time.sleep(wait)
    return ((resp.get("BEAAPI", {}) or {}).get("Results", {}) or {}).get("Data", []) or []


def _num(v):
    try:
        return float(str(v).replace(",", ""))
    except Exception:
        return None


def line_series(data, match, exact=False):
    """period->value for LineDescription matching `match` (exact or substring, case-insensitive)."""
    m = match.lower()
    ser = {}
    for row in data:
        desc = (row.get("LineDescription") or "").strip().lower()
        if (desc == m) if exact else (m in desc):
            v = _num(row.get("DataValue"))
            if v is not None:
                ser[row.get("TimePeriod")] = v
    return ser


def bil(v):
    """BEA answers these tables in millions of dollars; the fields named _bil hold billions."""
    return None if v is None else round(v / 1000.0, 1)


def latest_and_yoy(ser):
    if not ser:
        return None, None, None
    periods = sorted(ser.keys())
    latest = periods[-1]
    val = ser[latest]
    yoy = None
    # match same month/quarter prior year
    if "M" in latest:
        y, m = latest.split("M"); prior = f"{int(y)-1}M{m}"
    elif "Q" in latest:
        y, q = latest.split("Q"); prior = f"{int(y)-1}Q{q}"
    else:
        prior = None
    if prior and prior in ser and ser[prior]:
        yoy = round((val / ser[prior] - 1) * 100, 2)
    return val, latest, yoy


def filled(block):
    return isinstance(block, dict) and any(v is not None for v in block.values())


def keep_last(out, last, now):
    """Blocks the agency did not answer today keep their last reading, named in _kept with the day it was read."""
    kept, before = {}, last.get("_kept") or {}
    for name in BLOCKS:
        old = last.get(name)
        if filled(out.get(name)) or not filled(old):
            continue
        read_on = before.get(name) or str(last.get("generated_at") or "")[:10]
        try:
            age = (now.date() - datetime.strptime(read_on, "%Y-%m-%d").date()).days
        except ValueError:
            continue
        if 0 <= age <= KEEP_DAYS:
            out[name], kept[name] = old, read_on
    out["_kept"] = kept
    return out


def lambda_handler(event=None, context=None):
    now = datetime.now(timezone.utc)
    if not API_KEY:
        S3.put_object(Bucket=BUCKET, Key=OUT_KEY,
                      Body=json.dumps({"generated_at": now.isoformat(), "error": "BEA_API_KEY not set"}).encode(),
                      ContentType="application/json")
        return {"ok": False, "error": "no key"}

    out = {"generated_at": now.isoformat(),
           "source": "U.S. Bureau of Economic Analysis API (apps.bea.gov) — direct, free",
           "gdp": {}, "pce_inflation": {}, "income": {}, "_error": None}
    errs = []

    # Real GDP % change (annualized), quarterly — T10701 line "Gross domestic product (GDP)"
    try:
        d = bea_table("T10701", "Q")
        val, per, _ = latest_and_yoy(line_series(d, "gross domestic product (gdp)", exact=True))
        out["gdp"] = {"real_gdp_qoq_saar_pct": val, "quarter": per,
                      "signal": ("STRONG" if val and val >= 3 else "SOLID" if val and val >= 2
                                 else "SOFT" if val and val >= 1 else "STALL" if val is not None else None)}
    except Exception as e:
        errs.append("gdp:" + str(e)[:80])

    # GDP-GDI gap (recession signal), growth composition, corporate profits
    try:
        d = bea_table("T10701", "Q")   # % change in real GDP & real GDI
        gpc, _, _ = latest_and_yoy(line_series(d, "gross domestic product (gdp)", exact=True))
        ipc, iq, _ = latest_and_yoy(line_series(d, "gross domestic income (gdi)", exact=True))
        gap = round(gpc - ipc, 2) if (gpc is not None and ipc is not None) else None
        out["gdp_gdi"] = {
            "real_gdp_pct": gpc, "real_gdi_pct": ipc, "gap_pct": gap, "quarter": iq,
            "signal": ("GDI weaker than GDP — income side softer, recession-risk tell" if gap is not None and gap > 1.0
                       else "GDI stronger than GDP — upside" if gap is not None and gap < -1.0
                       else "income & output aligned" if gap is not None else None),
        }
    except Exception as e:
        errs.append("gdp_gdi:" + str(e)[:70])
    try:
        d = bea_table("T10102", "Q")   # contributions to % change in real GDP (percentage points)
        comp = {}
        for key, lbl in [("consumption", "personal consumption expenditures"),
                         ("investment", "gross private domestic investment"),
                         ("net_exports", "net exports of goods and services"),
                         ("government", "government consumption expenditures and gross investment")]:
            v, _, _ = latest_and_yoy(line_series(d, lbl, exact=True))
            comp[key] = v
        out["gdp_contributions_pp"] = comp
    except Exception as e:
        errs.append("contrib:" + str(e)[:70])
    try:
        d = bea_table("T11200", "Q")   # corporate profits
        cv, cq, cy = latest_and_yoy(line_series(d, "corporate profits with iva and ccadj", exact=True))
        out["corporate_profits"] = {"level_bil": bil(cv), "yoy_pct": cy, "quarter": cq}
    except Exception as e:
        errs.append("profits:" + str(e)[:70])

    # PCE price index + core PCE (the Fed's gauge) — T20804 monthly index levels -> YoY
    try:
        d = bea_table("T20804", "M")
        headline = line_series(d, "personal consumption expenditures")
        core = line_series(d, "excluding food and energy")
        hv, hp, hy = latest_and_yoy(headline)
        cv, cp, cy = latest_and_yoy(core)
        out["pce_inflation"] = {
            "pce_yoy_pct": hy, "pce_index": hv, "month": hp,
            "core_pce_yoy_pct": cy, "core_pce_index": cv,
            "vs_fed_target_bps": round((cy - 2.0) * 100) if cy is not None else None,
            "read": ("ABOVE TARGET" if cy and cy > 2.3 else "NEAR TARGET" if cy is not None else None),
        }
    except Exception as e:
        errs.append("pce:" + str(e)[:80])

    # Personal income, DPI, PCE, saving rate — T20600 monthly (exact line match)
    try:
        d = bea_table("T20600", "M")
        pi = line_series(d, "personal income", exact=True)
        dpi = line_series(d, "equals: disposable personal income", exact=True)
        pce = line_series(d, "personal consumption expenditures", exact=True)
        sav = line_series(d, "percentage of disposable personal income")
        piv, pip, piy = latest_and_yoy(pi)
        pcev, pcep, pcey = latest_and_yoy(pce)
        sv, sp, _ = latest_and_yoy(sav)
        out["income"] = {"personal_income_bil": bil(piv), "personal_income_yoy_pct": piy,
                         "disposable_income_bil": bil(latest_and_yoy(dpi)[0]),
                         "pce_level_bil": bil(pcev), "pce_yoy_pct": pcey,
                         "saving_rate_pct": sv, "month": pip or sp}
    except Exception as e:
        errs.append("income:" + str(e)[:80])

    try:
        last = json.loads(S3.get_object(Bucket=BUCKET, Key=OUT_KEY)["Body"].read())
    except Exception:
        last = {}
    keep_last(out, last, now)
    out["_error"] = "; ".join(errs) or None
    out["_blocks_live"] = sum([bool(out["gdp"].get("real_gdp_qoq_saar_pct") is not None),
                               bool(out["pce_inflation"].get("core_pce_yoy_pct") is not None),
                               bool(out["income"].get("saving_rate_pct") is not None)])
    S3.put_object(Bucket=BUCKET, Key=OUT_KEY, Body=json.dumps(out, default=str).encode(),
                  ContentType="application/json", CacheControl="max-age=3600")
    return {"ok": True, "blocks_live": out["_blocks_live"]}

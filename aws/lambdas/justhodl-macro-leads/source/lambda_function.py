"""
justhodl-macro-leads — the free MacroMicro-style leading indicators missing from
the fleet, pulled straight from their public origins (no MacroMicro paywall):

  1. Copper/Gold ratio  — leads US 10Y yield & the risk/growth regime (FMP metals,
     FRED copper fallback). Also reports the ratio's 1y z-score + level vs DGS10.
  2. Gold/Silver ratio  — risk-off / inflation-regime tell (FMP metals).
  3. Rate-cut diffusion — Net % of central banks whose last move was a cut
     (BIS CBPOL policy-rate dataset, ~38 CBs) → global monetary-regime breadth.
  4. Geopolitical Risk Index (GPR) — Caldara & Iacoviello (matteoiacoviello.com).
  5. US Heavy Truck Sales — FRED HTRUCKSSAAR, the >1y S&P-reversal lead.

Every block is independently try/except'd — partial data still ships. Writes
data/macro-leads.json. Real data only; a block that can't fetch reports null,
never fake.
"""
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass

try:  # bank-first FMP (aws/shared/fmp_bankfirst): /stable answered from the warehouse banks when fresh, else live
    from fmp_bankfirst import install as _fmp_bankfirst_install
    _fmp_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass
import os
import json
import time
import io
import statistics
import urllib.request
from datetime import datetime, timezone

import boto3
from botocore.config import Config

S3 = boto3.client("s3", region_name="us-east-1", config=Config(
    connect_timeout=4, read_timeout=8, retries={"max_attempts": 1}))
BUCKET = "justhodl-dashboard-live"
OUT_KEY = "data/macro-leads.json"
FRED_KEY = os.environ.get("FRED_API_KEY", "")
FMP_KEY = os.environ.get("FMP_KEY", "") or os.environ.get("FMP_API_KEY", "")
UA = {"User-Agent": "Mozilla/5.0 (JustHodl macro-leads)"}


def _get(url, timeout=30, headers=None):
    req = urllib.request.Request(url, headers=headers or UA)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def fred_series(sid, obs=800):
    """Return [(date, value)] ascending — the most-RECENT `obs` observations."""
    url = ("https://api.stlouisfed.org/fred/series/observations"
           "?series_id=%s&api_key=%s&file_type=json&sort_order=desc&limit=%d" % (sid, FRED_KEY, obs))
    d = json.loads(_get(url))
    out = []
    for o in d.get("observations", []):
        v = o.get("value")
        if v not in (".", "", None):
            try:
                out.append((o["date"], float(v)))
            except Exception:
                pass
    out.sort()  # oldest -> newest
    return out


def fmp_hist(symbol, days=400):
    """FMP /stable historical daily close for a commodity/metal symbol."""
    url = "https://financialmodelingprep.com/stable/historical-price-eod/full?symbol=%s&apikey=%s" % (symbol, FMP_KEY)
    d = json.loads(_get(url))
    rows = d if isinstance(d, list) else d.get("historical", [])
    out = []
    for r in rows[:days]:
        try:
            out.append((r.get("date"), float(r.get("close") or r.get("price"))))
        except Exception:
            pass
    out.sort()
    return out


def zscore(series_vals):
    if len(series_vals) < 30:
        return None
    window = series_vals[-252:] if len(series_vals) >= 252 else series_vals
    mu = statistics.mean(window)
    sd = statistics.pstdev(window) or 1e-9
    return round((series_vals[-1] - mu) / sd, 2)


def _yahoo(symbol, rng="2y"):
    """Free daily closes from Yahoo chart API. Returns [(date, close)] ascending."""
    url = "https://query1.finance.yahoo.com/v8/finance/chart/%s?interval=1d&range=%s" % (symbol, rng)
    d = json.loads(_get(url, timeout=30))
    res = d["chart"]["result"][0]
    ts = res["timestamp"]
    closes = res["indicators"]["quote"][0]["close"]
    out = []
    for t, c in zip(ts, closes):
        if c is not None:
            out.append((datetime.utcfromtimestamp(t).strftime("%Y-%m-%d"), float(c)))
    return out


def stooq(symbol, days=500):
    """Fallback slot (Stooq blocks Lambda): route to Yahoo with mapped futures symbols."""
    ymap = {"gc.f": "GC=F", "si.f": "SI=F", "hg.f": "HG=F", "cl.f": "CL=F", "^spx": "%5EGSPC"}
    try:
        r = _yahoo(ymap.get(symbol.lower(), symbol))
        return r[-days:] if r else []
    except Exception:
        return []



def _metal(yahoo_sym, stooq_sym):
    for fn in (lambda: _yahoo(yahoo_sym), lambda: stooq(stooq_sym)):
        try:
            r = fn()
            if r and len(r) > 30:
                return r
        except Exception:
            continue
    return []


def block_metal_ratios():
    """Copper/Gold + Gold/Silver ratios (Yahoo futures, stooq fallback)."""
    out = {}
    try:
        gold = dict(_metal("GC=F", "xauusd"))
        silver = dict(_metal("SI=F", "xagusd"))
        copper = dict(_metal("HG=F", "hg.f"))
        dcg = sorted(set(gold) & set(copper))
        cg = [(d, copper[d] / gold[d]) for d in dcg if gold[d]]
        dgs = sorted(set(gold) & set(silver))
        gs = [(d, gold[d] / silver[d]) for d in dgs if silver[d]]
        if cg:
            vals = [v for _, v in cg]
            out["copper_gold"] = {"ratio": round(cg[-1][1], 6), "z_1y": zscore(vals),
                                  "asof": cg[-1][0], "n": len(cg),
                                  "note": "rising copper/gold = pro-cyclical, leads 10Y yields up"}
        if gs:
            vals = [v for _, v in gs]
            out["gold_silver"] = {"ratio": round(gs[-1][1], 3), "z_1y": zscore(vals),
                                  "asof": gs[-1][0], "n": len(gs),
                                  "note": "high gold/silver = risk-off / deflation lean"}
        if not cg and not gs:
            out["error"] = "metals sources unavailable from Lambda IP"
    except Exception as e:
        out["error"] = str(e)[:150]
    return out


def block_rate_cut_diffusion():
    """Net % of central banks whose last policy move was a cut, from FRED's
    consistent 'Immediate Rates: Central Bank Rates' (IRSTCB01{cc}M156N) series."""
    countries = {"US": "US", "Euro area": "EZ", "Japan": "JP", "UK": "GB", "Canada": "CA",
                 "Australia": "AU", "Switzerland": "CH", "Sweden": "SE", "Norway": "NO",
                 "Korea": "KR", "Mexico": "MX", "Brazil": "BR", "India": "IN", "China": "CN",
                 "S.Africa": "ZA", "Poland": "PL", "Turkey": "TR", "Indonesia": "ID",
                 "N.Zealand": "NZ", "Chile": "CL"}
    cutting = hiking = held = 0
    detail = {}
    for name, cc in countries.items():
        try:
            s = fred_series("IRSTCB01%sM156N" % cc, 60)
            if len(s) < 4:
                continue
            recent = [v for _, v in s][-13:]  # ~1y of monthly obs
            last = recent[-1]
            prev = None
            for v in reversed(recent[:-1]):
                if abs(v - last) > 0.02:
                    prev = v
                    break
            if prev is None:
                held += 1; detail[name] = "hold"
            elif last < prev:
                cutting += 1; detail[name] = "cut"
            else:
                hiking += 1; detail[name] = "hike"
        except Exception:
            continue
    n = cutting + hiking + held
    if not n:
        return {"error": "no central-bank rate series fetched"}
    return {"n_central_banks": n, "cutting": cutting, "hiking": hiking, "holding": held,
            "net_pct_cutting": round(100.0 * (cutting - hiking) / n, 1),
            "regime": ("EASING" if cutting > hiking else "TIGHTENING" if hiking > cutting else "ON_HOLD"),
            "by_country": detail,
            "note": "net % of central banks whose last move was a cut minus hike — global monetary breadth"}


def block_gpr():
    """Geopolitical Risk Index — Caldara & Iacoviello monthly."""
    try:
        raw = _get("https://www.matteoiacoviello.com/gpr_files/data_gpr_export.xls", timeout=45)
        try:
            import xlrd  # vendored in some builds
            wb = xlrd.open_workbook(file_contents=raw)
            sh = wb.sheet_0() if hasattr(wb, "sheet_0") else wb.sheet_by_index(0)
            hdr = [str(sh.cell_value(0, c)).strip().upper() for c in range(sh.ncols)]
            ci = hdr.index("GPR") if "GPR" in hdr else 1
            di = hdr.index("MONTH") if "MONTH" in hdr else 0
            rows = []
            for r in range(1, sh.nrows):
                try:
                    rows.append((sh.cell_value(r, di), float(sh.cell_value(r, ci))))
                except Exception:
                    pass
            if rows:
                vals = [v for _, v in rows]
                return {"gpr": round(rows[-1][1], 1), "z_5y": zscore(vals[-60:] + [vals[-1]]) if len(vals) > 60 else None,
                        "n": len(rows), "note": "Caldara-Iacoviello Geopolitical Risk Index"}
        except ImportError:
            return {"error": "xlrd not bundled — add to this engine's build to enable GPR"}
        return {"error": "GPR parse produced no rows"}
    except Exception as e:
        return {"error": str(e)[:150]}


def block_heavy_truck():
    """US Heavy Truck Sales — >1y lead on S&P reversals (FRED HTRUCKSSAAR)."""
    try:
        s = fred_series("HTRUCKSSAAR", 240)
        if not s:
            return {"error": "no data"}
        last = s[-1]
        yoy = None
        if len(s) >= 13:
            prev = s[-13][1]
            if prev:
                yoy = round(100.0 * (last[1] - prev) / prev, 1)
        vals = [v for _, v in s]
        return {"saar_millions": round(last[1], 3), "asof": last[0], "yoy_pct": yoy,
                "z_1y": zscore(vals), "note": "peaks tend to lead S&P 500 downturns by 12-18 months"}
    except Exception as e:
        return {"error": str(e)[:120]}


def block_freight():
    """Freight & trucking activity — the real economy's goods-movement pulse and a
    lead on industrial production. Cass Freight Index (shipments), BTS Freight TSI,
    rail intermodal, and truck tonnage — all free on FRED."""
    defs = {
        "cass_shipments": ("FRGSHPUSM649NCIS", "Cass Freight Index — Shipments"),
        "bts_freight_tsi": ("TSIFRGHT", "BTS Freight Transportation Services Index"),
        "rail_intermodal": ("RAILFRTINTERMODAL", "Rail Intermodal Traffic"),
        "truck_tonnage": ("TRUCKD11", "Truck freight index (D11)"),
    }
    out = {}
    yoys = []
    for k, (sid, lbl) in defs.items():
        try:
            s = fred_series(sid, 40)
            if not s:
                out[k] = {"error": "no data"}
                continue
            last = s[-1]
            yoy = round(100.0 * (last[1] - s[-13][1]) / s[-13][1], 2) if len(s) >= 13 and s[-13][1] else None
            out[k] = {"value": round(last[1], 2), "asof": last[0], "yoy_pct": yoy, "label": lbl}
            if yoy is not None:
                yoys.append(yoy)
        except Exception as e:
            out[k] = {"error": str(e)[:80]}
    if yoys:
        comp = round(sum(yoys) / len(yoys), 2)
        out["composite"] = {
            "avg_yoy_pct": comp, "n": len(yoys),
            "read": ("EXPANDING" if comp > 1.5 else "SOFT / FLAT" if comp > -1.5 else "CONTRACTING (freight recession)"),
            "note": "mean YoY across Cass / BTS / rail / truck — real-economy goods-movement pulse, leads industrial activity",
        }
    return out


def handler(event=None, context=None):
    now = datetime.now(timezone.utc)
    out = {
        "generated_at": now.isoformat(),
        "source": "public origins (FRED / FMP / BIS / matteoiacoviello) — not MacroMicro API",
        "copper_gold_silver": block_metal_ratios(),
        "rate_cut_diffusion": block_rate_cut_diffusion(),
        "geopolitical_risk": block_gpr(),
        "heavy_truck_sales": block_heavy_truck(),
        "freight_activity": block_freight(),
    }
    populated = [k for k in ("copper_gold_silver", "rate_cut_diffusion", "geopolitical_risk",
                             "heavy_truck_sales", "freight_activity")
                 if isinstance(out[k], dict) and not out[k].get("error") and out[k]]
    out["_populated"] = populated
    S3.put_object(Bucket=BUCKET, Key=OUT_KEY, Body=json.dumps(out, default=str).encode(),
                  ContentType="application/json", CacheControl="max-age=3600")
    return {"ok": True, "populated": populated}


def _legacy_lambda_handler(event=None, context=None):
    return handler(event, context)


def lambda_handler(event=None, context=None):
    """Capture every original source and publish exact monthly research."""
    import sys
    from macro_store import run
    return run(sys.modules[__name__], event, context)

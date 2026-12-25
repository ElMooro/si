"""
justhodl-treasury-noise — TREASURY CURVE DISLOCATION & FUNDING STRESS
═════════════════════════════════════════════════════════════════════════════════
In the spirit of Hu-Pan-Wang (2013) "noise": when arbitrage capital is scarce,
the Treasury curve develops dislocations a smooth model can't fit, and funding
markets tighten. A faithful HPW measure needs daily secondary yields for hundreds
of individual CUSIPs (no free source). This engine builds the free, honest proxy:

  1. CURVE NOISE — fit a Nelson-Siegel curve (grid-τ + OLS, no scipy) to the daily
     CMT par yields (DGS1MO…DGS30) and take the RMS residual (bps). The CMT curve
     is pre-smoothed, so this is COARSER than bond-level HPW — but it still spikes
     in genuine dislocations (e.g. the Mar-2023 SVB front-end hump: 1mo 4.62 <
     3mo 4.87 > 1y 4.30). Percentile-ranked vs ~2.5y history.
  2. FUNDING STRESS — bill-SOFR spread (3M T-bill secondary − SOFR). Bills bid far
     below repo = flight-to-quality / collateral scarcity. Percentile-ranked.

Composite treasury_stress 0-100 + regime CALM/WATCH/ELEVATED/STRESSED. This is a
RISK/REGIME signal — it feeds the crisis composites/canaries, not stock-picking.

HONEST SCOPE: a documented PROXY for HPW noise (CMT-based), not the full bond-level
measure. Combined with MOVE (separate engine) it covers Treasury-market systemic stress.
"""
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
try:  # the site's sign-in door (aws/shared/jh_pass): our own addresses are told who is asking
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001 - never blocks the engine
    pass
import json
import os
import time
import math
import urllib.request
from datetime import date, datetime, timedelta, timezone

import boto3
from managed_secret import managed_secret  # audit 2026-09-08 INST-06: no literal credentials

REGION = "us-east-1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
OUT_KEY = "data/treasury-noise.json"
HIST_KEY = "data/treasury-noise-history.json"
FRED_KEY = managed_secret(('FRED_KEY', 'FRED_API_KEY'), ("/justhodl/fred/api-key",))
S3 = boto3.client("s3", region_name=REGION)

CMT = [("DGS1MO", 1 / 12), ("DGS3MO", 0.25), ("DGS6MO", 0.5), ("DGS1", 1.0),
       ("DGS2", 2.0), ("DGS3", 3.0), ("DGS5", 5.0), ("DGS7", 7.0),
       ("DGS10", 10.0), ("DGS20", 20.0), ("DGS30", 30.0)]
# Fit on liquid benchmarks only. EXCLUDE 20Y (structurally cheap kink no 3-factor
# Nelson-Siegel can fit → dominates RMS and masks genuine dislocation) and 1MO
# (driven by bill-supply / debt-ceiling technicals, not curve stress).
FIT_CMT = [(s, m) for s, m in CMT if s not in ("DGS1MO", "DGS20")]


RESOLVER = "https://justhodl-data-proxy.raafouis.workers.dev/series?id=fred:"


def _fred_direct(sid, start):
    url = (f"https://api.stlouisfed.org/fred/series/observations?series_id={sid}"
           f"&api_key={FRED_KEY}&file_type=json&observation_start={start}&sort_order=asc")
    with urllib.request.urlopen(url, timeout=30) as r:
        obs = json.loads(r.read()).get("observations", [])
    return {o["date"]: float(o["value"]) for o in obs if o.get("value") not in (None, ".", "")}


def _fred_resolver(sid, start):
    """The fleet's FRED warehouse (data proxy): the same series when api.stlouisfed.org answers 500 (ops 7547)."""
    req = urllib.request.Request(RESOLVER + sid, headers={"User-Agent": "justhodl-treasury-noise"})
    with urllib.request.urlopen(req, timeout=30) as r:
        obs = json.loads(r.read()).get("obs") or []
    out = {}
    for row in obs:
        try:
            d, v = str(row[0])[:10], float(row[1])
        except (TypeError, ValueError, IndexError):
            continue
        if d >= start and math.isfinite(v):
            out[d] = v
    return out


def fred_series(sid, start, sleep=time.sleep):
    """FRED asked up to three times, then the fleet's warehouse: one 500 from FRED used to blank the whole engine
    (2026-12-08..11 every run wrote ok:false and the page showed "No data yet")."""
    for attempt in range(3):
        try:
            got = _fred_direct(sid, start)
            if got:
                return got
        except Exception as e:  # noqa: BLE001
            print(f"[treasury-noise] FRED {sid} try {attempt + 1} fail: {str(e)[:80]}")
        if attempt < 2:
            sleep(2 + 3 * attempt)
    try:
        got = _fred_resolver(sid, start)
        if got:
            print(f"[treasury-noise] {sid} from the FRED warehouse ({len(got)} obs)")
        return got
    except Exception as e:  # noqa: BLE001
        print(f"[treasury-noise] warehouse {sid} fail: {str(e)[:80]}")
        return {}


def ns_loadings(m, tau):
    x = m / tau
    if x < 1e-6:
        return (1.0, 1.0, 0.0)
    e = math.exp(-x)
    l1 = (1 - e) / x
    return (1.0, l1, l1 - e)


def ols3(X, y):
    """Solve 3x3 normal equations (X'X)b = X'y via Gaussian elimination."""
    n = len(y)
    A = [[0.0] * 3 for _ in range(3)]
    b = [0.0] * 3
    for i in range(n):
        xi = X[i]
        for r in range(3):
            b[r] += xi[r] * y[i]
            for c in range(3):
                A[r][c] += xi[r] * xi[c]
    # Gaussian elimination with partial pivot
    M = [A[r][:] + [b[r]] for r in range(3)]
    for col in range(3):
        piv = max(range(col, 3), key=lambda r: abs(M[r][col]))
        if abs(M[piv][col]) < 1e-12:
            return None
        M[col], M[piv] = M[piv], M[col]
        pv = M[col][col]
        M[col] = [v / pv for v in M[col]]
        for r in range(3):
            if r != col:
                f = M[r][col]
                M[r] = [M[r][k] - f * M[col][k] for k in range(4)]
    return [M[r][3] for r in range(3)]


def fit_ns_rms(maturities, yields):
    """Nelson-Siegel fit: grid-search tau, OLS betas; return RMS residual in yield pts."""
    best = None
    tau = 0.3
    while tau <= 6.0:
        X = [ns_loadings(m, tau) for m in maturities]
        beta = ols3(X, yields)
        if beta is not None:
            resid = [yields[i] - sum(beta[k] * X[i][k] for k in range(3)) for i in range(len(yields))]
            rms = math.sqrt(sum(r * r for r in resid) / len(resid))
            if best is None or rms < best:
                best = rms
        tau += 0.1
    return best


def pctile(series, val):
    s = [x for x in series if x is not None]
    if not s or val is None:
        return None
    return round(sum(1 for x in s if x <= val) / len(s) * 100, 1)


def lambda_handler(event=None, context=None):
    t0 = time.time()
    start = (date.today() - timedelta(days=950)).isoformat()
    cmt_data = {sid: fred_series(sid, start) for sid, _ in CMT}
    dtb3 = fred_series("DTB3", start)
    sofr = fred_series("SOFR", start)
    dff = fred_series("DFF", start)          # effective fed funds (unsecured o/n)
    cp3m = fred_series("DCPN3M", start)      # 3M AA nonfinancial commercial paper

    # common dates with a full (fit-set) CMT curve
    dates = sorted(set.intersection(*[set(cmt_data[sid].keys()) for sid, _ in FIT_CMT])) if all(cmt_data[sid] for sid, _ in FIT_CMT) else []
    noise_series = []   # (date, rms_bps)
    mats = [m for _, m in FIT_CMT]
    for d in dates:
        ys = [cmt_data[sid][d] for sid, _ in FIT_CMT]
        rms = fit_ns_rms(mats, ys)
        if rms is not None:
            noise_series.append((d, round(rms * 100, 3)))   # bps

    if not noise_series:
        missing = [sid for sid, _ in FIT_CMT if not cmt_data[sid]]
        failed = {"at": datetime.now(timezone.utc).isoformat(), "error": "no CMT data", "missing": missing}
        try:      # the last good reading stays on the page, marked with the failed attempt (ops 7547)
            prev = json.loads(S3.get_object(Bucket=BUCKET, Key=OUT_KEY)["Body"].read())
        except Exception:  # noqa: BLE001
            prev = None
        if isinstance(prev, dict) and prev.get("ok"):
            prev["last_failed_attempt"] = failed
            doc = prev
        else:
            doc = {"engine": "justhodl-treasury-noise", "ok": False, "error": "no CMT data", "missing": missing,
                   "generated_at": failed["at"]}
        S3.put_object(Bucket=BUCKET, Key=OUT_KEY, Body=json.dumps(doc).encode(), ContentType="application/json")
        return {"statusCode": 200, "body": json.dumps({"ok": False, "missing": missing, "kept_last_good": doc is prev})}

    latest_date, latest_noise = noise_series[-1]
    noise_vals = [v for _, v in noise_series]
    noise_pct = pctile(noise_vals, latest_noise)
    mean_n = sum(noise_vals) / len(noise_vals)
    sd_n = math.sqrt(sum((v - mean_n) ** 2 for v in noise_vals) / len(noise_vals)) if len(noise_vals) > 1 else None
    noise_z = round((latest_noise - mean_n) / sd_n, 2) if sd_n else None

    # funding stress: bill - SOFR (bps), percentile of the NEGATIVE (more negative = more stress)
    # ── clean, stress-sensitive funding/liquidity spreads (the reliable signal) ──
    def spread_series(a, b):
        return [(d, round((a[d] - b[d]) * 100, 1)) for d in sorted(set(a) & set(b))]

    # bill−SOFR: bills bid below repo = flight-to-quality / collateral scarcity (stress = LOW/neg)
    bs = spread_series(dtb3, sofr)
    bill_sofr = bs[-1][1] if bs else None
    bill_sofr_stress = round(100 - pctile([v for _, v in bs], bill_sofr), 1) if bill_sofr is not None else None
    # SOFR−EFFR: secured repo over unsecured funds = repo squeeze (stress = HIGH)
    se = spread_series(sofr, dff)
    sofr_effr = se[-1][1] if se else None
    sofr_effr_stress = pctile([v for _, v in se], sofr_effr) if sofr_effr is not None else None
    # CP−bill: commercial-paper premium over bills = credit/funding stress (stress = HIGH)
    cb = spread_series(cp3m, dtb3)
    cp_bill = cb[-1][1] if cb else None
    cp_bill_stress = pctile([v for _, v in cb], cp_bill) if cp_bill is not None else None

    fparts = [p for p in (bill_sofr_stress, sofr_effr_stress, cp_bill_stress) if p is not None]
    funding_stress = round(sum(fparts) / len(fparts), 1) if fparts else None

    # composite = funding stress (clean). curve-noise is a labeled DIAGNOSTIC ONLY (drift-prone
    # on CMT — it tracks curve-shape regime, not arbitrage scarcity — so it is NOT in the score).
    treasury_stress = funding_stress
    if treasury_stress is None:
        regime = "n/a"
    elif treasury_stress >= 80:
        regime = "STRESSED"
    elif treasury_stress >= 60:
        regime = "ELEVATED"
    elif treasury_stress >= 40:
        regime = "WATCH"
    else:
        regime = "CALM"
    fund_spread = bill_sofr  # back-compat field

    # accrue history (light; FRED is the real history but keep a trail)
    try:
        hist = json.loads(S3.get_object(Bucket=BUCKET, Key=HIST_KEY)["Body"].read())
    except Exception:
        hist = []
    hist = [r for r in hist if r.get("date") != "2026-06-17"]   # its 65.0 came from the method before v1.2; the same spreads score 14.9
    if not hist or hist[-1].get("date") != latest_date:
        hist.append({"date": latest_date, "noise_bps": latest_noise,
                     "noise_pct": noise_pct, "fund_spread_bps": fund_spread,
                     "treasury_stress": treasury_stress})
    hist = hist[-520:]
    try:
        S3.put_object(Bucket=BUCKET, Key=HIST_KEY, Body=json.dumps(hist, default=str).encode(),
                      ContentType="application/json")
    except Exception as e:
        print(f"[treasury-noise] hist write fail: {e}")

    # recent noise trail for charting (last 60 obs)
    trail = [{"date": d, "noise_bps": v} for d, v in noise_series[-60:]]
    spike_days = sorted(noise_series, key=lambda x: x[1], reverse=True)[:5]

    payload = {
        "engine": "justhodl-treasury-noise", "version": "1.2.1", "ok": True,
        "generated_at": datetime.now(timezone.utc).isoformat(), "as_of_date": latest_date,
        "thesis": ("Treasury & funding stress: clean, stress-sensitive money-market spreads "
                   "(bill−SOFR flight-to-quality, SOFR−EFFR repo squeeze, CP−bill credit premium) "
                   "drive the score; a Nelson-Siegel curve-shape residual is reported as an "
                   "experimental diagnostic only. Rising funding tightness = arbitrage-capital "
                   "scarcity / collateral stress — a systemic canary."),
        "treasury_stress": treasury_stress, "regime": regime,
        "funding_stress": funding_stress,
        "spreads": {
            "bill_sofr_bps": bill_sofr, "bill_sofr_stress_pctile": bill_sofr_stress,
            "sofr_effr_bps": sofr_effr, "sofr_effr_stress_pctile": sofr_effr_stress,
            "cp_bill_bps": cp_bill, "cp_bill_stress_pctile": cp_bill_stress,
        },
        "curve_shape_diagnostic": {
            "ns_residual_bps": latest_noise, "pctile": noise_pct, "z": noise_z,
            "note": ("EXPERIMENTAL — NOT in the stress score. On CMT (pre-smoothed) the 3-factor "
                     "Nelson-Siegel residual tracks curve-SHAPE regime (e.g. front-end repricing "
                     "for Fed cuts), not arbitrage scarcity, so it drifts and is unreliable as a "
                     "stand-alone stress gauge. Faithful Hu-Pan-Wang noise needs per-CUSIP "
                     "secondary yields (no free source)."),
            "trail_60d": trail,
        },
        "bill_sofr_spread_bps": fund_spread,  # back-compat
        "interpretation": {
            "treasury_stress": "0-100 = average percentile of three funding spreads in their stress direction",
            "bill_sofr_bps": "3M T-bill − SOFR; deeply negative = bills bid in flight-to-quality / collateral scarcity",
            "sofr_effr_bps": "SOFR − effective fed funds; high = secured repo over unsecured = repo squeeze",
            "cp_bill_bps": "3M nonfinancial CP − 3M bill; high = credit/funding premium (the modern TED-spread)",
        },
        "data_source": "FRED: DTB3, SOFR, DFF (EFFR), DCPN3M, CMT (DGS) — funding spreads + Nelson-Siegel diagnostic",
        "caveats": [
            "Funding-spread composite is the reliable signal (these spreads genuinely spike in "
            "funding crises: Sep-2019 repo, Mar-2020, SVB).",
            "The Nelson-Siegel curve residual is intentionally EXCLUDED from the score — on CMT it "
            "is drift-prone (curve-shape regime, not stress). True Hu-Pan-Wang needs bond-level "
            "(per-CUSIP) yields, which have no free source.",
            "Risk/regime signal — feeds crisis composites/canaries, not stock selection. "
            "Percentiles vs ~2.5y FRED history, recomputed statelessly.",
        ],
        "elapsed_s": round(time.time() - t0, 1),
    }
    S3.put_object(Bucket=BUCKET, Key=OUT_KEY, Body=json.dumps(payload, default=str).encode(),
                  ContentType="application/json", CacheControl="public, max-age=3600")
    print(f"[treasury-noise] stress={treasury_stress} regime={regime} "
          f"bill_sofr={bill_sofr} sofr_effr={sofr_effr} cp_bill={cp_bill} "
          f"ns_diag={latest_noise}bps in {payload['elapsed_s']}s")
    return {"statusCode": 200, "body": json.dumps({
        "ok": True, "treasury_stress": treasury_stress, "regime": regime,
        "spreads": {"bill_sofr": bill_sofr, "sofr_effr": sofr_effr, "cp_bill": cp_bill},
        "ns_diagnostic_bps": latest_noise})}

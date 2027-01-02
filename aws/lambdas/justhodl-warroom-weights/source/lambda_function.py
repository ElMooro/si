#!/usr/bin/env python3
"""justhodl-warroom-weights -- EARNED per-mechanism barometer weights.

Khalid go 2026-07-09: "should we give more weight to some indicators than
others" -- answered with EVIDENCE, not opinion. For each of the 12 warroom
mechanisms this engine builds a long-history monthly proxy composite from
the same series families the mechanism watches, then event-studies it
against the platform's 8 curated crisis windows (same CRISES list the
plumbing aggregator charts):

  HIT      -- proxy stress crossed >=70th rolling percentile inside the
              6 months BEFORE the crisis onset (it LED);
  LEAD     -- how many months early the first crossing came;
  FALSE    -- >=70 crossings in months far from any crisis window.

raw score = hit_rate * (1 - clamped false-alarm penalty) + small lead
bonus; raws are normalised to mean 1 across the LEARNED set, then
SHRUNK 50% toward the equal prior and clamped to [0.6, 1.6] -- with only
8 events, heavy shrinkage is the honest statistical choice. Mechanisms
whose inputs cannot be reconstructed deep enough (sentinel live-states,
CFTC pre-history, factor style-ratios) keep weight 1.0, status
EQUAL_PRIOR, disclosed. Output: data/warroom-weights.json, consumed by
the warroom's 'earned' barometer view. Monthly schedule -- weights are
slow-moving by design. Real data only.
"""
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
try:  # the site's sign-in door (aws/shared/jh_pass): our own addresses are told who is asking
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001 - never blocks the engine
    pass

try:  # bank-first FMP (aws/shared/fmp_bankfirst): /stable answered from the warehouse banks when fresh, else live
    from fmp_bankfirst import install as _fmp_bankfirst_install
    _fmp_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass
import json
import os
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

import boto3
from managed_secret import managed_secret  # audit 2026-09-08 INST-06: no literal credentials

S3 = boto3.client("s3")
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
OUT_KEY = "data/warroom-weights.json"
FRED_KEY = (os.environ.get("FRED_API_KEY") or os.environ.get("FRED_KEY")
            or managed_secret(('FRED_API_KEY', 'FRED_KEY'), ("/justhodl/fred/api-key",)))
FMP = os.environ.get("FMP_KEY") or os.environ.get("FMP_API_KEY") or ""

CRISES = [
    ["1997-07", "1998-10", "Asian / LTCM"],
    ["2000-03", "2002-10", "Dot-com"],
    ["2007-08", "2009-06", "GFC"],
    ["2011-07", "2012-07", "Euro debt"],
    ["2015-08", "2016-02", "China / oil"],
    ["2020-02", "2020-05", "COVID"],
    ["2022-01", "2022-10", "Rate shock"],
    ["2023-03", "2023-05", "SVB / banks"],
]
LEAD_MONTHS = 6          # look-back window before onset
QUIET_BUFFER = 6         # months after window end still "excused"
CROSS = 70.0             # percentile threshold = "flashing"
ROLL = 36                # rolling percentile window, months

_LAST = [0.0]


def _shown(url):
    """A URL as it may appear in a log: nothing from the query string on (a key travels there)."""
    return str(url).split("?", 1)[0][:80]


def _get(url, timeout=25):
    for attempt in (0, 1):
        try:
            gap = time.time() - _LAST[0]
            if gap < 0.13:
                time.sleep(0.13 - gap)
            _LAST[0] = time.time()
            req = urllib.request.Request(url, headers={"User-Agent":
                                                       "justhodl-weights"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as he:
            if attempt == 0 and he.code in (429, 500, 502, 503):
                time.sleep(3)
                continue
            print("[weights] %s: %s" % (_shown(url), he))
            return None
        except Exception as e:
            if attempt == 0:
                time.sleep(2)
                continue
            print("[weights] %s: %s" % (_shown(url), type(e).__name__))
            return None


def fred_monthly(sid, start="1990-01-01"):
    """{'YYYY-MM': value} month-end sampled."""
    d = _get("https://api.stlouisfed.org/fred/series/observations"
             "?series_id=%s&api_key=%s&file_type=json&observation_start=%s"
             % (sid, FRED_KEY, start))
    out = {}
    for o in (d or {}).get("observations", []):
        v = o.get("value")
        if v in (".", "", None):
            continue
        out[o["date"][:7]] = float(v)     # last obs in month wins
    return out


def fmp_monthly(sym, start="1993-01-01"):
    d = _get("https://financialmodelingprep.com/stable/"
             "historical-price-eod/light?symbol=%s&from=%s&apikey=%s"
             % (sym, start, FMP), timeout=40)
    rows = d if isinstance(d, list) else (d or {}).get("historical") or []
    out = {}
    for r in sorted(rows, key=lambda x: x.get("date", "")):
        try:
            out[r["date"][:7]] = float(r.get("price") or r.get("close"))
        except (TypeError, ValueError, KeyError):
            continue
    return out


def s3_json(key):
    try:
        return json.loads(S3.get_object(Bucket=BUCKET,
                                        Key=key)["Body"].read())
    except Exception as e:
        print("[weights] s3 %s: %s" % (key, e))
        return {}


def months_axis(series_list):
    keys = set()
    for s in series_list:
        keys |= set(s.keys())
    return sorted(keys)


def roll_pctile(vals):
    """vals: list of (month, value) ascending -> {month: 0-100 pctile of
    trailing ROLL window}."""
    out = {}
    for i, (mth, v) in enumerate(vals):
        lo = max(0, i - ROLL + 1)
        win = [x for _, x in vals[lo:i + 1] if x is not None]
        if len(win) < 12 or v is None:
            continue
        out[mth] = 100.0 * sum(1 for x in win if x <= v) / len(win)
    return out


def series_stress(monthly, direction):
    vals = sorted(monthly.items())
    if direction == "fall":
        vals = [(m, -v) for m, v in vals]
    return roll_pctile(vals)


def mech_proxy(specs):
    """specs: list of {monthly: {...}, dir: rise|fall} -> mean stress per
    month across available series."""
    stresses = [series_stress(s["monthly"], s["dir"]) for s in specs]
    axis = months_axis(stresses)
    out = {}
    for m in axis:
        pts = [s[m] for s in stresses if m in s]
        if pts:
            out[m] = sum(pts) / len(pts)
    return out


def m_add(mth, k):
    y, m = int(mth[:4]), int(mth[5:7])
    m += k
    y += (m - 1) // 12
    m = (m - 1) % 12 + 1
    return "%04d-%02d" % (y, m)


def event_study(stress, lead_months=LEAD_MONTHS):
    if not stress:
        return None
    months = sorted(stress.keys())
    first, last = months[0], months[-1]
    hits, leads, covered = 0, [], 0
    excused = set()
    for c0, c1, _name in CRISES:
        for k in range(-lead_months, 1):
            excused.add(m_add(c0, k))
        cur = c0
        while cur <= m_add(c1, QUIET_BUFFER):
            excused.add(cur)
            cur = m_add(cur, 1)
    for c0, c1, name in CRISES:
        w0 = m_add(c0, -lead_months)
        if first > w0 or last < c0:
            continue                       # proxy doesn't span this event
        covered += 1
        cross_at = None
        cur = w0
        while cur <= c0:
            if stress.get(cur, 0) >= CROSS:
                cross_at = cur
                break
            cur = m_add(cur, 1)
        if cross_at:
            hits += 1
            y0, mo0 = int(c0[:4]), int(c0[5:7])
            y1, mo1 = int(cross_at[:4]), int(cross_at[5:7])
            leads.append((y0 - y1) * 12 + (mo0 - mo1))
    quiet = [m for m in months if m not in excused]
    fa = (sum(1 for m in quiet if stress[m] >= CROSS) / len(quiet)
          if quiet else 0.0)
    if not covered:
        return None
    hit_rate = hits / covered
    raw = hit_rate * (1 - min(fa * 3.0, 0.6)) \
        + (sum(leads) / len(leads) / 12.0 * 0.2 if leads else 0.0)
    return {"n_crises_covered": covered, "hits": hits,
            "hit_rate": round(hit_rate, 3),
            "mean_lead_months": (round(sum(leads) / len(leads), 1)
                                 if leads else None),
            "false_alarm_rate": round(fa, 3), "raw_score": round(raw, 4),
            "span": "%s -> %s" % (first, last)}


def spread(a, b):
    return {m: a[m] - b[m] for m in a if m in b}


def build_proxies():
    """mechanism -> (list of {monthly, dir}, note) or (None, why)."""
    P = {}
    t10y2 = fred_monthly("T10Y2Y", "1990-01-01")
    hy = fred_monthly("BAMLH0A0HYM2", "1996-12-01")
    claims = fred_monthly("IC4WSA", "1990-01-01")
    P["macro_grid"] = ([{"monthly": t10y2, "dir": "fall"},
                        {"monthly": hy, "dir": "rise"},
                        {"monthly": claims, "dir": "rise"}],
                       "T10Y2Y inversion + HY OAS + jobless claims")
    ted = fred_monthly("TEDRATE", "1990-01-01")
    fcp = fred_monthly("RIFSPPFAAD90NB", "1997-01-01")
    tb3 = fred_monthly("DTB3", "1990-01-01")
    dw = fred_monthly("WLCFLPCL", "2003-01-01")
    P["funding"] = ([{"monthly": ted, "dir": "rise"},
                     {"monthly": spread(fcp, tb3), "dir": "rise"},
                     {"monthly": dw, "dir": "rise"}],
                    "TED (to 2022) + fin CP-bill + discount window")
    P["vol"] = ([{"monthly": fred_monthly("VIXCLS", "1990-01-01"),
                  "dir": "rise"}], "VIX")
    dxy = fred_monthly("DTWEXBGS", "2006-01-01")
    dxy_old = fred_monthly("TWEXB", "1995-01-01")
    P["dollar"] = ([{"monthly": dxy, "dir": "rise"},
                    {"monthly": dxy_old, "dir": "rise"}],
                   "broad dollar (new + discontinued legacy)")
    ciss = s3_json("data/ciss-stress.json")
    comp_hist = None
    container = ciss.get("series") or ciss.get("indices") or ciss
    items = (container.values() if isinstance(container, dict)
             else container if isinstance(container, list) else [])
    for row in items:
        if isinstance(row, dict) and "Composite" in str(row.get("label")):
            pts = row.get("points") or row.get("history") or []
            comp_hist = {str(pt[0])[:7]: float(pt[1])
                         for pt in pts if pt and pt[1] is not None}
            break
    if comp_hist:
        P["ciss"] = ([{"monthly": comp_hist, "dir": "rise"}],
                     "ECB CISS composite (full history)")
    else:
        P["ciss"] = (None, "composite history not found in feed")
    spy = fmp_monthly("SPY", "1993-01-01") if FMP else {}
    if spy:
        mths = sorted(spy.keys())
        ddown, run = {}, None
        for m in mths:
            run = spy[m] if run is None else max(run, spy[m])
            ddown[m] = (run - spy[m]) / run * 100.0
        P["global_stress"] = ([{"monthly": ddown, "dir": "rise"}],
                              "SPY drawdown from running high (1993->)")
    else:
        P["global_stress"] = (None, "FMP key unavailable")
    eem = fmp_monthly("EEM", "2003-04-01") if FMP else {}
    if eem and spy:
        ratio = {m: eem[m] / spy[m] for m in eem if m in spy and spy[m]}
        P["leading_markets"] = ([{"monthly": ratio, "dir": "fall"}],
                                "EEM/SPY relative tape (2003->)")
    else:
        P["leading_markets"] = (None, "ETF history unavailable")
    ph = s3_json("data/plumbing-history.json")
    pl_specs = []
    POLAR = {"DRISCFLM": "rise", "UEMP27OV": "rise", "MCUMFN": "fall",
             "CASFRIW027SBOG": "rise", "RMFSL": "rise"}
    inds = ph.get("indicators")
    ind_items = (list(inds.items()) if isinstance(inds, dict) else
                 [(x.get("id"), x) for x in inds]
                 if isinstance(inds, list) else [])
    for iid, ind in ind_items:
        if not isinstance(ind, dict):
            continue
        if iid in POLAR and ind.get("history"):
            mon = {str(p[0])[:7]: float(p[1]) for p in ind["history"]
                   if p and p[1] is not None}
            if len(mon) > 60:
                pl_specs.append({"monthly": mon, "dir": POLAR[iid]})
    P["plumbing"] = ((pl_specs, "aggregator deep history: SLOOS spreads, "
                      "27wk+ unemployed, capacity (inv), foreign-bank "
                      "cash, retail MMF") if len(pl_specs) >= 3
                     else (None, "deep-history file too thin"))
    cust = fred_monthly("WMTSECL1", "2002-12-01")
    swpt = fred_monthly("SWPT", "2003-01-01")
    P["eurodollar"] = ([{"monthly": cust, "dir": "fall"},
                        {"monthly": swpt, "dir": "rise"}],
                       "foreign custody (inv) + Fed swap lines")
    iwf = fmp_monthly("IWF", "2000-08-01") if FMP else {}
    iwd = fmp_monthly("IWD", "2000-08-01") if FMP else {}
    iwm = fmp_monthly("IWM", "2000-08-01") if FMP else {}
    def _mom6(r):
        ms = sorted(r.keys())
        return {ms[i]: (r[ms[i]] / r[ms[i - 6]] - 1) * 100
                for i in range(6, len(ms)) if r[ms[i - 6]]}
    gv = {m: iwf[m] / iwd[m] for m in iwf if m in iwd and iwd[m]}
    sl = {m: iwm[m] / spy[m] for m in iwm if m in spy and spy[m]}
    if gv and sl:
        P["factor_regime"] = ([{"monthly": _mom6(gv), "dir": "fall"},
                               {"monthly": _mom6(sl), "dir": "fall"}],
                              "style-appetite 6m momentum: IWF/IWD + "
                              "IWM/SPY (2000->)")
    else:
        P["factor_regime"] = (None, "style ETF history unavailable")
    cftc_specs = []
    for code, nm in (("13874A", "E-mini S&P"), ("043602", "10Y note"),
                     ("088691", "Gold"), ("067651", "WTI crude")):
        rows = _get("https://publicreporting.cftc.gov/resource/"
                    "6dca-aqww.json?cftc_contract_market_code=%s"
                    "&$select=report_date_as_yyyy_mm_dd,"
                    "noncomm_positions_long_all,"
                    "noncomm_positions_short_all,open_interest_all"
                    "&$order=report_date_as_yyyy_mm_dd&$limit=50000"
                    % code, timeout=45) or []
        mon = {}
        for r in rows:
            try:
                oi = float(r["open_interest_all"])
                if oi <= 0:
                    continue
                net = (float(r["noncomm_positions_long_all"])
                       - float(r["noncomm_positions_short_all"]))
                mon[r["report_date_as_yyyy_mm_dd"][:7]] = abs(net / oi)
            except (KeyError, TypeError, ValueError):
                continue
        if len(mon) > 120:
            cftc_specs.append({"monthly": mon, "dir": "rise"})
        print("[weights] cftc %s (%s): %d months" % (nm, code, len(mon)))
    P["cftc"] = ((cftc_specs, "|net spec / OI| crowding: ES, ZN, GC, CL "
                  "via CFTC public API (1995->)") if len(cftc_specs) >= 3
                 else (None, "socrata history unavailable"))
    P["alerts"] = (None, "live-state sentinel has no reconstructable "
                         "history -- equal prior (structural)")
    return P


MECH_STRESS = {}


def lambda_handler(event=None, context=None):
    started = time.time()
    MECH_STRESS.clear()
    proxies = build_proxies()
    mech, raws = {}, {}
    for key, (specs, note) in proxies.items():
        if not specs:
            mech[key] = {"status": "EQUAL_PRIOR", "weight": 1.0,
                         "note": note}
            continue
        stress = mech_proxy(specs)
        horizons = {}
        for hz in (3, 6, 12):
            r = event_study(stress, lead_months=hz)
            if r:
                horizons[hz] = r
        if not horizons or max(h["n_crises_covered"]
                               for h in horizons.values()) < 3:
            mech[key] = {"status": "EQUAL_PRIOR", "weight": 1.0,
                         "note": note + " -- <3 crises covered"}
            continue
        best_hz = max(horizons, key=lambda hz:
                      horizons[hz]["raw_score"])
        es = dict(horizons[best_hz])
        es["status"] = "LEARNED"
        es["note"] = note
        es["best_horizon_months"] = best_hz
        es["horizons"] = {str(hz): {kk: h[kk] for kk in
                          ("hit_rate", "mean_lead_months",
                           "false_alarm_rate", "raw_score",
                           "n_crises_covered")}
                          for hz, h in horizons.items()}
        mech[key] = es
        raws[key] = es["raw_score"]
        MECH_STRESS[key] = stress
    if raws:
        mean_raw = sum(raws.values()) / len(raws)
        for key, r in raws.items():
            norm = r / mean_raw if mean_raw else 1.0
            w = 0.5 * 1.0 + 0.5 * norm          # 50% shrink to equal
            mech[key]["weight"] = round(max(0.6, min(1.6, w)), 3)
            mech[key]["weight_prenorm"] = round(norm, 3)
    # ── historical replay (item 1): proxy-based monthly composite,
    # equal-per-mechanism AND earned-weighted, 1996-> with crisis shading
    # data. Honest label: PROXY replay -- the live normalizers differ,
    # this shows how these mechanism composites would have read.
    axis = months_axis(list(MECH_STRESS.values())) if MECH_STRESS else []
    axis = [m for m in axis if m >= "1996-01"]
    replay_eq, replay_ew = [], []
    for mo in axis:
        pts, wpts, wsum = [], 0.0, 0.0
        for mk, st in MECH_STRESS.items():
            v = st.get(mo)
            if v is None:
                continue
            pts.append(v)
            w = mech.get(mk, {}).get("weight", 1.0)
            wpts += w * v
            wsum += w
        replay_eq.append(round(sum(pts) / len(pts), 1) if pts else None)
        replay_ew.append(round(wpts / wsum, 1) if wsum else None)
    replay = {"months": axis, "equal": replay_eq, "earned": replay_ew,
              "crises": CRISES,
              "note": "PROXY replay: monthly mechanism proxies (same "
                      "series as the event study) composited with "
                      "today's weights -- shows how the barometer "
                      "framework would have read; live normalizers "
                      "differ in detail."}
    S3.put_object(Bucket=BUCKET, Key="data/warroom-replay.json",
                  Body=json.dumps(replay).encode(),
                  ContentType="application/json",
                  CacheControl="max-age=3600")
    out = {"engine": "justhodl-warroom-weights", "schema": "1.1",
           "generated_at": datetime.now(timezone.utc).isoformat(),
           "method": ("Per-mechanism monthly proxy (rolling %dm "
                      "percentile) event-studied vs %d curated crisis "
                      "windows; hit = >=%dth pct inside %dmo before "
                      "onset; raw = hit_rate*(1-false-alarm penalty)+"
                      "lead bonus; weights = 0.5*equal + 0.5*normalised "
                      "raw, clamped [0.6,1.6]. Mechanisms without deep "
                      "history keep 1.0 (EQUAL_PRIOR)."
                      % (ROLL, len(CRISES), int(CROSS), LEAD_MONTHS)),
           "crises": CRISES,
           "n_learned": sum(1 for v in mech.values()
                            if v.get("status") == "LEARNED"),
           "mechanisms": mech,
           "duration_s": round(time.time() - started, 1),
           "disclaimer": "Weights are evidence-shrunk estimates from 8 "
                         "events; not advice."}
    S3.put_object(Bucket=BUCKET, Key=OUT_KEY,
                  Body=json.dumps(out, indent=1).encode(),
                  ContentType="application/json",
                  CacheControl="max-age=3600")
    print("[weights] wrote %s: %d learned / %d mechanisms"
          % (OUT_KEY, out["n_learned"], len(mech)))
    return {"ok": True, "n_learned": out["n_learned"],
            "weights": {k: v.get("weight") for k, v in mech.items()}}


# ── 2.0 (2026-11-27): the canaries' own record, beside the proxy study above ──────────────────────────────────────────
# Khalid: "test it against historical data to calibrate it". The study above weighs twelve mechanisms on stand-in
# series against eight hand-picked windows. The record (canary_record.py, read and written by record_io.py) rebuilds
# every canary whose series the warehouse holds, month by month with its engine's own rule, and counts what the
# S&P 500 did next. Both run on the monthly schedule; either failing leaves the other's document as it was.
VERSION = "2.0.0"
_proxy_study = lambda_handler


def lambda_handler(event=None, context=None):
    """{"dry_run": true} builds the record and writes nothing (the proxy study is skipped);
    {"record_only": true} publishes the record alone."""
    event = event if isinstance(event, dict) else {}
    out = {"ok": True, "version": VERSION}
    dry = bool(event.get("dry_run"))
    if not dry and not event.get("record_only"):
        try:
            out["proxy_study"] = _proxy_study(event, context)
        except Exception as e:  # noqa: BLE001 - the record must still run
            out["proxy_study"] = {"ok": False, "error": type(e).__name__}
            print("[weights] proxy study failed: %s" % type(e).__name__)
    try:
        import record_io
        summary, _record = record_io.run(S3, BUCKET, dry_run=dry)
        out["record"] = summary
    except Exception as e:  # noqa: BLE001
        out["record"] = {"ok": False, "error": type(e).__name__, "detail": str(e)[:200]}
        print("[weights] record failed: %s %s" % (type(e).__name__, str(e)[:200]))
    out["ok"] = bool((out.get("record") or {}).get("ok"))
    return out


if __name__ == "__main__":
    print(json.dumps(lambda_handler(), indent=1))

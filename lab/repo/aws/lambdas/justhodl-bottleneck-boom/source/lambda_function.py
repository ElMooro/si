"""
justhodl-bottleneck-boom v1.0 — Supply-Bottleneck Boom Detector
================================================================
Thesis: the biggest single-name re-ratings of this cycle (AI infra) were driven by
DEMAND OUTRUNNING SUPPLY — visible quarters early in (a) industry backlog/orders data
and (b) per-company revenue acceleration with cheap revenue-to-market-cap.

Layer 1 (industry pressure, FRED/Census M3, monthly, decades deep):
  unfilled orders (backlog), new orders, shipments → backlog/shipments ratio z,
  new-orders YoY z, semis industrial-production strain.
Layer 2 (company capture, FMP /stable/ over the live universe):
  revenue growth LEVEL + ACCELERATION (q/q of YoY), revenue-to-market-cap
  (inverse P/S percentile), inventory turnover (draw = scarcity).
Boom Score = company capture (z-blend → 0-100) shaded by its industry's pressure.
Top calls are logged to the closed loop (canonical schema v2) and graded like
every other engine — this signal must EARN its place on the scorecard.
"""
try:  # no stock or fund goes out as a buy while Copp says no (Khalid, 2027-01-02; aws/shared/copp_gate_docs.py)
    import copp_gate_docs
    copp_gate_docs.install()
except ImportError:
    pass
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass

try:  # bank-first FMP (aws/shared/fmp_bankfirst): /stable answered from the warehouse banks when fresh, else live
    from fmp_bankfirst import install as _fmp_bankfirst_install
    _fmp_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass
import json, os, time, urllib.request, urllib.parse
from datetime import datetime, timezone, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed
from statistics import mean, stdev
import boto3
import chain_guard  # the fleet-wide trigger cap: every engine start is admitted, counted and stamped
from decimal import Decimal
from managed_secret import managed_secret  # audit 2026-09-08 INST-06: no literal credentials

S3 = boto3.client("s3", region_name="us-east-1")
DDB = boto3.resource("dynamodb", region_name="us-east-1")
BUCKET = "justhodl-dashboard-live"
OUT_KEY = "data/bottleneck-boom.json"
FRED_KEY = managed_secret(('FRED_KEY', 'FRED_API_KEY'), ("/justhodl/fred/api-key",))
FMP_KEY = managed_secret(('FMP_KEY', 'FMP_API_KEY'), ("/justhodl/fmp/api-key",))
SIGNALS_TABLE = os.environ.get("SIGNALS_TABLE", "justhodl-signals")
VERSION = "2.17.2"

# FRED series per pressure group (probe-tolerant: failures are skipped + reported)
GROUPS = {
    "TOTAL_MFG": {"unfilled": "AMTMUO", "new_orders": "AMTMNO", "shipments": "AMTMVS"},
    "COMPUTERS_ELECTRONICS": {"unfilled": "A34SUO", "new_orders": "A34SNO", "shipments": "A34SVS"},
    "MACHINERY": {"unfilled": "A33SUO", "new_orders": "A33SNO", "shipments": "A33SVS"},
    "ELECTRICAL_EQUIP": {"unfilled": "A35SUO", "new_orders": "A35SNO", "shipments": "A35SVS"},
    "AEROSPACE_DEFENSE": {"unfilled": "A36SUO", "new_orders": "A36SNO", "shipments": "A36SVS"},
}
SEMI_IP = "IPB53122S"   # industrial production: semiconductors & related (strain proxy)

DEFAULT_UNIVERSE = [
    "NVDA","AMD","AVGO","TSM","MU","SMCI","VRT","ETN","PWR","ANET","CLS","FLEX","JBL","COHR","LITE",
    "MRVL","ARM","ASML","AMAT","LRCX","KLAC","TER","ONTO","CAMT","ACLS","GEV","HUBB","MOD","AAON",
    "IESC","STRL","PH","EMR","ROK","NDSN","GGG","CW","HEI","TDG","AXON","KTOS","LDOS","BWXT","VST",
    "CEG","NRG","DELL","HPE",
]

# Capacity-cycle ("born in the bust") universe — money-losing / capex-cutting cyclicals across the
# industries that actually go through Druckenmiller supply destruction. The supply scan needs these.
CYCLICAL_UNIVERSE = [
    "DVN","APA","CTRA","OXY","EQT","AR","RRC","MTDR","SLB","HAL","BKR","NOV","FTI","VLO","MPC","PSX","DK",
    "DOW","LYB","CE","EMN","WLK","OLN","CC","ASH",
    "NUE","STLD","X","CLF","AA","ATI","MP","FCX","SCCO","RGLD",
    "IP","PKG","GEF","SLVM",
    "ZIM","SBLK","GNK","INSW","FRO","MATX",
    "GM","F","LEA","BWA","GT","DAN","ADNT",
    "BLDR","MAS","EXP","VMC","MLM","DHI","LEN",
    "WDC","STX",
    "MOS","CF","NTR","IPI","FMC",
    "UAL","DAL","AAL","LUV","ALK",
    "FSLR","ENPH","SEDG","RUN","ARRY",
]


def consensus_growth(t):
    """#6 — forward consensus revenue growth from analyst estimates (next FY vs current FY)."""
    est = fmp("analyst-estimates", {"symbol": t, "period": "annual", "limit": 4}) or []
    if not isinstance(est, list) or len(est) < 2:
        return None
    def rev(e):
        return e.get("revenueAvg") or e.get("estimatedRevenueAvg")
    rows = sorted([e for e in est if rev(e)], key=lambda e: e.get("date") or "")
    if len(rows) < 2:
        return None
    cur, nxt = rev(rows[-2]), rev(rows[-1])
    return round((nxt / cur - 1) * 100, 1) if (cur and nxt) else None


def margin_trend(t):
    """Buffett pricing-power confirmation — is the (money-losing) name's operating margin
    TROUGHING and turning up? Margin inflection is the earliest financial sign that supply
    tightness is converting to pricing power, the trigger from 'watch' to 'confirmed'."""
    inc = fmp("income-statement", {"symbol": t, "period": "quarter", "limit": 8}) or []
    if not isinstance(inc, list) or len(inc) < 5:
        return None
    seq = list(reversed(inc))  # oldest -> newest
    m = []
    for q in seq:
        rev, op = q.get("revenue"), q.get("operatingIncome")
        if rev:
            m.append(round(op / rev * 100, 1) if op is not None else None)
    m = [x for x in m if x is not None]
    if len(m) < 5:
        return None
    cur, prev, trough = m[-1], m[-2], min(m[:-1])
    inflecting = bool(cur > prev and (prev - trough) < 1.5 and cur > trough)
    return {"op_margin_now": cur, "op_margin_trough": round(trough, 1),
            "op_margin_4q_ago": m[-5], "margin_inflecting": inflecting}


def fred(sid, start="2005-01-01"):
    u = ("https://api.stlouisfed.org/fred/series/observations?"
         + urllib.parse.urlencode({"series_id": sid, "api_key": FRED_KEY, "file_type": "json",
                                   "observation_start": start, "limit": 100000}))
    try:
        j = json.loads(urllib.request.urlopen(u, timeout=30).read())
        return [(o["date"], float(o["value"])) for o in j.get("observations", [])
                if o.get("value") not in (".", "", None)]
    except Exception as e:
        print(f"[fred] {sid}: {str(e)[:60]}")
        return []


def z_latest(vals, lookback=120):
    if len(vals) < 24:
        return None
    w = vals[-lookback:]
    m, sd = mean(w), (stdev(w) if len(w) > 1 else 0)
    return round((vals[-1] - m) / sd, 2) if sd else 0.0


def yoy_series(pts):
    d = dict(pts)
    keys = sorted(d)
    out = []
    for i, k in enumerate(keys):
        if i >= 12 and d[keys[i - 12]]:
            out.append(d[k] / d[keys[i - 12]] - 1.0)
    return out


def _yoy_pts(pts):
    """Like yoy_series but keeps dates: [(date, yoy)]."""
    d = dict(pts)
    keys = sorted(d)
    out = []
    for i, k in enumerate(keys):
        if i >= 12 and d[keys[i - 12]]:
            out.append((k, d[k] / d[keys[i - 12]] - 1.0))
    return out


def _z_dated(pts, lookback=120):
    """pts: [(date, value)] → {date: z} where z is value vs its trailing lookback window."""
    out = {}
    vals = [v for _, v in pts]
    dates = [d for d, _ in pts]
    for i in range(len(vals)):
        if i < 23:
            continue
        w = vals[max(0, i - lookback + 1):i + 1]
        m = mean(w); sd = stdev(w) if len(w) > 1 else 0
        out[dates[i]] = (vals[i] - m) / sd if sd else 0.0
    return out


def _pressure_history(comp_z_dicts, months=24):
    """Reconstruct the 0-100 pressure score per month (same formula as the latest snapshot:
    50 + 16·mean(component z's)), for the trailing `months`. comp_z_dicts: list of {date: z}."""
    dicts = [d for d in comp_z_dicts if d]
    if not dicts:
        return []
    all_dates = sorted(set().union(*[set(d.keys()) for d in dicts]))
    hist = []
    for dt in all_dates:
        zs = [d[dt] for d in dicts if dt in d]
        if zs:
            p = min(100, max(0, 50 + 16 * (sum(zs) / len(zs))))
            hist.append({"d": dt[:7], "p": round(p, 1)})
    return hist[-months:]


def _classify_direction(hist):
    """Where in the bottleneck cycle are we?
       OPENING — pressure rising (early, best risk/reward)
       PEAKING — high but flattening/rolling (late, window narrowing)
       CLOSING — easing (re-rate window shutting)
       STABLE  — no clear trend."""
    if len(hist) < 7:
        return None, None
    cur, m3, m6 = hist[-1]["p"], hist[-4]["p"], hist[-7]["p"]
    slope6 = round(cur - m6, 1)
    slope3 = round(cur - m3, 1)
    if slope6 >= 3 and slope3 >= 0:
        d = "OPENING"
    elif slope6 <= -3:
        d = "CLOSING"
    elif cur >= 55:
        d = "PEAKING"
    else:
        d = "STABLE"
    return d, slope6


LABOR_SECTORS = {
    "manufacturing":  {"openings": "JTS3000JOL", "hires": "JTS3000HIL", "wage": "CES3000000003"},
    "construction":   {"openings": "JTS2300JOL", "hires": "JTS2300HIL", "wage": "CES2000000003"},
    "mining_logging": {"openings": "JTS1000JOL", "hires": "JTS1000HIL", "wage": "CES1021000003"},
}


def labor_bottleneck():
    """#3 leading layer — supply can't ramp without workers. Sector JOLTS openings-to-hires
    (rising = jobs employers can't fill) + wage acceleration in the trade = a labor constraint
    that keeps a bottleneck OPEN even when capex says 'build'."""
    out = {}
    for sec, cfg in LABOR_SECTORS.items():
        op, hi, wg = (fred(cfg["openings"], "2010-01-01"), fred(cfg["hires"], "2010-01-01"),
                      fred(cfg["wage"], "2010-01-01"))
        e = {}
        if op and hi:
            opd, hid = dict(op), dict(hi)
            ratio = [(d, opd[d] / hid[d]) for d in sorted(set(opd) & set(hid)) if hid[d]]
            if ratio:
                rv = [v for _, v in ratio]
                ny = yoy_series(op)
                e["openings_to_hires"] = round(rv[-1], 2)
                e["oth_z"] = z_latest(rv)
                e["openings_yoy_pct"] = round(ny[-1] * 100, 1) if ny else None
                e["as_of"] = ratio[-1][0]
        if wg:
            wy = yoy_series(wg)
            if len(wy) >= 7:
                e["wage_yoy_pct"] = round(wy[-1] * 100, 1)
                e["wage_accel_pp"] = round((wy[-1] - wy[-7]) * 100, 1)   # vs 6mo ago
        tight = 0
        if e.get("oth_z") is not None and e["oth_z"] > 0.5:
            tight += 1
        if e.get("wage_accel_pp") is not None and e["wage_accel_pp"] > 0.3:
            tight += 1
        e["labor_constrained"] = tight >= 1
        e["labor_tightness"] = {2: "TIGHT", 1: "FIRMING", 0: "BALANCED"}[tight]
        if e:
            out[sec] = e
    constrained = [s for s, v in out.items() if v.get("labor_constrained")]
    out["constrained_sectors"] = constrained
    out["supply_ramp_blocked"] = bool(constrained)
    return out


def leading_bottleneck_read(pressure, phys, text_signal, labor, trade, capacity, inventory=None, cap_avail=None, backwardn=None, ppi=None):
    """Capstone — fuse the leading layers (which lead the financials by quarters) into one forward
    read. >=4 confirmations = a bottleneck is building before the income statement shows it."""
    forming = [g for g, e in (pressure or {}).items() if e.get("bottleneck_forming")]
    confirms = []
    if ((phys or {}).get("gscpi") or {}).get("direction") == "TIGHTENING":
        confirms.append("GSCPI tightening (physical backdrop)")
    if forming:
        confirms.append("orders>shipments forming: " + ", ".join(forming))
    if (labor or {}).get("supply_ramp_blocked"):
        confirms.append("labor supply-ramp blocked (" + ", ".join(labor.get("constrained_sectors", [])) + ")")
    if (text_signal or {}).get("text_confirms_bottleneck"):
        confirms.append("constraint-language rising in filings")
    if (trade or {}).get("policy_bottleneck_building") or (trade or {}).get("rising_phrases"):
        rp = (trade or {}).get("rising_phrases") or []
        confirms.append("policy/input pressure: " + ", ".join(rp) if rp else "policy bottleneck building")
    if (capacity or {}).get("supply_relief_coming") is False:
        confirms.append("no capacity relief yet (tightness can persist)")
    if (inventory or {}).get("n_sectors_drawing", 0) >= 3:
        confirms.append("inventory drawing down in %d sectors (Burry pre-shortage)" % inventory["n_sectors_drawing"])
    if (cap_avail or {}).get("supply_response_funded") is False:
        confirms.append("supply response not funded (capital not flooding in)")
    if (backwardn or {}).get("backwardated"):
        confirms.append("commodities backwardated: " + ", ".join(backwardn["backwardated"]))
    if (ppi or {}).get("pricing_power_building"):
        confirms.append("PPI pricing power building: " + ", ".join((ppi.get("tightening_inputs") or [])[:3]))
    n = len(confirms)
    return {"forming_industries": forming, "confirmations": confirms, "n_confirmations": n,
            "forward_state": "BUILDING" if n >= 5 else "EARLY" if n >= 3 else "QUIET",
            "note": "leading layers (physical/text/labor/policy/capacity/2nd-deriv/inventory/capital) that lead financials by quarters"}


def _edgar_fts(q, forms, startdt, enddt):
    """EDGAR full-text search → (total_hits, sample_tickers). Free, all filers, current."""
    import re as _re
    params = urllib.parse.urlencode({"q": q, "forms": forms, "startdt": startdt, "enddt": enddt})
    url = f"https://efts.sec.gov/LATEST/search-index?{params}&from=0"
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "JustHodl Research contact@justhodl.ai",
                                                   "Accept": "application/json"})
        j = json.loads(urllib.request.urlopen(req, timeout=20).read())
        total = ((j.get("hits") or {}).get("total") or {}).get("value", 0)
        tks = []
        for h in ((j.get("hits") or {}).get("hits") or [])[:10]:
            for dn in (h.get("_source") or {}).get("display_names") or []:
                m = _re.search(r"\(([A-Z][A-Z.\-]{0,5})\)", dn)
                if m:
                    tks.append(m.group(1))
        return total, sorted(set(tks))
    except Exception as e:
        print(f"[edgar] {q[:24]}: {str(e)[:50]}")
        return None, []


CONSTRAINT_PHRASES = {
    "on_allocation":        '"on allocation"',
    "supply_constrained":   '"supply constrained" OR "supply-constrained"',
    "capacity_constrained": '"capacity constrained" OR "capacity-constrained"',
    "lead_times_extended":  '"lead times" "extended"',
    "double_ordering":      '"double ordering" OR "double-ordering"',
}


def constraint_language():
    """#2 leading layer — management says it before the financials show it. Track the FREQUENCY
    of supply-constraint language in recent 10-Q/10-K/8-K filings vs the prior window; rising
    constraint language = bottleneck building. 'On allocation' = a confirmed, stated bottleneck."""
    import time as _t
    today = datetime.now(timezone.utc).date()
    cur_a, cur_b = today - timedelta(days=90), today
    prv_a, prv_b = today - timedelta(days=180), today - timedelta(days=90)
    forms = "10-Q,10-K,8-K"
    phrases, all_names, cur_total, prv_total = {}, {}, 0, 0
    for key, q in CONSTRAINT_PHRASES.items():
        c, ctk = _edgar_fts(q, forms, cur_a.isoformat(), cur_b.isoformat())
        _t.sleep(0.2)
        p, _ = _edgar_fts(q, forms, prv_a.isoformat(), prv_b.isoformat())
        _t.sleep(0.2)
        if c is None:
            continue
        cur_total += c
        prv_total += (p or 0)
        trend = ("RISING" if (p is not None and c > p * 1.15) else
                 "FALLING" if (p is not None and c < p * 0.85) else "STABLE")
        phrases[key] = {"hits_90d": c, "hits_prior_90d": p, "trend": trend, "sample_tickers": ctk}
        for tk in ctk:
            all_names[tk] = all_names.get(tk, 0) + 1
    if not phrases:
        return {}
    rising = [k for k, v in phrases.items() if v["trend"] == "RISING"]
    intensity = round(((cur_total / prv_total) - 1) * 100, 1) if prv_total else None
    return {"phrases": phrases,
            "on_allocation_names": phrases.get("on_allocation", {}).get("sample_tickers", []),
            "total_hits_90d": cur_total, "total_prior_90d": prv_total,
            "intensity_chg_pct": intensity, "rising_phrases": rising,
            "names_by_breadth": sorted(all_names, key=lambda k: -all_names[k])[:15],
            "text_confirms_bottleneck": bool(intensity is not None and intensity > 15)}


TRADE_PHRASES = {
    "export_controls":   '"export control" OR "export restrictions" OR "export license"',
    "single_source":     '"single source" OR "sole source" OR "single-source"',
    "critical_minerals": '"critical minerals" OR "rare earth"',
    "tariff_cost":       '"tariff" "increased costs"',
    "import_dependency": '"dependent on imports" OR "reliance on imports" OR "import dependency"',
}


def trade_policy_bottleneck():
    """#4 leading layer — policy/structural INPUT bottlenecks: export controls, sole-source
    dependency, critical minerals / rare earth, tariffs. Disclosed in filings; rising = an input
    the market can't route around is being constrained by policy or geography (e.g. gallium)."""
    import time as _t
    today = datetime.now(timezone.utc).date()
    cur_a, cur_b = today - timedelta(days=120), today
    prv_a, prv_b = today - timedelta(days=240), today - timedelta(days=120)
    forms, phrases, names, ct, pt = "10-Q,10-K,8-K", {}, {}, 0, 0
    for k, q in TRADE_PHRASES.items():
        c, ctk = _edgar_fts(q, forms, cur_a.isoformat(), cur_b.isoformat())
        _t.sleep(0.2)
        p, _ = _edgar_fts(q, forms, prv_a.isoformat(), prv_b.isoformat())
        _t.sleep(0.2)
        if c is None:
            continue
        ct += c
        pt += (p or 0)
        trend = ("RISING" if (p is not None and c > p * 1.15) else
                 "FALLING" if (p is not None and c < p * 0.85) else "STABLE")
        phrases[k] = {"hits_120d": c, "hits_prior": p, "trend": trend, "sample_tickers": ctk}
        for tk in ctk:
            names[tk] = names.get(tk, 0) + 1
    if not phrases:
        return {}
    return {"phrases": phrases,
            "rising_phrases": [k for k, v in phrases.items() if v["trend"] == "RISING"],
            "intensity_chg_pct": round(((ct / pt) - 1) * 100, 1) if pt else None,
            "exposed_names": sorted(names, key=lambda k: -names[k])[:15],
            "policy_bottleneck_building": bool(pt and ct > pt * 1.15)}


CAPACITY_PHRASES = {
    "capacity_expansion": '"capacity expansion" OR "expand capacity" OR "increase capacity"',
    "new_facility":       '"new facility" OR "new plant" OR "greenfield"',
    "groundbreaking":     '"broke ground" OR "commence construction" OR "groundbreaking"',
}


def capacity_response():
    """#5 leading layer — the SUPPLY-RESPONSE tracker (who's ADDING capacity). Rising capacity
    announcements = future glut, bottleneck relief on the way -> FADE. Absent capacity adds into
    tightness = nobody is responding -> bottleneck PERSISTS (the strongest setup). Tracks whether
    relief is coming, the complement to the capital-cycle phase."""
    import time as _t
    today = datetime.now(timezone.utc).date()
    cur_a, cur_b = today - timedelta(days=120), today
    prv_a, prv_b = today - timedelta(days=240), today - timedelta(days=120)
    forms, phrases, names, ct, pt = "8-K,10-Q,10-K", {}, {}, 0, 0
    for k, q in CAPACITY_PHRASES.items():
        c, ctk = _edgar_fts(q, forms, cur_a.isoformat(), cur_b.isoformat())
        _t.sleep(0.2)
        p, _ = _edgar_fts(q, forms, prv_a.isoformat(), prv_b.isoformat())
        _t.sleep(0.2)
        if c is None:
            continue
        ct += c
        pt += (p or 0)
        trend = ("RISING" if (p is not None and c > p * 1.15) else
                 "FALLING" if (p is not None and c < p * 0.85) else "STABLE")
        phrases[k] = {"hits_120d": c, "hits_prior": p, "trend": trend, "sample_tickers": ctk}
        for tk in ctk:
            names[tk] = names.get(tk, 0) + 1
    if not phrases:
        return {}
    intensity = round(((ct / pt) - 1) * 100, 1) if pt else None
    relief = bool(intensity is not None and intensity > 15)
    return {"phrases": phrases, "intensity_chg_pct": intensity,
            "expanding_names": sorted(names, key=lambda k: -names[k])[:15],
            "supply_relief_coming": relief,
            "read": ("Capacity additions RISING — supply response underway, bottleneck relief ahead (fade tightness)"
                     if relief else
                     "Capacity additions not rising — no supply response yet, tightness can persist")}


COT_COMMODITIES = {"CL": ("Crude Oil", "CRUDE_OIL"), "NG": ("Natural Gas", "NATGAS"),
                   "RB": ("Gasoline", "GASOLINE"), "HO": ("Heating Oil", None),
                   "HG": ("Copper", "COPPER"), "GC": ("Gold", None), "SI": ("Silver", None)}


def commercial_positioning():
    """#4 leading layer (smart money) — COT commercial hedgers are the physical players (producers +
    end-users). READS the cftc agent cache (don't rebuild). Commercials reducing their net-short
    hedge = the physical side leaning tight; pairs with backwardation as producer-confirmed tightness."""
    try:
        d = json.loads(S3.get_object(Bucket=BUCKET, Key="data/cftc-all-cache.json")["Body"].read())
    except Exception as e:
        print(f"[cot] {str(e)[:50]}")
        return {}
    body = d.get("data") or {}
    out = {}
    for c, (label, cmap) in COT_COMMODITIES.items():
        cc = body.get(c)
        if not cc:
            continue
        wr = sorted(cc.get("weekly_reports") or [], key=lambda r: r.get("report_date", ""))
        if len(wr) < 4:
            continue
        def cnet(r):
            nc = r.get("net_producer_merchant")    # producers, merchants, processors and users: the physical side
            nc = r.get("net_commercial") if nc is None else nc
            if nc is not None:
                return nc
            cl, cs = r.get("commercial_long"), r.get("commercial_short")
            return (cl - cs) if (cl is not None and cs is not None) else None
        latest, ago = cnet(wr[-1]), cnet(wr[0])
        if latest is None or ago is None:
            continue
        oi = wr[-1].get("open_interest") or 0
        chg = latest - ago
        lean = ("LESS HEDGED (lean tight)" if (oi and chg > 0.02 * oi)
                else "MORE HEDGED (lean loose)" if (oi and chg < -0.02 * oi) else "STABLE")
        out[c] = {"name": label, "commercial_net": latest, "chg": chg, "as_of": wr[-1].get("report_date"),
                  "pct_oi": round(latest / oi * 100, 1) if oi else None, "lean": lean,
                  "producers": COMMODITY_MAP.get(cmap, {}).get("tickers", []) if cmap else []}
    tight = [c for c, v in out.items() if "tight" in v["lean"]]
    return {"commodities": out, "commercials_leaning_tight": tight,
            "as_of": d.get("timestamp") or d.get("cached_at")}


ROLL_PROXIES = {
    "CRUDE_OIL": {"etf": "USO", "spot": "DCOILWTICO"},
    "NATGAS":    {"etf": "UNG", "spot": "DHHNGSP"},
    "GASOLINE":  {"etf": "UGA", "spot": "DGASUSGULF"},
}


def _fmp_hist_closes(sym):
    h = fmp("historical-price-eod/full", {"symbol": sym})
    rows = h if isinstance(h, list) else (h.get("historical") if isinstance(h, dict) else None)
    if not rows:
        return []
    out = [(r.get("date"), float(r.get("adjClose") or r.get("close")))
           for r in rows if (r.get("date") and (r.get("adjClose") or r.get("close")) is not None)]
    out.sort(key=lambda x: x[0])
    return out


def backwardation():
    """#3 leading layer (commodity traders / Keynes) — futures-curve shape via roll yield.
    roll = futures-ETF return minus spot return over ~3mo; POSITIVE = backwardation = physical
    tightness NOW (buyers pay up for immediate delivery), the earliest real-time commodity tell.
    A backwardated commodity -> its producers (shown) are capturing the tightness."""
    out = {}
    for k, cfg in ROLL_PROXIES.items():
        etf = _fmp_hist_closes(cfg["etf"])
        spot = fred(cfg["spot"], "2024-01-01")
        if len(etf) < 70 or len(spot) < 70:
            continue
        n = 63
        etf_ret = (etf[-1][1] / etf[-1 - n][1] - 1) * 100
        spot_ret = (spot[-1][1] / spot[-1 - n][1] - 1) * 100
        roll = round(etf_ret - spot_ret, 1)
        state = "BACKWARDATION" if roll > 2 else "CONTANGO" if roll < -2 else "FLAT"
        out[k] = {"etf_3mo_pct": round(etf_ret, 1), "spot_3mo_pct": round(spot_ret, 1),
                  "roll_yield_pct": roll, "curve_state": state,
                  "producers": COMMODITY_MAP.get(k, {}).get("tickers", [])}
    backw = [k for k, v in out.items() if v["curve_state"] == "BACKWARDATION"]
    return {"commodities": out, "backwardated": backw, "physical_tightness": bool(backw)}


def concentration_signal(rows):
    """#6 leading layer (single-point-of-failure) — READS supply-chain-linkage (don't rebuild):
    per-name single-source / customer / geographic concentration + supply-graph systemic-hub.
    A name that is a single point of failure AND sits at a bottleneck is the most fragile/critical
    exposure — any disruption guarantees the bottleneck. Tags the bottleneck universe in place."""
    try:
        d = json.loads(S3.get_object(Bucket=BUCKET, Key="data/supply-chain-linkage.json")["Body"].read())
    except Exception as e:
        print(f"[conc] {str(e)[:50]}")
        return {}
    cmap = {}
    for e in (d.get("entries") or []):
        flags = [{"type": f.get("type"), "country": f.get("country"), "pct": f.get("pct_revenue"),
                  "severity": f.get("severity")}
                 for f in (e.get("concentration_flags") or [])
                 if (f.get("type") in ("SINGLE_SOURCE", "CUSTOMER_CONCENTRATION")
                     or (f.get("type") == "GEO_CONCENTRATION" and f.get("country") not in ("fiscalYear", "", None)))]
        if flags or e.get("is_systemic_hub"):
            cmap[str(e.get("ticker"))] = {"flags": flags, "systemic_hub": bool(e.get("is_systemic_hub")),
                                          "centrality": e.get("centrality_score")}
    tagged = 0
    for r in rows:
        c = cmap.get(r["ticker"])
        if c:
            r["concentration_flags"] = c["flags"]
            r["systemic_hub"] = c["systemic_hub"]
            tagged += 1
    uni = {r["ticker"] for r in rows}
    flagged = {tk: v for tk, v in cmap.items() if tk in uni and (v["flags"] or v["systemic_hub"])}
    return {"flagged_names": flagged, "n_flagged": len(flagged),
            "systemic_hubs": sorted(tk for tk, v in cmap.items() if v["systemic_hub"]),
            "as_of": d.get("generated_at")}


def ppi_signal(rows):
    """#5 leading layer — granular PPI = pricing power being captured in real transaction prices
    NOW (monthly), ahead of reported margins. READS supply-inflection (don't re-fetch PPI) and
    maps each PPI input to the bottleneck industry + the engine names capturing it."""
    PPI_IND = {"semiconduct": ("Semiconductors", ["semiconduct"]),
               "steel":       ("Steel/Metals", ["steel", "metal"]),
               "metals":      ("Steel/Metals", ["steel", "metal"]),
               "transformer": ("Electrical/Grid", ["electric"]),
               "electrical":  ("Electrical/Grid", ["electric"]),
               "grid":        ("Electrical/Grid", ["electric"]),
               "machinery":   ("Machinery", ["machinery"]),
               "chemical":    ("Chemicals", ["chemical"])}
    try:
        d = json.loads(S3.get_object(Bucket=BUCKET, Key="data/supply-inflection.json")["Body"].read())
    except Exception as e:
        print(f"[ppi] {str(e)[:50]}")
        return {}
    out = []
    sigs = d.get("signals") or []
    if isinstance(sigs, dict):
        sigs = list(sigs.values())
    for s in sigs:
        if not isinstance(s, dict):
            continue
        blob = " ".join(str(s.get(k, "")) for k in ("name", "description", "category", "symbol")).lower()
        if "ppi" not in blob:
            continue
        ind, subs = None, []
        for kw, (label, ss) in PPI_IND.items():
            if kw in blob:
                ind, subs = label, ss
                break
        names = (sorted({r["ticker"] for r in rows
                         if any(x in str(r.get("industry", "")).lower() for x in subs)})[:8] if subs else [])
        out.append({"input": s.get("name") or s.get("symbol"), "flag": s.get("flag"),
                    "score": s.get("score"), "industry": ind, "capturing_names": names,
                    "desc": s.get("description")})
    tightening = [o for o in out if str(o.get("flag", "")).endswith("TIGHTENING")]
    return {"ppi_inputs": out, "tightening_inputs": [o["input"] for o in tightening],
            "pricing_power_building": bool(tightening), "as_of": d.get("generated_at")}


def inventory_signal():
    """#2 leading layer (Burry) — inventory-to-sales regime. READS the existing inventory-drawdown
    engine (do NOT rebuild): which SECTORS are drawing down (lean I/S = pre-shortage) and which
    COMPANIES have days-of-inventory falling into rising demand (physically running out)."""
    try:
        d = json.loads(S3.get_object(Bucket=BUCKET, Key="data/inventory-drawdown.json")["Body"].read())
    except Exception as e:
        print(f"[inv] {str(e)[:50]}")
        return {}
    drawing = [{"sector": s.get("sector"), "ratio": s.get("latest_ratio"), "chg_6m": s.get("chg_6m"),
                "percentile_5y": s.get("percentile_5y")}
               for s in (d.get("sector_drawdown") or []) if "DRAW" in str(s.get("flag", ""))]
    setups = [{"ticker": r.get("ticker"), "industry": r.get("industry"), "dio_chg_pct": r.get("dio_chg_pct"),
               "rev_growth_yoy": r.get("rev_growth_yoy"), "boom_score": r.get("boom_score")}
              for r in (d.get("boom_setups") or [])[:12]]
    return {"sectors_drawing_down": drawing, "n_sectors_drawing": len(drawing),
            "pre_shortage_names": setups, "inventory_tightening": bool(drawing or setups),
            "as_of": d.get("generated_at")}


def _sic_sector(sic):
    try:
        s = int(sic)
    except (TypeError, ValueError):
        return None
    if 1000 <= s < 1300: return "Mining/Metals"
    if 1300 <= s < 1400: return "Energy/E&P"
    if 2833 <= s <= 2836: return None          # pharma/biotech — not an industrial supply bottleneck
    if 2800 <= s < 2900: return "Chemicals"
    if 2900 <= s < 3000: return "Petroleum/Refining"
    if 3300 <= s < 3400: return "Primary Metals"
    if 3400 <= s < 3500: return "Fabricated Metals"
    if s in (3674,) or 3670 <= s < 3680 or 3570 <= s < 3580: return "Semiconductors/Electronics"
    if 3500 <= s < 3600: return "Machinery"
    if 3600 <= s < 3700: return "Electrical Equip"
    if 3700 <= s < 3800: return "Transportation Equip"
    if 4900 <= s < 4950: return "Utilities/Power"
    return None


def _edgar_fts_sic(q, forms, a, b, pages=3):
    """EDGAR FTS returning (total, [(ticker, sic), ...]) across a few pages — for issuance-by-sector."""
    import re as _re, time as _t
    total, items = 0, []
    for pg in range(pages):
        params = urllib.parse.urlencode({"q": q, "forms": forms, "startdt": a, "enddt": b})
        url = f"https://efts.sec.gov/LATEST/search-index?{params}&from={pg * 10}"
        j = None
        for attempt in range(3):
            try:
                req = urllib.request.Request(url, headers={"User-Agent": "JustHodl Research contact@justhodl.ai",
                                                           "Accept": "application/json"})
                j = json.loads(urllib.request.urlopen(req, timeout=25).read())
                break
            except Exception as e:
                print(f"[edgar-sic] pg{pg} try{attempt} {str(e)[:40]}")
                _t.sleep(1.2)
        if j is None:
            break
        h = j.get("hits") or {}
        if pg == 0:
            total = (h.get("total") or {}).get("value", 0)
        hits = h.get("hits") or []
        if not hits:
            break
        for hh in hits:
            src = hh.get("_source") or {}
            sic = (src.get("sics") or [None])[0]
            for dn in src.get("display_names") or []:
                m = _re.search(r"\(([A-Z][A-Z.\-]{0,5})\)", dn)
                if m:
                    items.append((m.group(1), sic))
        _t.sleep(0.15)
    return total, items


def capital_availability():
    """#1 leading layer (Howard Marks) — capital availability LEADS supply. Capital flooding into a
    sector funds the supply response that eventually kills a bottleneck; capital starved = supply
    can't expand and tightness persists. HY spread = capital cost (reused from credit-stress);
    EDGAR equity-issuance = who is raising money to add capacity, by industry."""
    import time as _t
    out = {}
    try:
        cs = json.loads(S3.get_object(Bucket=BUCKET, Key="data/credit-stress.json")["Body"].read())
        from credit_research import context as credit_context
        research = credit_context(cs)
        hy = (research['measurements'].get('BAMLH0A0HYM2') or {}).get('value_pct')
        out['hy_oas_pct'] = hy
        out['credit_research_context'] = research
        out['credit_regime'] = None
        out['capital_cost'] = None  # OAS alone is not an issuer's all-in funding cost.
    except Exception as e:
        print(f"[capavail] credit-stress {str(e)[:50]}")
    today = datetime.now(timezone.utc).date()
    ca, cb = today - timedelta(days=90), today
    pa, pb = today - timedelta(days=180), today - timedelta(days=90)
    Q = '"public offering" OR "at-the-market" OR "shares of common stock"'
    c, citems = _edgar_fts_sic(Q, "S-1,S-3,424B", ca.isoformat(), cb.isoformat())
    _t.sleep(0.2)
    p, _ = _edgar_fts_sic(Q, "S-1,S-3,424B", pa.isoformat(), pb.isoformat(), pages=1)
    if c is not None:
        bysec = {}
        for tk, sic in citems:
            sec = _sic_sector(sic)
            if sec:
                bysec.setdefault(sec, []).append(tk)
        out["issuance_90d"] = c
        out["issuance_prior_90d"] = p
        out["issuance_trend"] = ("RISING" if (p and c > p * 1.15)
                                 else "FALLING" if (p and c < p * 0.85) else "STABLE")
        out["issuers_by_industry"] = {k: sorted(set(v)) for k, v in sorted(bysec.items())}
    cheap = out.get("capital_cost") == "CHEAP"
    rising = out.get("issuance_trend") == "RISING"
    out["supply_response_funded"] = None if out.get("capital_cost") is None else bool(cheap and rising)
    out["read"] = ("Sector funding sufficiency is unclassified. Index OAS and filing counts do not establish issuers' all-in cost or capital raised."
                   if out.get("capital_cost") is None else
                   "Capital cheap + issuance rising — supply response is being funded; tight industries face future relief (fade)"
                   if (cheap and rising) else
                   "Capital not flooding in — supply response constrained, tightness can persist")
    return out


def _gscpi():
    """#1 — NY Fed Global Supply Chain Pressure Index: the literal bottleneck index (free).
    Baltic Dry + Harpex + BLS air-freight + PMI supplier-delivery-times across 7 economies;
    >0 = supply chains tighter than average. Monthly = macro backdrop, not a trigger.
    NY Fed ships a legacy .xls (OLE2) despite the .xlsx name, so we parse with vendored xlrd."""
    from collections import defaultdict
    import xlrd
    url = "https://www.newyorkfed.org/medialibrary/research/interactives/gscpi/downloads/gscpi_data.xlsx"
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (compatible; JustHodlBot/1.0)"})
        raw = urllib.request.urlopen(req, timeout=45).read()
        book = xlrd.open_workbook(file_contents=raw)
        best = []
        for si in range(book.nsheets):
            sh = book.sheet_by_index(si)
            if sh.nrows < 14:
                continue
            gcol = None
            for r in range(min(8, sh.nrows)):
                for c in range(sh.ncols):
                    v = sh.cell_value(r, c)
                    if isinstance(v, str) and "GSCPI" in v.upper():
                        gcol = c
            cand = defaultdict(list)
            for c in range(sh.ncols):
                for r in range(sh.nrows):
                    v = sh.cell_value(r, c)
                    if isinstance(v, (int, float)) and not isinstance(v, bool) and -6 < v < 8:
                        cand[c].append(float(v))
            nums = (cand.get(gcol) if (gcol is not None and cand.get(gcol))
                    else cand[max(cand, key=lambda k: len(cand[k]))] if cand else [])
            if len(nums) > len(best):
                best = nums
        nums = best
        if len(nums) < 14:
            print(f"[gscpi] parsed {len(nums)} obs")
            return None
        cur = nums[-1]
        w = nums[-120:]
        m, sd = mean(w), (stdev(w) if len(w) > 1 else 0)
        chg3 = round(cur - nums[-4], 2)
        return {"level": round(cur, 2), "chg_3m": chg3,
                "z_vs_history": round((cur - m) / sd, 2) if sd else None,
                "direction": "TIGHTENING" if chg3 > 0.1 else "EASING" if chg3 < -0.1 else "STABLE",
                "n_obs": len(nums)}
    except Exception as e:
        print(f"[gscpi] {type(e).__name__}: {str(e)[:120]}")
        return None


def physical_throughput():
    """#1 leading layer — physical goods movement leads the financials by quarters.
    GSCPI (macro bottleneck backdrop) + truck tonnage + rail carloads (goods-cycle throughput).
    Rising throughput into rising backlog = real tightening before COGS/margins move."""
    out = {}
    g = _gscpi()
    if g:
        out["gscpi"] = g
    for key, sid in (("truck_tonnage", "TRUCKD11"), ("rail_carloads", "RAILFRTCARLOADSD11")):
        o = fred(sid, start="2010-01-01")
        if not o:
            continue
        ny = yoy_series(o)
        out[key] = {"yoy_pct": round(ny[-1] * 100, 1) if ny else None,
                    "accel_pp": round((ny[-1] - ny[-4]) * 100, 1) if len(ny) >= 4 else None,
                    "z": z_latest(ny) if ny else None, "as_of": o[-1][0]}
    parts = []
    if g and g.get("z_vs_history") is not None:
        parts.append(g["z_vs_history"])
    for k in ("truck_tonnage", "rail_carloads"):
        if out.get(k, {}).get("z") is not None:
            parts.append(out[k]["z"] * 0.5)        # throughput half-weight vs the dedicated index
    if parts:
        sc = sum(parts) / len(parts)
        out["physical_pressure_z"] = round(sc, 2)
        out["physical_state"] = ("TIGHTENING" if sc > 0.5 else "LOOSENING" if sc < -0.5 else "BALANCED")
        out["confirms_bottleneck"] = bool(sc > 0.5)
    return out


def _winvar(series, n=36, start=0):
    w = series[-(n + start):len(series) - start] if start else series[-n:]
    return stdev(w) ** 2 if len(w) > 1 else None


def industry_pressure():
    res, used, failed = {}, [], []
    # bullwhip baseline (Lee/Forrester) — Var(end demand): RSAFS retail sales YoY
    _dem = fred("RSAFS", start="2000-01-01")
    _dem_yoy = yoy_series(_dem) if _dem else []
    _dem_var = _winvar(_dem_yoy) if _dem_yoy else None
    for g, cfg in GROUPS.items():
        uf, no, sh = fred(cfg["unfilled"]), fred(cfg["new_orders"]), fred(cfg["shipments"])
        for sid, pts in ((cfg["unfilled"], uf), (cfg["new_orders"], no), (cfg["shipments"], sh)):
            (used if pts else failed).append(sid)
        entry = {"as_of": uf[-1][0] if uf else (no[-1][0] if no else None)}
        ratio_pts = []
        if uf and sh:
            shm = dict(sh)
            ratio_pts = [(d, u / shm[d]) for d, u in uf if d in shm and shm[d]]
            ratio = [v for _, v in ratio_pts]
            entry["backlog_to_shipments"] = round(ratio[-1], 3) if ratio else None
            entry["backlog_ratio_z"] = z_latest(ratio)
        if no:
            ny = yoy_series(no)
            entry["new_orders_yoy_pct"] = round(ny[-1] * 100, 1) if ny else None
            entry["new_orders_yoy_z"] = z_latest(ny)
            # bullwhip ratio — Var(upstream orders)/Var(end demand); >1 = amplification, the
            # earliest shortage tell (order volatility blows up before prices move)
            ov, ovp = _winvar(ny), _winvar(ny, start=36)
            if ov is not None and _dem_var:
                entry["bullwhip_ratio"] = round(ov / _dem_var, 2)
                _prior = round(ovp / _dem_var, 2) if ovp is not None else None
                entry["bullwhip_prior"] = _prior
                # the LEADING signal is amplification RISING, not the absolute level (orders are
                # structurally more volatile than demand, so the ratio is always >1)
                if _prior:
                    _chg = entry["bullwhip_ratio"] / _prior - 1
                    entry["bullwhip_state"] = ("AMPLIFYING" if _chg > 0.15
                                               else "DAMPING" if _chg < -0.15 else "STABLE")
                    entry["bullwhip_chg_pct"] = round(_chg * 100, 1)
        if uf:
            uy = yoy_series(uf)
            entry["backlog_yoy_pct"] = round(uy[-1] * 100, 1) if uy else None
            entry["backlog_yoy_z"] = z_latest(uy)
        # #6 — 2nd-derivative: demand growth (orders) vs supply growth (shipments). Spread > 0 and
        # WIDENING = demand pulling away from what supply can ship = bottleneck forming, the earliest
        # structural tell, before backlog levels confirm it.
        if no and sh:
            on_y, sh_y = yoy_series(no), yoy_series(sh)
            if on_y and sh_y:
                spread = (on_y[-1] - sh_y[-1]) * 100
                sp_prior = ((on_y[-7] - sh_y[-7]) * 100
                            if (len(on_y) >= 7 and len(sh_y) >= 7) else None)
                entry["demand_supply_spread_pp"] = round(spread, 1)
                widening = (sp_prior is not None and spread > sp_prior + 0.5)
                narrowing = (sp_prior is not None and spread < sp_prior - 0.5)
                entry["spread_state"] = ("FORMING" if (spread > 0 and widening)
                                         else "CLOSING" if (spread < 0 or narrowing) else "STABLE")
                entry["bottleneck_forming"] = bool(spread > 0 and widening)
        zs = [v for v in (entry.get("backlog_ratio_z"), entry.get("new_orders_yoy_z"),
                          entry.get("backlog_yoy_z")) if v is not None]
        entry["pressure_0_100"] = round(min(100, max(0, 50 + 16 * (sum(zs) / len(zs)))), 1) if zs else None
        # 24-month pressure history + cycle direction (where in the bottleneck are we?)
        comp = [_z_dated(ratio_pts), _z_dated(_yoy_pts(no)) if no else {},
                _z_dated(_yoy_pts(uf)) if uf else {}]
        entry["history"] = _pressure_history(comp)
        entry["direction"], entry["trend_6mo"] = _classify_direction(entry["history"])
        res[g] = entry
    ip = fred(SEMI_IP, start="2000-01-01")
    if ip:
        iy = yoy_series(ip)
        semi = {"ip_yoy_pct": round(iy[-1] * 100, 1) if iy else None,
                "ip_yoy_z": z_latest(iy), "as_of": ip[-1][0]}
        semi["history"] = _pressure_history([_z_dated(_yoy_pts(ip))])
        semi["direction"], semi["trend_6mo"] = _classify_direction(semi["history"])
        res["SEMIS_IP_STRAIN"] = semi
        used.append(SEMI_IP)
    else:
        failed.append(SEMI_IP)
    return res, used, failed


def taiwan_semi():
    """Taiwan is the world's chip hub, so its semiconductor production, inventory and
    export orders ARE the global chip-cycle supply/demand — the earliest hard read.
    Inventory building FASTER than production while orders stay strong = supply
    response underway (bottleneck relief ahead, fade tightness); production outrunning
    inventory with strong orders = the bottleneck is forming."""
    try:
        d = json.loads(S3.get_object(Bucket=BUCKET, Key="data/taiwan-moea.json")["Body"].read())
    except Exception as e:
        return {"error": str(e)[:80]}
    sc = d.get("semiconductor") or {}
    prod = (sc.get("production") or {}).get("yoy_3mma_pct")
    inv = (sc.get("inventory") or {}).get("yoy_pct")
    eo = (d.get("export_orders") or {}).get("yoy_3mma_pct")
    out = {"production_yoy_pct": prod, "inventory_yoy_pct": inv, "export_orders_yoy_pct": eo,
           "as_of": (sc.get("production") or {}).get("latest_period"),
           "note": "Taiwan = global chip hub; export orders lead 1-3mo, inventory-vs-production gap flags bottleneck forming/easing"}
    if prod is not None and inv is not None:
        gap = round(prod - inv, 1)   # production growth minus inventory growth
        out["prod_minus_inv_gap_pp"] = gap
        strong_demand = (eo is not None and eo > 5)
        if gap > 5 and strong_demand:
            out["read"] = "TIGHTENING — production outrunning inventory with strong orders (chip bottleneck forming)"
        elif gap < -10:
            out["read"] = "EASING — inventory building faster than production (supply response underway, bottleneck relief ahead — fade tightness)"
        else:
            out["read"] = "BALANCED"
    return out


def fmp(path, params):
    params["apikey"] = FMP_KEY
    u = f"https://financialmodelingprep.com/stable/{path}?" + urllib.parse.urlencode(params)
    try:
        return json.loads(urllib.request.urlopen(u, timeout=25).read())
    except Exception as e:
        print(f"[fmp] {path} {params.get('symbol')}: {str(e)[:50]}")
        return None


def load_universe():
    for key in ("data/master-ranker.json", "data/master-ranker-universe.json", "data/universe.json"):
        try:
            j = json.loads(S3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
            for field in ("tickers", "universe", "symbols"):
                if isinstance(j.get(field), list) and len(j[field]) >= 20:
                    return [str(t).upper() for t in j[field][:80]], key
            if isinstance(j.get("ranks"), list):
                tk = [r.get("ticker") or r.get("symbol") for r in j["ranks"]][:80]
                if len([t for t in tk if t]) >= 20:
                    return [t for t in tk if t], key
        except Exception:
            continue
    return DEFAULT_UNIVERSE, "default_universe"


def _ttm(rows, field, n=4, start=0):
    vals = []
    for r in (rows[start:start + n] if rows else []):
        v = r.get(field)
        if v is not None:
            try:
                vals.append(float(v))
            except (TypeError, ValueError):
                pass
    return sum(vals) if vals else None


def year_growth(rows):
    """Sales growth on the same fiscal quarter a year earlier, as fractions: (latest quarter, the quarter before it,
    the latest quarter's end). None where the quarter to compare with is not in the statements.  The provider's own
    growthRevenue on quarterly rows is growth on the quarter before, which mixes in the season."""
    by = {}
    for r in rows if isinstance(rows, list) else []:
        if isinstance(r, dict) and r.get("period") in ("Q1", "Q2", "Q3", "Q4") and str(r.get("fiscalYear") or "").isdigit():
            by[int(r["fiscalYear"]) * 4 + int(r["period"][1])] = r

    def growth(k):
        new, old = by.get(k), by.get(k - 4)
        try:
            days = (datetime.strptime(new["date"], "%Y-%m-%d") - datetime.strptime(old["date"], "%Y-%m-%d")).days
            a, b = float(new["revenue"]), float(old["revenue"])
        except (TypeError, KeyError, ValueError):
            return None
        return a / b - 1 if b > 0 and 350 <= days <= 380 else None
    if not by:
        return None, None, None
    top = max(by, key=lambda k: str(by[k].get("date")))
    return growth(top), growth(top - 1), by[top].get("date")


def fetch_ticker(t):
    inc = fmp("income-statement", {"symbol": t, "period": "quarter", "limit": 6}) or []
    r = fmp("ratios-ttm", {"symbol": t}) or []
    p = fmp("profile", {"symbol": t}) or []
    cf = fmp("cash-flow-statement", {"symbol": t, "period": "quarter", "limit": 8}) or []
    r0 = r[0] if isinstance(r, list) and r else (r if isinstance(r, dict) else {})
    p0 = p[0] if isinstance(p, list) and p else (p if isinstance(p, dict) else {})
    def pick(d, *names):
        for n in names:
            if d.get(n) is not None:
                return d[n]
        return None
    lvl, prv, rev_asof = year_growth(inc)
    ps = pick(r0, "priceToSalesRatioTTM", "priceToSalesTTM", "priceSalesRatioTTM")
    it = pick(r0, "inventoryTurnoverTTM", "inventoryTurnover")
    nm = pick(r0, "netProfitMarginTTM", "netProfitMarginTtm")
    # ── supply-side (cash flow, quarterly) — the destruction / Druckenmiller layer ──
    capex_ttm = _ttm(cf, "capitalExpenditure", 4, 0)
    capex_prev = _ttm(cf, "capitalExpenditure", 4, 4)
    da_ttm = _ttm(cf, "depreciationAndAmortization", 4, 0)
    fcf_ttm = _ttm(cf, "freeCashFlow", 4, 0)
    ni_ttm = _ttm(cf, "netIncome", 4, 0)
    cap_abs = abs(capex_ttm) if capex_ttm is not None else None
    capp_abs = abs(capex_prev) if capex_prev is not None else None
    capex_yoy = round((cap_abs / capp_abs - 1) * 100, 1) if (cap_abs and capp_abs) else None
    capex_to_da = round(cap_abs / abs(da_ttm), 2) if (cap_abs is not None and da_ttm) else None
    money_losing = bool((ni_ttm is not None and ni_ttm < 0) or (fcf_ttm is not None and fcf_ttm < 0))
    capex_cut = bool((capex_yoy is not None and capex_yoy < 0) or (capex_to_da is not None and capex_to_da < 1.0))
    return {"ticker": t, "name": p0.get("companyName"), "sector": p0.get("sector"),
            "industry": p0.get("industry"), "mkt_cap": p0.get("mktCap") or p0.get("marketCap"),
            "rev_growth_yoy": round(lvl * 100, 1) if lvl is not None else None,
            "rev_growth_basis": "same_fiscal_quarter_a_year_earlier", "rev_growth_as_of": rev_asof,
            "rev_accel_pp": round((lvl - prv) * 100, 1) if (lvl is not None and prv is not None) else None,
            "ps_ttm": round(ps, 2) if ps is not None else None,
            "rev_to_mcap_pct": round(100.0 / ps, 1) if ps else None,
            "inv_turnover": round(it, 2) if it is not None else None,
            "net_margin_pct": round(nm * 100, 1) if nm is not None else None,
            "capex_yoy_pct": capex_yoy, "capex_to_da": capex_to_da,
            "money_losing": money_losing, "capex_cut": capex_cut,
            "capex_under_replacement": bool(capex_to_da is not None and capex_to_da < 1.0),
            "druckenmiller_setup": bool(money_losing and capex_to_da is not None and capex_to_da < 1.0)}


def zify(rows, field):
    vals = [r[field] for r in rows if r.get(field) is not None]
    if len(vals) < 8:
        return
    m, sd = mean(vals), (stdev(vals) if len(vals) > 1 else 0)
    for r in rows:
        if r.get(field) is not None and sd:
            r[f"z_{field}"] = round(max(-3, min(3, (r[field] - m) / sd)), 2)


def group_for(r):
    ind = (r.get("industry") or "").lower()
    sec = (r.get("sector") or "").lower()
    if "semiconductor" in ind:
        return "COMPUTERS_ELECTRONICS", 1.0
    if "technology" in sec or "communication" in ind or "hardware" in ind or "electronic" in ind:
        return "COMPUTERS_ELECTRONICS", 0.9
    # finer-grained Census M3 buckets within industrials — give each name its OWN industry backlog
    if "industrial" in sec or "aerospace" in ind or "defense" in ind or "electrical" in ind or "machinery" in ind:
        if "aerospace" in ind or "defense" in ind:
            return "AEROSPACE_DEFENSE", 1.0
        if "electrical" in ind:
            return "ELECTRICAL_EQUIP", 1.0
        if "machinery" in ind:
            return "MACHINERY", 1.0
        return "TOTAL_MFG", 1.0
    return "TOTAL_MFG", 0.6


def log_signals(top, regime):
    try:
        tbl = DDB.Table(SIGNALS_TABLE)
        now = datetime.now(timezone.utc)
        d0 = now.strftime("%Y-%m-%d")
        n = 0
        for r in top:
            q = fmp("quote-short", {"symbol": r["ticker"]}) or []
            px = (q[0].get("price") if isinstance(q, list) and q else None)
            if not px:
                continue
            windows = [5, 21, 63]
            item = {
                "signal_id": f"bottleneck-boom#{r['ticker']}#{d0}",
                "signal_type": "bottleneck_boom",
                "signal_value": str(r["boom_score"]),
                "predicted_direction": "UP",
                "confidence": Decimal(str(min(0.75, round(0.45 + r["boom_score"] / 250, 2)))),
                "measure_against": "ticker",
                "baseline_price": str(px),
                "benchmark": "SPY",
                "check_windows": [f"day_{w}" for w in windows],
                "check_timestamps": {f"day_{w}": (now + timedelta(days=w)).isoformat() for w in windows},
                "outcomes": {}, "accuracy_scores": {},
                "logged_at": now.isoformat(), "logged_epoch": int(now.timestamp()),
                "status": "pending", "schema_version": "2",
                "horizon_days_primary": 21,
                "regime_at_log": regime or "UNKNOWN",
                "ttl": int(now.timestamp()) + 120 * 86400,
                "metadata": {"boom_score": str(r["boom_score"]), "group": r["pressure_group"],
                             "rev_accel_pp": str(r.get("rev_accel_pp")), "engine": "bottleneck-boom", "v": VERSION},
                "rationale": (f"{r['ticker']} boom {r['boom_score']}: rev {r.get('rev_growth_yoy')}% yoy "
                              f"(accel {r.get('rev_accel_pp')}pp), rev/mcap {r.get('rev_to_mcap_pct')}%, "
                              f"group {r['pressure_group']} pressure {r.get('group_pressure')}"),
            }
            tbl.put_item(Item=item)
            n += 1
        return n
    except Exception as e:
        print(f"[signals] {str(e)[:90]}")
        return 0


CAP_UTIL = {   # FRED G17 capacity utilization per pressure group (probe-tolerant)
    "TOTAL_MFG": "CUMFNS",
    "COMPUTERS_ELECTRONICS": "CAPUTLG3344S",
    "MACHINERY": "CAPUTLG333S",
    "ELECTRICAL_EQUIP": "CAPUTLG335S",
    "AEROSPACE_DEFENSE": "CAPUTLG3364T9S",
}


def _slope6_pts(pts):
    return round(pts[-1][1] - pts[-7][1], 2) if len(pts) >= 7 else None


def _median(xs):
    s = sorted(xs)
    return s[len(s) // 2] if s else None


def industry_supply(rows, pressure):
    """Layer 0 — the supply / capital-cycle side. Per group: capex destruction, money-losing
    share, capacity utilization level+trend → capital-cycle phase + supply_cycle_score.
    Phases: SCARCITY_BUILDING (Druckenmiller sweet spot, supply exiting) / TIGHT (boom) /
    CAPACITY_FLOODING (Marks warning, capital piling in) / GLUT (oversupply, seeds next scarcity)."""
    by_g = {}
    for r in rows:
        by_g.setdefault(r.get("pressure_group"), []).append(r)
    groups = {}
    for g in GROUPS:
        members = by_g.get(g, [])
        n = len(members)
        cy = [r["capex_yoy_pct"] for r in members if r.get("capex_yoy_pct") is not None]
        cda = [r["capex_to_da"] for r in members if r.get("capex_to_da") is not None]
        ent = {
            "n_companies": n,
            "capex_yoy_median": round(_median(cy), 1) if cy else None,
            "capex_to_da_median": round(_median(cda), 2) if cda else None,
            "pct_money_losing": round(100 * sum(1 for r in members if r.get("money_losing")) / n) if n else None,
            "pct_capex_cut": round(100 * sum(1 for r in members if r.get("capex_cut")) / n) if n else None,
            "pct_druckenmiller": round(100 * sum(1 for r in members if r.get("druckenmiller_setup")) / n) if n else None,
        }
        ucu = fred(CAP_UTIL.get(g, ""), start="2000-01-01") if CAP_UTIL.get(g) else []
        if ucu:
            ent["cap_util"] = round(ucu[-1][1], 1)
            ent["cap_util_z"] = z_latest([v for _, v in ucu])
            ent["cap_util_6mo_chg"] = _slope6_pts(ucu)
            ent["cap_util_as_of"] = ucu[-1][0]
        dem = (pressure.get(g) or {}).get("direction")
        cm = ent.get("capex_yoy_median"); ml = ent.get("pct_money_losing") or 0
        util = ent.get("cap_util_z"); util_tr = ent.get("cap_util_6mo_chg")
        capex_falling = (cm is not None and cm < 0) or ((ent.get("pct_capex_cut") or 0) >= 50)
        capex_surging = (cm is not None and cm >= 20)
        util_high = (util is not None and util >= 0.5)
        util_low = (util is not None and util <= -0.5)
        phase, score = "NEUTRAL", 50
        if capex_falling and ml >= 30 and not util_low:
            phase, score = "SCARCITY_BUILDING", 80
        elif capex_surging and util_high:
            phase, score = "CAPACITY_FLOODING", 30
        elif util_high and dem in ("OPENING", "PEAKING"):
            phase, score = "TIGHT", 62
        elif util_low and not capex_falling:
            phase, score = "GLUT", 22
        ent["capital_cycle_phase"] = phase
        ent["supply_cycle_score"] = score
        ent["demand_direction"] = dem
        # rough months-to-tightness proxy: deeper capex cuts + rising util => sooner (#5)
        if phase == "SCARCITY_BUILDING":
            depth = abs(cm) if cm is not None else 10
            ent["est_months_to_tightness"] = max(6, min(24, round(24 - depth * 0.4 - (util_tr or 0) * 8)))
        groups[g] = ent
    return groups


COMMODITY_MAP = {   # commodity -> FRED price series + representative producers (in the scan)
    "CRUDE_OIL": {"fred": "MCOILWTICO", "tickers": ["DVN", "APA", "CTRA", "OXY", "EQT", "AR", "RRC", "MTDR"]},
    "NATGAS": {"fred": "MHHNGSP", "tickers": ["EQT", "AR", "RRC", "CTRA"]},
    "COPPER": {"fred": "PCOPPUSDM", "tickers": ["FCX", "SCCO"]},
    "ALUMINUM": {"fred": "PALUMUSDM", "tickers": ["AA"]},
    "STEEL_IRON": {"fred": "WPU101", "tickers": ["NUE", "STLD", "X", "CLF"]},
}


def commodity_cycle(rows):
    """#7 — 'the cure for low prices is low prices': flag commodities whose price is DEPRESSED
    while the producers are CUTTING supply (capex), the setup that precedes a price recovery."""
    by_t = {r["ticker"]: r for r in rows}
    out = {}
    for name, cfg in COMMODITY_MAP.items():
        pts = fred(cfg["fred"], start="2005-01-01")
        if not pts:
            continue
        vals = [v for _, v in pts]
        pz = z_latest(vals)
        yy = yoy_series(pts)
        caps = [by_t[t]["capex_yoy_pct"] for t in cfg["tickers"]
                if by_t.get(t) and by_t[t].get("capex_yoy_pct") is not None]
        cap_med = _median(caps) if caps else None
        supply_exiting = bool(cap_med is not None and cap_med < 0)
        price_depressed = bool(pz is not None and pz <= -0.4)
        # which companies / sector are behind this commodity, and who is cutting
        producers = []
        for t in cfg["tickers"]:
            rr = by_t.get(t)
            if rr:
                producers.append({"ticker": t, "sector": rr.get("sector"), "industry": rr.get("industry"),
                                  "capex_yoy_pct": rr.get("capex_yoy_pct"), "capex_to_da": rr.get("capex_to_da"),
                                  "money_losing": rr.get("money_losing")})
            else:
                producers.append({"ticker": t})
        _inds = [p["industry"] for p in producers if p.get("industry")]
        _secs = [p["sector"] for p in producers if p.get("sector")]
        out[name] = {
            "price": round(vals[-1], 2), "price_z": pz,
            "price_yoy_pct": round(yy[-1] * 100, 1) if yy else None, "as_of": pts[-1][0],
            "producer_capex_yoy_med": round(cap_med, 1) if cap_med is not None else None,
            "producer_sector": max(set(_secs), key=_secs.count) if _secs else None,
            "producer_industry": max(set(_inds), key=_inds.count) if _inds else None,
            "producers": producers,
            "n_producers_cutting": sum(1 for p in producers
                                       if p.get("capex_to_da") is not None and p["capex_to_da"] < 1),
            "supply_exiting": supply_exiting, "price_depressed": price_depressed,
            "cure_for_low_prices_setup": bool(price_depressed and supply_exiting),
        }
    return out


def log_early(calls, regime):
    """#5 — log early supply-bottleneck calls as their OWN signal family, graded on LONG
    forward windows (6/12/18mo) since capital-cycle theses take 18-24 months to ripen."""
    try:
        tbl = DDB.Table(SIGNALS_TABLE)
        now = datetime.now(timezone.utc)
        d0 = now.strftime("%Y-%m-%d")
        n = 0
        for r in calls:
            q = fmp("quote-short", {"symbol": r["ticker"]}) or []
            px = (q[0].get("price") if isinstance(q, list) and q else None)
            if not px:
                continue
            windows = [126, 252, 378]
            item = {
                "signal_id": f"supply-bottleneck-early#{r['ticker']}#{d0}",
                "signal_type": "supply_bottleneck_early",
                "signal_value": str(r["early_bottleneck_score"]),
                "predicted_direction": "UP",
                "confidence": Decimal(str(min(0.70, round(0.40 + r["early_bottleneck_score"] / 300, 2)))),
                "measure_against": "ticker", "baseline_price": str(px), "benchmark": "SPY",
                "check_windows": [f"day_{w}" for w in windows],
                "check_timestamps": {f"day_{w}": (now + timedelta(days=w)).isoformat() for w in windows},
                "outcomes": {}, "accuracy_scores": {},
                "logged_at": now.isoformat(), "logged_epoch": int(now.timestamp()),
                "status": "pending", "schema_version": "2",
                "horizon_days_primary": 252,
                "regime_at_log": regime or "UNKNOWN",
                "ttl": int(now.timestamp()) + 420 * 86400,
                "metadata": {"early_score": str(r["early_bottleneck_score"]), "group": r["pressure_group"],
                             "phase": r.get("capital_cycle_phase"), "capex_yoy": str(r.get("capex_yoy_pct")),
                             "money_losing": str(r.get("money_losing")), "engine": "bottleneck-boom", "v": VERSION},
                "rationale": (f"{r['ticker']} EARLY bottleneck {r['early_bottleneck_score']}: "
                              f"{r['pressure_group']} {r.get('capital_cycle_phase')}; "
                              f"capex {r.get('capex_yoy_pct')}% yoy, capex/D&A {r.get('capex_to_da')}, "
                              f"money_losing={r.get('money_losing')} — supply exiting, 18-24mo thesis."),
            }
            tbl.put_item(Item=item)
            n += 1
        return n
    except Exception as e:
        print(f"[early] {str(e)[:90]}")
        return 0


def lambda_handler(event=None, context=None):
    t0 = time.time()
    pressure, used, failed = industry_pressure()
    phys = physical_throughput()
    text_signal = constraint_language()
    labor = labor_bottleneck()
    trade = trade_policy_bottleneck()
    capacity = capacity_response()
    cap_avail = capital_availability()
    inventory = inventory_signal()
    backwardn = backwardation()
    cot = commercial_positioning()
    universe, src = load_universe()
    universe = list(dict.fromkeys(list(universe) + CYCLICAL_UNIVERSE))[:96]  # add cyclical pond for #2
    rows = []
    with ThreadPoolExecutor(max_workers=8) as ex:
        futs = {ex.submit(fetch_ticker, t): t for t in universe}
        for f in as_completed(futs):
            try:
                rows.append(f.result())
            except Exception as e:
                print(f"[ticker] {futs[f]}: {str(e)[:50]}")
    rows = [r for r in rows if r.get("rev_growth_yoy") is not None]
    for f in ("rev_growth_yoy", "rev_accel_pp", "rev_to_mcap_pct", "inv_turnover"):
        zify(rows, f)
    for r in rows:
        g, w = group_for(r)
        r["pressure_group"] = g
        gp = (pressure.get(g) or {}).get("pressure_0_100")
        if g == "COMPUTERS_ELECTRONICS":
            strain = ((pressure.get("SEMIS_IP_STRAIN") or {}).get("ip_yoy_z") or 0)
            gp = min(100, (gp or 50) + 6 * max(0, strain))
        r["group_pressure"] = round(gp, 1) if gp is not None else None
        comp = (0.35 * (r.get("z_rev_accel_pp") or 0) + 0.25 * (r.get("z_rev_growth_yoy") or 0)
                + 0.25 * (r.get("z_rev_to_mcap_pct") or 0) + 0.15 * (r.get("z_inv_turnover") or 0))
        base = 50 + 14 * comp
        shade = 0.6 + 0.4 * ((gp if gp is not None else 50) / 100) * w
        r["boom_score"] = round(max(0, min(100, base * shade)), 1)
    # ── Layer 0: supply / capital-cycle (#1 destruction, #2 Druckenmiller, #3 phase, #4 supply-weighted) ──
    grp_supply = industry_supply(rows, pressure)
    # Goldratt wiring (READ the existing chokepoint engine, do NOT rebuild) — an irreplaceable
    # supplier that is ALSO in a scarcity-building industry = supply exiting a name nobody can route around
    crit_map = {}
    try:
        _ck = json.loads(S3.get_object(Bucket=BUCKET, Key="data/chokepoint.json")["Body"].read())
        for _lst in ("all_chokepoints", "highest_conviction_book", "confirmed_chokepoint_book",
                     "discovered_chokepoint_book", "industry_leaders", "hidden_chokepoint_book",
                     "cheap_chokepoint_book"):
            for _r in (_ck.get(_lst) or []):
                if isinstance(_r, dict) and _r.get("ticker") and _r.get("criticality") is not None:
                    crit_map[str(_r["ticker"]).upper()] = _r["criticality"]
        for _tk, _v in (_ck.get("structural_names") or {}).items():
            if isinstance(_v, dict) and _v.get("criticality") is not None:
                crit_map.setdefault(str(_tk).upper(), _v["criticality"])
    except Exception as e:
        print(f"[chokepoint] {str(e)[:60]}")
    for r in rows:
        gs = grp_supply.get(r.get("pressure_group")) or {}
        sbase = gs.get("supply_cycle_score", 50)
        r["capital_cycle_phase"] = gs.get("capital_cycle_phase")
        r["chokepoint_criticality"] = crit_map.get(r["ticker"])
        tilt = 0
        if r.get("druckenmiller_setup"):
            tilt += 18
        elif r.get("capex_cut"):
            tilt += 8
        if r.get("money_losing"):
            tilt += 6
        if r.get("capex_yoy_pct") is not None and r["capex_yoy_pct"] > 25:
            tilt -= 10                                  # name is itself flooding capacity
        _crit = r["chokepoint_criticality"]
        if _crit is not None and _crit >= 50 and r["capital_cycle_phase"] == "SCARCITY_BUILDING":
            tilt += 12                                  # Goldratt: binding constraint + supply exiting
            r["chokepoint_in_scarcity"] = True
        r["early_bottleneck_score"] = round(max(0, min(100, sbase + tilt)), 1)
    rows.sort(key=lambda r: -r["boom_score"])
    regime = None
    try:
        bs = json.loads(S3.get_object(Bucket=BUCKET, Key="data/best-setups.json")["Body"].read())
        bvr = bs.get("bond_vol_regime")
        regime = bvr.get("regime") if isinstance(bvr, dict) else bvr
    except Exception:
        pass
    top = rows[:8]
    n_logged = log_signals(top, regime)
    # #2/#5 — early bottleneck calls: money-losing + capex-cutting in scarcity-building industries
    early = sorted([r for r in rows if r.get("capital_cycle_phase") == "SCARCITY_BUILDING"
                    and r.get("druckenmiller_setup")], key=lambda r: -r["early_bottleneck_score"])[:8]
    if not early:                                       # fallback: best early scores in scarcity/glut
        early = sorted([r for r in rows if r.get("capital_cycle_phase") in ("SCARCITY_BUILDING", "GLUT")],
                       key=lambda r: -r["early_bottleneck_score"])[:8]
    # #6 — consensus gap: max conviction when engine sees future tightness but the Street is bearish
    for r in early:
        cg = consensus_growth(r["ticker"])
        r["consensus_fwd_growth_pct"] = cg
        phase_fwd = {"SCARCITY_BUILDING": 1.0, "GLUT": 0.6, "TIGHT": 0.3}.get(r.get("capital_cycle_phase"), 0.2)
        r["consensus_gap_score"] = (round(max(0, min(100, 50 + phase_fwd * 40 - cg * 0.8)), 1)
                                    if cg is not None else None)
        mt = margin_trend(r["ticker"])
        if mt:
            r["op_margin_now"] = mt["op_margin_now"]
            r["op_margin_trough"] = mt["op_margin_trough"]
            r["margin_inflecting"] = mt["margin_inflecting"]
    n_early = log_early(early, regime)
    # sector clustering — multiple names in one industry cutting capacity = SYSTEMATIC sector bust,
    # a far stronger Druckenmiller signal than an isolated single-company story
    _ind = {}
    for r in early:
        ind = r.get("industry")
        if ind:
            _ind.setdefault(ind, []).append(r["ticker"])
    early_sector_clusters = sorted(
        [{"industry": k, "tickers": v, "n": len(v), "systematic": len(v) >= 2} for k, v in _ind.items()],
        key=lambda x: -x["n"])
    # #3 — capacity-flood warnings: current boom names whose industry is now FLOODING capacity
    flood = [r["ticker"] for r in top
             if (grp_supply.get(r.get("pressure_group")) or {}).get("capital_cycle_phase") == "CAPACITY_FLOODING"]
    phase_counts = {}
    for _g, _e in grp_supply.items():
        ph = _e.get("capital_cycle_phase")
        phase_counts[ph] = phase_counts.get(ph, 0) + 1
    # #7 — commodity cure-for-low-prices module
    commodities = commodity_cycle(rows)
    cure_setups = [k for k, v in commodities.items() if v.get("cure_for_low_prices_setup")]
    # #8 (read side) — corroborate with sibling supply/cycle engines (defensive: never raises)
    cross = {}
    def _rd(key):
        try:
            return json.loads(S3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
        except Exception:
            return None
    for label, key, fields in (
        ("global_business_cycle", "data/global-business-cycle.json", ("phase", "cycle_phase", "regime", "score")),
        ("liquidity_capacity", "data/liquidity-capacity.json", ("regime", "state", "score", "label")),
        ("supply_chain_graph", "data/supply-chain-graph.json", ("stress", "overall_stress", "score", "regime")),
    ):
        j = _rd(key)
        if isinstance(j, dict):
            cross[label] = {f: j.get(f) for f in fields if j.get(f) is not None} or {"keys": list(j.keys())[:8]}
    th = _rd("data/themes-detected.json")
    if isinstance(th, dict):
        themes = th.get("themes") or th.get("detected") or th.get("ranks")
        if isinstance(themes, list):
            cross["supply_inflection_themes"] = [(t.get("name") or t.get("theme") or t.get("ticker"))
                                                 for t in themes[:6] if isinstance(t, dict)]
    ppi = ppi_signal(rows)
    concentration = concentration_signal(rows)
    leading_read = leading_bottleneck_read(pressure, phys, text_signal, labor, trade, capacity, inventory, cap_avail, backwardn, ppi)
    out = {
        "engine": "bottleneck-boom", "version": VERSION,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "duration_s": round(time.time() - t0, 1),
        "industry_pressure": pressure, "physical_throughput": phys, "constraint_language": text_signal, "labor_bottleneck": labor, "trade_policy": trade, "capacity_response": capacity, "capital_availability": cap_avail, "inventory_signal": inventory, "backwardation": backwardn, "commercial_positioning": cot, "ppi_pricing": ppi, "concentration": concentration, "taiwan_semiconductor": taiwan_semi(), "leading_bottleneck_read": leading_read, "fred_used": used, "fred_failed": failed,
        "universe_source": src, "universe_n": len(universe), "scored_n": len(rows),
        "signals_logged": n_logged, "regime_at_log": regime,
        "top_calls": [r["ticker"] for r in top],
        "industry_supply": grp_supply,
        "capital_cycle_phase_counts": phase_counts,
        "capacity_flood_warnings": flood,
        "commodity_cycle": commodities,
        "cure_for_low_prices": cure_setups,
        "cross_engine_confirm": cross,
        "early_signals_logged": n_early,
        "early_bottleneck_calls": [
            {"ticker": r["ticker"], "name": r.get("name"), "score": r["early_bottleneck_score"],
             "group": r["pressure_group"], "phase": r.get("capital_cycle_phase"),
             "sector": r.get("sector"), "industry": r.get("industry"),
             "capex_yoy_pct": r.get("capex_yoy_pct"), "capex_to_da": r.get("capex_to_da"),
             "money_losing": r.get("money_losing"), "net_margin_pct": r.get("net_margin_pct"),
             "rev_growth_yoy": r.get("rev_growth_yoy"),
             "consensus_fwd_growth_pct": r.get("consensus_fwd_growth_pct"),
             "consensus_gap_score": r.get("consensus_gap_score"),
             "chokepoint_criticality": r.get("chokepoint_criticality"),
             "chokepoint_in_scarcity": r.get("chokepoint_in_scarcity", False),
             "op_margin_now": r.get("op_margin_now"), "op_margin_trough": r.get("op_margin_trough"),
             "margin_inflecting": r.get("margin_inflecting", False)} for r in early],
        "early_sector_clusters": early_sector_clusters,
        "ranks": rows[:40],
        "methodology": ("Revenue growth is on the same fiscal quarter a year earlier; acceleration is that growth less the same "
                        "figure one quarter before. Boom = company capture (z-blend: 35% rev acceleration, 25% rev growth, "
                        "25% revenue-to-market-cap [inverse P/S], 15% inventory turnover) shaded by "
                        "industry bottleneck pressure (Census M3 backlog/shipments + new-orders YoY z, "
                        "FRED; semis IP strain bonus). Top calls logged to the closed loop "
                        "(schema v2) and graded vs SPY at 5/21/63d — see /skill.html."),
    }
    S3.put_object(Bucket=BUCKET, Key=OUT_KEY, Body=json.dumps(out, default=str).encode(),
                  ContentType="application/json", CacheControl="public, max-age=1800")
    print(f"[bottleneck] scored={len(rows)} logged={n_logged} in {out['duration_s']}s")
    try:
        chain_guard.lambda_client(region_name="us-east-1").invoke(
            FunctionName="justhodl-bottleneck-research", InvocationType="Event")
    except Exception as e:
        print(f"[bottleneck] research invoke failed: {str(e)[:80]}")
    return {"statusCode": 200, "body": json.dumps({"scored": len(rows), "logged": n_logged})}

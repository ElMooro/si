"""justhodl-physical-econ v2.1.7 (ops 4614)

The Physical/Real Economy signal, institutional restructure: five
weighted SUB-PILLARS computed purely from evidence landed by
justhodl-real-economy-collector (data/warm/real-economy/*) plus the
fleet's own surfaces. Ingestion and computation are separated; every
leg carries an evidence tier, a staleness gate, and a per-leg status
row — absences and staleness are reported, never papered over.

Sub-pillars (weights):
  energy .28 · trade_transport .27 · materials .15 · labor .15 ·
  construction .15
Tier discipline: tier1 legs are load-bearing; tier2 contribute at
half weight; tier3 are OBSERVED ONLY (shown, never scored).
Output: data/physical-economy.json (schema 2.0) + history.
History of this engine: v1.0.x was the flat 5-leg join (ops 4610-13);
v2.0.0 is the full real-economy build (ops 4614).
v2.0.1: copper basis bug fixed (FRED fallback is $/tonne MONTHLY -
the daily window mislabeled it and pinned the leg at 100); rail +
Destatis toll promoted to scored trade legs.
v2.1.0 (Wave 4): DTS wage/customs legs, Cushing + NG storage + US
exports + gas-burn, four FRED cycle legs, regression weather
adjustment (US-48 ex-weather), WEI replication benchmark with a
divergence canary, cushing_squeeze + withheld_stall canaries.
"""
import json
import math
import os
from datetime import datetime, timedelta, timezone

import boto3

BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
OUT_KEY = os.environ.get("S3_KEY_OUT", "data/physical-economy.json")
HIST_KEY = "data/physical-economy-history.json"
WARM = "data/warm/real-economy/"
s3 = boto3.client("s3")

SUB_WEIGHTS = {"energy": 0.28, "trade_transport": 0.27,
               "materials": 0.15, "labor": 0.15,
               "construction": 0.15}


def s3_json(key):
    try:
        return json.loads(s3.get_object(Bucket=BUCKET,
                                        Key=key)["Body"].read())
    except Exception:
        return None


def clamp(v, lo, hi):
    return max(lo, min(hi, v))


def age_days(env):
    try:
        dt = datetime.fromisoformat(env["fetched_at"])
        return (datetime.now(timezone.utc) - dt).total_seconds() / 86400
    except Exception:
        return 999


def series_last_date_age(env):
    se = env.get("series") or []
    if not se:
        return 999
    try:
        d = datetime.fromisoformat(se[-1]["date"]).replace(
            tzinfo=timezone.utc)
        return (datetime.now(timezone.utc) - d).total_seconds() / 86400
    except Exception:
        return 999


def mom_pct(se, recent_n, base_n):
    """Mean of last recent_n vs mean of the base_n before it, %."""
    if len(se) < recent_n + base_n:
        return None
    vals = [o["value"] for o in se]
    r = sum(vals[-recent_n:]) / recent_n
    b = sum(vals[-recent_n - base_n:-recent_n]) / base_n
    return round((r / b - 1) * 100, 2) if b else None


def yoy_pct(se):
    if len(se) < 2:
        return None
    last = se[-1]
    target = last["date"][:4]
    try:
        prev_yr = str(int(target) - 1) + last["date"][4:]
    except Exception:
        return None
    prev = min(se, key=lambda o: abs(
        (datetime.fromisoformat(o["date"])
         - datetime.fromisoformat(prev_yr)).days))
    gap = abs((datetime.fromisoformat(prev["date"])
               - datetime.fromisoformat(prev_yr)).days)
    if gap > 20 or not prev["value"]:
        return None
    return round((last["value"] / prev["value"] - 1) * 100, 2)


def leg_row(leg_id, sub, name, support, detail, tier, status,
            data_age):
    return {"leg_id": leg_id, "sub_pillar": sub, "name": name,
            "expansion_0_100": support, "detail": detail,
            "tier": tier, "status": status,
            "data_age_days": round(data_age, 1) if data_age < 900
            else None}


def warm_leg(leg_id, sub, name, transform, stale_days, tier_hint=None):
    """Load a collector envelope, gate on staleness, run transform ->
    (support, detail) on the envelope. Transform may return None."""
    env = s3_json(WARM + leg_id + ".json")
    if env is None:
        return leg_row(leg_id, sub, name, None, "not landed",
                       tier_hint or "?", "ABSENT", 999)
    tier = env.get("tier", tier_hint or "?")
    st = env.get("status")
    dage = min(series_last_date_age(env), age_days(env) + 0)
    if st != "OK":
        return leg_row(leg_id, sub, name, None,
                       str(env.get("detail"))[:140], tier, st, dage)
    if env.get("series") and series_last_date_age(env) > 150:
        # fetched today, but the series itself ended
        return leg_row(leg_id, sub, name, None,
                       "stale: the last figure is of %s"
                       % str(env["series"][-1].get("date"))[:10], tier,
                       "STALE", series_last_date_age(env))
    if dage > stale_days:
        return leg_row(leg_id, sub, name, None,
                       "stale: data %.1fd old (gate %dd)"
                       % (dage, stale_days), tier, "STALE", dage)
    try:
        sup, detail = transform(env)
    except Exception as e:
        return leg_row(leg_id, sub, name, None,
                       "transform: %s" % str(e)[:120], tier,
                       "FAILED", dage)
    if sup is None:
        return leg_row(leg_id, sub, name, None, detail, tier,
                       "NO_SIGNAL", dage)
    return leg_row(leg_id, sub, name, round(clamp(sup, 0, 100), 1),
                   detail, tier, "OK", dage)


# ── transforms (support scale: 100 = physical expansion) ─────────────
def t_weekly_mom(env, k=4.0, r=4, b=12, label="4w vs prior 12w"):
    se = env["series"]
    m = mom_pct(se, r, b)
    y = yoy_pct(se)
    if m is None:
        return None, "insufficient history"
    d = "%+.1f%% (%s)" % (m, label)
    if y is not None:
        d += " · YoY %+.1f%%" % y
    d += " · latest %s" % se[-1]["value"]
    return 50 + m * k, d


def t_daily_mom(env, k=8.0, r=7, b=28):
    se = env["series"]
    m = mom_pct(se, r, b)
    if m is None:
        return None, "insufficient history"
    return 50 + m * k, "%+.2f%% (7d vs 28d) · latest %s" % (
        m, se[-1]["value"])


def t_claims(env):
    se = env["series"]
    m = mom_pct(se, 4, 26)
    if m is None:
        return None, "insufficient history"
    return 50 - m * 2.0, ("claims 4w avg %+.1f%% vs 26w — inverted · "
                          "latest %s" % (m, int(se[-1]["value"])))


def t_wti_term(env):
    sp = (env.get("metrics") or {}).get("latest_spread")
    if sp is None:
        return None, "no spread"
    state = (env.get("metrics") or {}).get("state")
    # backwardation = physical tightness; mild is fine, extreme is the
    # doctrine crisis precursor -> hump-shaped support
    sup = 60 + sp * 4 if sp <= 1.5 else 66 - (sp - 1.5) * 12
    if sp < 0:
        sup = 50 + sp * 5  # deep contango = demand weakness
    return sup, "c1-c4 $%+.2f (%s) · c1 $%s" % (
        sp, state, (env.get("metrics") or {}).get("c1"))


def t_aisi(env):
    u = (env.get("metrics") or {}).get("capacity_utilization_pct")
    if u is None:
        return None, "no utilization"
    return (u - 65.0) * 2.4 + 30, "capacity utilization %.1f%%" % u


def t_copper(env):
    se = env["series"]
    monthly = "PCOPPUSDM" in str(env.get("source", ""))
    if monthly:
        m = mom_pct(se, 3, 12)
        if m is None:
            return None, "insufficient history"
        return 50 + m * 1.2, ("%+.1f%% (3m vs prior 12m, IMF "
                              "monthly, k=1.2) · $%.0f/tonne"
                              % (m, se[-1]["value"]))
    m = mom_pct(se, 5, 21)
    if m is None:
        return None, "insufficient history"
    return 50 + m * 2.5, "%+.1f%% (1w vs 1m) · $%.3f/lb" % (
        m, se[-1]["value"])


def t_indeed(env):
    # a copy written before Dec 23 2026 holds two indexes a day, all postings first and new postings second
    days = {}
    for o in env["series"]:
        days.setdefault(o["date"], o)
    se = [days[d] for d in sorted(days)]
    m = mom_pct(se, 7, 30)
    if m is None:
        return None, "insufficient history"
    return 50 + m * 6, "postings %+.2f%% (7d vs 30d) · index %.1f" % (
        m, se[-1]["value"])


def t_rail(env):
    se = env.get("series")
    if se:
        return t_monthly_mom(env, k=5.0)
    mx = env.get("metrics") or {}
    if mx.get("weekly_carloads"):
        return None, ("weekly print only: %.0f carloads"
                      % mx["weekly_carloads"])
    return None, "no data"


def t_yoy_sum(env, n=20, center=4.0, k=4.0, unit="$M/d"):
    """Sum of last n obs vs the n obs ending ~364d earlier, YoY%.
    Built for DTS daily flows (weekly seasonality washes out)."""
    se = env["series"]
    if len(se) < n + 5:
        return None, "insufficient history"
    cur = sum(o["value"] for o in se[-n:])
    end = datetime.fromisoformat(se[-1]["date"]) - timedelta(days=364)
    idx = None
    for i2 in range(len(se) - 1, -1, -1):
        if datetime.fromisoformat(se[i2]["date"]) <= end:
            idx = i2
            break
    if idx is None or idx + 1 < n:
        return None, "no prior-year window"
    prev = sum(o["value"] for o in se[idx - n + 1:idx + 1])
    if not prev:
        return None, "zero base"
    y = (cur / prev - 1) * 100
    return 50 + (y - center) * k, ("%+.1f%% YoY (%dd sums) · latest "
                                   "%.0f %s"
                                   % (y, n, se[-1]["value"], unit))


def t_ng_storage(env):
    se = env["series"]
    if len(se) < 260:
        return None, "need 5y history"
    cur = se[-1]["value"]
    tgt = datetime.fromisoformat(se[-1]["date"])
    peers = []
    for yb in (1, 2, 3, 4, 5):
        want = tgt - timedelta(days=364 * yb)
        near = min(se, key=lambda o: abs(
            (datetime.fromisoformat(o["date"]) - want).days))
        if abs((datetime.fromisoformat(near["date"])
                - want).days) <= 10:
            peers.append(near["value"])
    if len(peers) < 3:
        return None, "peer weeks missing"
    avg = sum(peers) / len(peers)
    dev = (cur / avg - 1) * 100
    return 50 - dev * 0.6, ("%+.1f%% vs %d-yr same-week avg · "
                            "%.0f Bcf (deficit = heavy burn = "
                            "activity)" % (dev, len(peers), cur))


def t_cushing(env):
    se = env["series"]
    if len(se) < 40:
        return None, "insufficient history"
    vals = [o["value"] for o in se]
    lo, hi = min(vals), max(vals)
    cur = vals[-1]
    pos = (cur - lo) / (hi - lo) * 100 if hi > lo else 50
    return 50 + (50 - pos) * 0.4, ("%.0f kbbl · %.0f%% of %dw range "
                                   "(low = delivery-point tightness)"
                                   % (cur, pos, len(vals)))


def t_isratio(env):
    se = env["series"]
    m = mom_pct(se, 3, 12)
    if m is None:
        return None, "insufficient history"
    return 50 - m * 12, ("ratio %+.1f%% (3m vs 12m, inverted — "
                         "rising = inventory glut) · %.2f"
                         % (m, se[-1]["value"]))


def t_monthly_mom(env, k=6.0):
    se = env["series"]
    if len(se) < 15:
        return None, "insufficient history"
    m = mom_pct(se, 3, 12)
    y = yoy_pct(se)
    d = "%+.1f%% (3m vs prior 12m)" % m if m is not None else ""
    if y is not None:
        d += " · YoY %+.1f%%" % y
    if m is None:
        return None, "no momentum"
    return 50 + m * k, d + " · latest %s" % se[-1]["value"]


# ── fleet-surface legs (computed engines, joined not refetched) ─────
def fleet_legs():
    out = []
    pjm = s3_json("data/pjm-grid.json")
    if pjm:
        # the grid engine keeps its last answer; one days old is no vote
        def pjm_live(block, field):
            try:
                return (datetime.now(timezone.utc) - datetime.fromisoformat(
                    str(block.get(field))[:10]).replace(
                        tzinfo=timezone.utc)).days <= 4
            except Exception:
                return False
        mom = ((pjm.get("load") or {}).get("momentum_8d_pct"))
        if (isinstance(mom, (int, float))
                and pjm_live(pjm.get("load") or {}, "current_ts_ept")):
            out.append(leg_row("pjm_momentum", "energy",
                               "PJM demand momentum (8d)",
                               round(clamp(50 + mom * 10, 0, 100), 1),
                               "%+.2f%% · %s GW"
                               % (mom, (pjm.get("load") or {})
                                  .get("current_gw")),
                               "tier1", "OK", 0))
        sh = ((pjm.get("lmp") or {}).get("shock_state")
              or ((pjm.get("canaries") or {}).get("lmp_spike")
                  or {}).get("state"))
        if (sh in ("CALM", "AMBER", "RED")
                and pjm_live(pjm.get("lmp") or {}, "latest_ts_ept")):
            out.append(leg_row("pjm_lmp_shock", "energy",
                               "PJM power-price shock canary",
                               {"CALM": 65, "AMBER": 35, "RED": 10}[sh],
                               "LMP $%s DoD %s%% · %s"
                               % ((pjm.get("lmp") or {}).get(
                                   "daily_avg"),
                                  (pjm.get("lmp") or {}).get(
                                   "daily_avg_dod_pct"), sh),
                               "tier1", "OK", 0))
    gq = s3_json("data/grid-queue.json")
    if gq:
        nat = gq.get("national") or gq
        ex, hl = nat.get("mw_with_executed_ia"), nat.get(
            "headline_queue_mw")
        if isinstance(ex, (int, float)) and hl:
            share = ex / hl * 100
            # ~15% executed is the STRUCTURAL NORM for interconnection
            # queues (most queued MW never executes) — score deviation
            # from the norm, not the raw ratio (ops 4619).
            out.append(leg_row("grid_buildout", "construction",
                               "Grid buildout quality "
                               "(executed-IA share)",
                               round(clamp(50 + (share - 15.0) * 4.0,
                                           0, 100), 1),
                               "%.1f%% executed (%.0f of %.0f MW) vs "
                               "~15%% structural norm"
                               % (share, ex, hl),
                               "tier1", "OK", 0))
    fp = s3_json("data/freight-pulse.json")
    if fp:
        v = None
        for k in ("pulse", "composite", "score", "z", "z_score"):
            x = fp.get(k)
            if isinstance(x, (int, float)):
                v = x
                break
        if v is None:
            def wf(o, d=0):
                if d > 5 or o is None:
                    return None
                if isinstance(o, dict):
                    for kk, vv in o.items():
                        if isinstance(vv, (int, float)) and kk in (
                                "pulse", "composite", "score", "z"):
                            return float(vv)
                    for vv in o.values():
                        r0 = wf(vv, d + 1)
                        if r0 is not None:
                            return r0
                if isinstance(o, list):
                    for vv in o[:20]:
                        r0 = wf(vv, d + 1)
                        if r0 is not None:
                            return r0
                return None
            v = wf(fp)
        if v is not None:
            # the freight engine's composite runs from -100 to +100 around zero
            sup = clamp(50 + v / 2.0, 0, 100)
            out.append(leg_row("freight_pulse", "trade_transport",
                               "Freight pulse", round(sup, 1),
                               "engine reading %s" % v, "tier1",
                               "OK", 0))
    pc = s3_json("data/port-cargo.json")
    if pc and pc.get("fetch_status") == "OK":
        seas = pc.get("seasonal_baseline") or {}
        v = (seas.get("seasonal_chg_pct")
             if seas.get("status") == "OK" else None)
        basis = "same-week vs 1-3y prior"
        if v is None:
            v = (pc.get("global_pulse") or {}).get("total_chg_pct")
            basis = "7d vs 28d"
        if isinstance(v, (int, float)):
            out.append(leg_row("port_tonnage", "trade_transport",
                               "Port cargo tonnage momentum",
                               round(clamp(50 + v * 2.5, 0, 100), 1),
                               "%+.1f%% (%s) · %s ports"
                               % (v, basis,
                                  pc.get("n_ports_with_data")),
                               "tier1", "OK",
                               pc.get("data_age_days") or 0))
    al = s3_json("data/asia-leads.json")
    if al:
        def wff(o, names, d=0):
            if d > 6 or o is None:
                return None
            if isinstance(o, dict):
                for kk, vv in o.items():
                    if (isinstance(vv, (int, float))
                            and any(n in kk.lower() for n in names)):
                        return float(vv)
                for vv in o.values():
                    r0 = wff(vv, names, d + 1)
                    if r0 is not None:
                        return r0
            if isinstance(o, list):
                for vv in o[:24]:
                    r0 = wff(vv, names, d + 1)
                    if r0 is not None:
                        return r0
            return None
        v = wff(al, ("kr_flash", "kr_exports_yoy", "flash_yoy",
                     "exports_yoy"))
        if v is not None:
            out.append(leg_row("kr_exports", "trade_transport",
                               "Korea first-20-days exports (YoY)",
                               round(clamp(50 + v * 1.2, 0, 100), 1),
                               "KR flash %+.1f%% YoY — fastest hard "
                               "trade print" % v, "tier1", "OK", 0))
    ac = s3_json("data/air-cargo.json")
    if ac:
        v = None
        for k in ("yoy_pct", "momentum_pct", "composite", "score"):
            x = ac.get(k)
            if isinstance(x, (int, float)):
                v = x
                break
        if v is not None:
            out.append(leg_row("air_cargo", "trade_transport",
                               "Air cargo",
                               round(clamp(50 + v * 2, 0, 100), 1),
                               "engine reading %+.1f" % v, "tier1",
                               "OK", 0))
    return out


REGISTRY = [
    # (leg_id, sub, name, transform, stale_days)
    ("eia930_us48", "energy", "US-48 electricity demand (daily)",
     lambda e: t_daily_mom(e, k=8), 5),
    ("eia930_ercot", "energy", "ERCOT demand — 2nd AI hub (daily)",
     lambda e: t_daily_mom(e, k=8), 5),
    ("eia_distillate", "energy",
     "Distillate supplied — diesel IS freight",
     lambda e: t_weekly_mom(e, k=4), 14),
    ("eia_gasoline", "energy", "Gasoline supplied — miles driven",
     lambda e: t_weekly_mom(e, k=4), 14),
    ("eia_jet", "energy", "Jet fuel supplied",
     lambda e: t_weekly_mom(e, k=3), 14),
    ("eia_refinery", "energy", "Refinery crude inputs",
     lambda e: t_weekly_mom(e, k=3), 14),
    ("wti_term", "energy", "WTI term structure (doctrine leg)",
     t_wti_term, 6),
    ("chokepoints", "trade_transport",
     "Global chokepoint transits (daily)",
     lambda e: t_daily_mom(e, k=6), 8),
    ("tsa", "trade_transport", "TSA checkpoint throughput (daily)",
     lambda e: t_daily_mom(e, k=5), 6),
    ("aisi_steel", "materials", "Raw steel capacity utilization",
     t_aisi, 12),
    ("copper", "materials", "Dr. Copper (priced, tier-2)",
     t_copper, 6),
    ("aar_rail", "trade_transport", "Rail freight carloads",
     t_rail, 45),
    ("destatis_toll", "trade_transport",
     "DE truck-toll mileage (daily)",
     lambda e: t_daily_mom(e, k=6), 15),
    ("fred_claims", "labor", "Initial claims (inverted)",
     t_claims, 14),
    ("dts_withheld", "labor", "Withheld taxes — daily wage read",
     lambda e: t_yoy_sum(e, 20, 4.0, 4.0), 8),
    ("dts_customs", "trade_transport",
     "Customs duties — daily imports proxy",
     lambda e: t_yoy_sum(e, 20, 0.0, 1.2, "$M/d"), 8),
    ("eia_exports", "trade_transport",
     "US crude + product exports (weekly)",
     lambda e: t_weekly_mom(e, k=3), 14),
    ("eia_cushing", "energy", "Cushing stocks (WTI squeeze gauge)",
     t_cushing, 14),
    ("eia_ng_storage", "energy", "NG storage vs 5y same-week",
     t_ng_storage, 14),
    ("eia930_gasburn", "energy", "Gas burn for power (daily)",
     lambda e: t_daily_mom(e, k=6), 6),
    ("fred_neworder", "materials", "Core capex orders (monthly)",
     lambda e: t_monthly_mom(e, k=5), 60),
    ("fred_isratio", "materials", "Inventories/sales (inverted)",
     t_isratio, 75),
    ("fred_awhman", "labor", "Manufacturing weekly hours",
     lambda e: t_monthly_mom(e, k=15), 60),
    ("fred_ttlcons", "construction", "Construction spending",
     lambda e: t_monthly_mom(e, k=4), 75),
    ("indeed_postings", "labor", "Indeed job postings (daily)",
     t_indeed, 8),
    ("fred_hours", "labor", "Aggregate weekly hours (monthly)",
     lambda e: t_monthly_mom(e, k=10), 60),
    ("fred_houst", "construction", "Housing starts (monthly)",
     lambda e: t_monthly_mom(e, k=3), 60),
    ("fred_permit", "construction", "Building permits (monthly)",
     lambda e: t_monthly_mom(e, k=3), 60),
]

OBSERVED_ONLY = ["acc_cab", "fbx", "fred_wei"]


def label_for(score):
    if score is None:
        return "NO DATA"
    if score >= 62:
        return "EXPANSION"
    if score >= 45:
        return "NEUTRAL"
    return "CONTRACTION"


def lambda_handler(event, context):
    now = datetime.now(timezone.utc)
    legs = []
    for leg_id, sub, name, tr, gate in REGISTRY:
        legs.append(warm_leg(leg_id, sub, name, tr, gate))
    legs.extend(fleet_legs())

    # Wave-4 weather adjustment: regress US-48 load on national CDD
    # over ~60 aligned days; score momentum of the RESIDUAL so a heat
    # wave cannot impersonate a datacenter.
    try:
        le = s3_json(WARM + "eia930_us48.json") or {}
        ce = s3_json(WARM + "noaa_degree_days.json") or {}
        ls, cs = le.get("series") or [], ce.get("series") or []
        if len(ls) >= 35 and len(cs) >= 45:
            cmap = {o["date"]: o["value"] for o in cs}
            pairs = [(o["value"], cmap[o["date"]]) for o in ls
                     if o["date"] in cmap][-60:]
            if len(pairs) >= 30:
                n0 = len(pairs)
                mx = sum(p[0] for p in pairs) / n0
                my = sum(p[1] for p in pairs) / n0
                var = sum((p[1] - my) ** 2 for p in pairs)
                beta = (sum((p[0] - mx) * (p[1] - my)
                            for p in pairs) / var) if var else 0.0
                resid = [{"date": o["date"],
                          "value": o["value"]
                          - beta * cmap[o["date"]]}
                         for o in ls if o["date"] in cmap]
                m = mom_pct(resid, 7, 21)
                if m is not None:
                    legs.append(leg_row(
                        "us48_exweather", "energy",
                        "US-48 demand EX-WEATHER (regression)",
                        round(clamp(50 + m * 8, 0, 100), 1),
                        "%+.2f%% (7d vs 21d residual) · beta "
                        "%.1f GWh/CDD over %d aligned days"
                        % (m, beta, len(pairs)),
                        "tier1", "OK", 0))
    except Exception as e:
        print(f"[phys] ex-weather: {e}")

    observed = []
    for oid in OBSERVED_ONLY:
        env = s3_json(WARM + oid + ".json")
        if env:
            observed.append({"leg_id": oid, "tier": env.get("tier"),
                             "status": env.get("status"),
                             "metrics": env.get("metrics"),
                             "detail": str(env.get("detail"))[:120]})

    subs = {}
    for sp in SUB_WEIGHTS:
        rows = [x for x in legs if x["sub_pillar"] == sp]
        num = den = 0.0
        live = 0
        for x in rows:
            if x["expansion_0_100"] is None:
                continue
            w = 1.0 if x["tier"] == "tier1" else 0.5
            num += w * x["expansion_0_100"]
            den += w
            live += 1
        subs[sp] = {"score": round(num / den, 1) if den else None,
                    "label": label_for(num / den if den else None),
                    "n_live": live, "n_total": len(rows)}

    scored = {p: d["score"] for p, d in subs.items()
              if d["score"] is not None}
    composite = None
    if scored:
        wsum = sum(SUB_WEIGHTS[p] for p in scored)
        composite = round(sum(SUB_WEIGHTS[p] * scored[p]
                              for p in scored) / wsum, 1)
    n_live = sum(d["n_live"] for d in subs.values())
    conf = ("HIGH" if n_live >= 14 else
            "MEDIUM" if n_live >= 9 else "LOW")
    lab = label_for(composite)
    if lab == "EXPANSION":
        tilt = ("physical economy accelerating — supports the "
                "cyclical / power-equipment sleeve (GEV, EME, NVT, "
                "transports)")
    elif lab == "CONTRACTION":
        tilt = ("physical economy rolling over — fade cyclicals; "
                "watch diesel, chokepoints and power demand for "
                "confirmation")
    else:
        tilt = "physical economy mixed — no cyclical edge either way"

    # doctrine canaries
    canaries = {}
    wt = next((x for x in legs if x["leg_id"] == "wti_term"), None)
    if wt and wt["status"] == "OK":
        env = s3_json(WARM + "wti_term.json") or {}
        sp = (env.get("metrics") or {}).get("latest_spread")
        if sp is not None:
            canaries["oil_backwardation"] = {
                "state": ("RED" if sp >= 4 else
                          "AMBER" if sp >= 2 else "CALM"),
                "c1_minus_c4": sp,
                "doctrine": "extreme backwardation = physical "
                            "scarcity, the crisis precursor"}
    ck = s3_json(WARM + "chokepoints.json")
    if ck and ck.get("status") == "OK":
        se = ck.get("series") or []
        if len(se) >= 2 and se[-2]["value"]:
            dod = (se[-1]["value"] / se[-2]["value"] - 1) * 100
            canaries["chokepoint_shock"] = {
                "state": ("RED" if dod <= -25 else
                          "AMBER" if dod <= -12 else "CALM"),
                "dod_pct": round(dod, 1),
                "doctrine": "a one-day collapse in chokepoint "
                            "transits = trade-route disruption"}
    cus = s3_json(WARM + "eia_cushing.json")
    if cus and cus.get("status") == "OK":
        se = cus.get("series") or []
        if len(se) >= 40:
            vals = [o["value"] for o in se]
            lo, hi = min(vals), max(vals)
            pos = ((vals[-1] - lo) / (hi - lo) * 100
                   if hi > lo else 50)
            canaries["cushing_squeeze"] = {
                "state": ("RED" if pos <= 5 else
                          "AMBER" if pos <= 15 else "CALM"),
                "range_position_pct": round(pos, 1),
                "stocks_kbbl": vals[-1],
                "doctrine": "delivery-point stocks at range lows + "
                            "backwardation = physical squeeze"}
    wh = s3_json(WARM + "dts_withheld.json")
    if wh and wh.get("status") == "OK":
        env2 = {"series": wh.get("series") or []}
        try:
            sup2, det2 = t_yoy_sum(env2, 20, 4.0, 4.0)
            y2 = None
            import re as _re
            m2 = _re.search(r"([+-]?\d+\.\d)% YoY", det2 or "")
            if m2:
                y2 = float(m2.group(1))
            if y2 is not None:
                canaries["withheld_stall"] = {
                    "state": ("RED" if y2 <= 0 else
                              "AMBER" if y2 <= 2 else "CALM"),
                    "yoy_pct": y2,
                    "doctrine": "nominal withheld-tax growth under "
                                "2% = aggregate labor income "
                                "stalling"}
        except Exception:
            pass
    wei = s3_json(WARM + "fred_wei.json")
    if wei and wei.get("status") == "OK" and composite is not None:
        wse = wei.get("series") or []
        if wse:
            wv = wse[-1]["value"]
            implied = clamp(50 + wv * 8, 0, 100)
            gap = abs(implied - composite)
            canaries["wei_divergence"] = {
                "state": ("RED" if gap >= 30 else
                          "AMBER" if gap >= 18 else "CALM"),
                "wei": wv, "wei_implied_0_100": round(implied, 1),
                "our_composite": composite,
                "doctrine": "independent NY Fed replication check — "
                            "a wide gap means one of us is wrong; "
                            "investigate"}
    bs = s3_json("data/blackswan-watch.json")
    if bs and (bs.get("strip") or {}).get("alarm"):
        st = bs["strip"]
        bm = bs.get("barometer") or {}
        canaries["blackswan_strip"] = {
            "state": st["alarm"],
            "barometer": bm.get("value"),
            "barometer_label": bm.get("label"),
            "n_red": st.get("n_red"), "n_amber": st.get("n_amber"),
            "n_range_extreme": st.get("n_range_extreme"),
            "list": bs.get("list_name"),
            "doctrine": "Khalid's TV blackswan list as a tail-risk "
                        "alarm strip (observed, never load-bearing)"}
    dxp = s3_json("data/dxy-predict.json")
    if dxp and (dxp.get("dxy") or {}).get("trend_label"):
        dd = dxp["dxy"]
        rsc = dd.get("reversal_score") or 0
        canaries["dxy_predict"] = {
            "state": "AMBER" if abs(rsc) >= 50 else "CALM",
            "trend": dd.get("trend_score"),
            "trend_label": dd.get("trend_label"),
            "reversal": dd.get("reversal_score"),
            "reversal_label": dd.get("reversal_label"),
            "doctrine": "Khalid's DXY-leads family: mechanical "
                        "polarity dials (observed, never "
                        "load-bearing)"}
    from reversal_consumer_context import context as reversal_context
    canaries["liquidity_reversal"] = reversal_context(s3_json("data/liquidity-reversal.json"), now)
    cl = s3_json(WARM + "fred_claims.json")
    if cl and cl.get("status") == "OK":
        se = cl.get("series") or []
        if len(se) >= 5:
            wow = ((se[-1]["value"] / se[-2]["value"]) - 1) * 100 \
                if se[-2]["value"] else 0
            canaries["claims_spike"] = {
                "state": ("RED" if wow >= 15 else
                          "AMBER" if wow >= 8 else "CALM"),
                "wow_pct": round(wow, 1),
                "latest": int(se[-1]["value"])}

    payload = {
        "schema_version": "2.0",
        "engine": "justhodl-physical-econ",
        "as_of": now.isoformat(timespec="seconds"),
        "architecture": "collector(ingest) -> signal(compute); "
                        "tier1 load-bearing, tier2 half-weight, "
                        "tier3 observed-only",
        "sub_pillar_weights": SUB_WEIGHTS,
        "sub_pillars": subs,
        "legs": legs,
        "observed_only": observed,
        "composite_score": composite,
        "composite_label": lab,
        "n_live_legs": n_live,
        "trade_signal": {"signal": lab, "confidence": conf,
                         "tilt": tilt},
        "canaries": canaries,
        "declared_not_public": ["MBA purchase applications",
                                "AIA Architecture Billings Index"],
    }
    s3.put_object(Bucket=BUCKET, Key=OUT_KEY,
                  Body=json.dumps(payload).encode(),
                  ContentType="application/json",
                  CacheControl="max-age=300")
    try:
        hist = s3_json(HIST_KEY) or {"points": []}
        hist["points"].append(
            {"t": now.isoformat(timespec="seconds"), "c": composite,
             "n": n_live,
             **{p: subs[p]["score"] for p in subs}})
        hist["points"] = hist["points"][-400:]
        s3.put_object(Bucket=BUCKET, Key=HIST_KEY,
                      Body=json.dumps(hist).encode(),
                      ContentType="application/json",
                      CacheControl="max-age=300")
    except Exception as e:
        print(f"[phys] history: {e}")
    return {"statusCode": 200,
            "body": json.dumps({"ok": composite is not None
                                and n_live >= 8,
                                "composite": composite,
                                "label": lab, "n_live": n_live,
                                "confidence": conf})}

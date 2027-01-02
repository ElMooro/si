"""justhodl-canary-warroom — the unified Early-Warning War Room aggregator.

Pulls every canary mechanism the platform runs into ONE normalized board:
  1. Macro hard-data leads      (canary-grid: 22 trade/commodity/rates/credit/labor/housing)
  2. Funding plumbing + internals(crisis-canaries: SOFR/repo/deposits/credit/market-internals, 7 families)
  3. Cycle-phase market leadership(leading-markets: markets bucketed vs ACWI)
  4. Dollar direction            (dollar-radar)
  5. Volatility turning points    (vol-radar)
  6. Live alert flips             (alert-sentinel)

+ surfaces the user's own canary PLAYBOOK from the brain (data/brain.json notes),
so the War Room reflects the operator's hard-won early-warning wisdom.

Ranks every firing canary by severity and lead-time, and computes CROSS-MECHANISM
DIVERGENCES (e.g. trade booming while credit tightens) — the split-screen a
top macro desk watches.

OUTPUT  data/canary-warroom.json     SCHEDULE  daily 20:50 UTC (after the feeds)
Real aggregated data — not investment advice.

2.0.0 (2026-11-27, Khalid: "improve the engine ... test it against historical data to calibrate it"):
the barometer is also read on the scale of its own record. justhodl-warroom-weights rebuilds every canary whose
series the warehouse holds through history and counts what the S&P 500 did next (data/canary-record.json); this
engine places today's readings on that scale (key `calibrated`: the level and the three-month turn, each with what
followed readings like it) and marks every canary with its record. Everything published before is still published.
{"dry_run": true} builds the document and writes nothing.
"""
from public_brain_projection import sanitize_public
import watch_plug
import json
import re
from datetime import datetime, timezone

import boto3

try:  # no stock or fund goes out as a buy while Copp says no (Khalid, 2027-01-02; aws/shared/copp_gate_docs.py)
    import copp_gate_docs
    copp_gate_docs.install()
except ImportError:
    pass
S3 = boto3.client("s3", region_name="us-east-1")
BUCKET = "justhodl-dashboard-live"
OUT_KEY = "data/canary-warroom.json"
RECORD_KEY = "data/canary-record.json"
VERSION = "2.1.0"
WATCHED = 12            # the mechanisms the board reads; fewer vote on a day one abstains or has no rows


def gj(key):
    try:
        return json.loads(S3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
    except Exception:
        return None


def _band(stress):
    if stress is None:
        return "NO DATA"
    if stress >= 80:
        return "CRITICAL"
    if stress >= 60:
        return "WARNING"
    if stress >= 40:
        return "ELEVATED"
    if stress >= 20:
        return "WATCH"
    return "CALM"


# ── per-mechanism normalizers → (mechanism_card, [canaries]) ──────────
def norm_macro_grid(d):
    cans = []
    for s in (d.get("signals") or []):
        if not s.get("available"):
            continue
        st = s.get("stress")
        cans.append({"mechanism": "macro_grid", "mech_label": "Macro Leads",
                     "key": s.get("key"), "id": "macro_grid:%s" % s.get("key"),
                     "name": s.get("name"), "stress": st, "band": _band(st),
                     "lead_months": s.get("lead_months"), "sub": s.get("sub_grid"),
                     "value": s.get("value"), "unit": s.get("unit"),
                     "detail": s.get("read"), "firing": (st is not None and st >= 50)})
    card = {"key": "macro_grid", "label": "Macro Hard-Data Leads",
            "score": d.get("early_warning_level"), "band": d.get("band"),
            "headline": d.get("headline"), "n_total": len(cans),
            "n_firing": sum(1 for c in cans if c["firing"]),
            "sub_grids": d.get("sub_grids"), "scale": "0-100 stress"}
    return card, cans


def norm_crisis(d):
    """EVERY individual plumbing/internals member canary as its own row
    (Khalid 2026-07-09). data/crisis-canaries.json carries a full member
    dict {key: {name, family, value, unit, status RED/AMBER/GREEN, detail,
    z, lead}}; family aggregates + alert strings are kept only as the
    fallback if that dict is ever absent."""
    cans = []
    members = d.get("canaries") or {}
    if isinstance(members, dict):
        for key, m in sorted(members.items()):
            if not isinstance(m, dict) or m.get("status") not in (
                    "RED", "AMBER", "GREEN"):
                continue
            st = {"RED": 62, "AMBER": 45, "GREEN": 18}[m["status"]]
            cans.append({"mechanism": "funding",
                         "mech_label": "Funding & Internals",
                         "name": m.get("name") or key,
                         "stress": st, "band": _band(st),
                         "lead_months": (m.get("lead")
                                          if isinstance(m.get("lead"),
                                                        (int, float))
                                          else 0.5),
                         "value": m.get("value"), "unit": m.get("unit"),
                         "detail": "[%s · %s] %s" % (
                             m.get("family") or "?", m["status"],
                             (m.get("detail") or "")[:140]),
                         "firing": m["status"] == "RED"})
    if not cans:   # fallback: legacy family-aggregate + alert view
        for a in (d.get("alerts") or []):
            cans.append({"mechanism": "funding",
                         "mech_label": "Funding & Internals",
                         "name": str(a)[:70], "stress": 62,
                         "band": "WARNING", "lead_months": 0.5,
                         "detail": str(a), "firing": True,
                         "family_member": True})
        for fname, fv in (d.get("families") or {}).items():
            fsc = fv.get("score")
            n = fv.get("n") or 0
            if fsc is None or not n:
                continue
            cans.append({"mechanism": "funding",
                         "mech_label": "Funding & Internals",
                         "name": "Funding family — %s (%d watched)"
                                 % (fname, n),
                         "stress": fsc, "band": _band(fsc),
                         "lead_months": 0.5,
                         "value": "%d red / %d amber" % (
                             fv.get("red") or 0, fv.get("amber") or 0),
                         "detail": "Aggregate of the %d %s-family "
                                   "canaries." % (n, fname),
                         "firing": (fsc or 0) >= 50,
                         "synthetic_family": True, "n_members": n})
    fams = d.get("families") or {}
    card = {"key": "funding", "label": "Funding Plumbing & Market Internals",
            "score": d.get("composite_score"),
            "band": (d.get("level") or "").upper(),
            "headline": d.get("headline") or (d.get("read")),
            "families": {k: {"score": v.get("score"), "red": v.get("red"),
                             "amber": v.get("amber"), "n": v.get("n")}
                         for k, v in fams.items()},
            "n_total": len(cans),
            "n_firing": sum(1 for c in cans if c.get("firing")),
            "scale": "0-100 stress"}
    return card, cans


def norm_leading_markets(d):
    cans = []
    for m in (d.get("markets") or []):
        contracting = (m.get("regime") == "CONTRACTION") or (m.get("rs_state") == "lagging")
        if contracting:
            st = 58 if m.get("regime") == "CONTRACTION" else 48
        elif m.get("regime") == "EXPANSION" and m.get("rs_state") == "leading":
            st = 22
        elif m.get("regime") == "SLOWING":
            st = 40
        else:
            st = 30
        cans.append({"mechanism": "leading_markets", "mech_label": "Market Leadership",
                     "name": "%s (%s)" % (m.get("market") or m.get("etf"), m.get("bucket")),
                     "stress": st, "band": _band(st) if not contracting else "ELEVATED",
                     "lead_months": 3,
                     "value": "%s%% 3m rs" % m.get("rs_3m_pct"),
                     "detail": "%s vs ACWI — %s, %s" % (m.get("market"), m.get("regime"), m.get("rs_state")),
                     "firing": bool(contracting)})
    card = {"key": "leading_markets", "label": "Cycle-Phase Market Leadership",
            "signal": d.get("turning_point_signal"), "headline": d.get("signal_read"),
            "flashing_buckets": d.get("flashing_buckets"), "benchmark": d.get("benchmark"),
            "n_total": len(d.get("markets") or []), "n_firing": len(cans), "scale": "relative strength vs ACWI"}
    return card, cans


def norm_dollar(d):
    research = __import__("dollar_research_context").context(d)
    return {"key":"dollar", "label":"Dollar observations", "score":None,
        "band":"ABSTAIN", "headline":research["note"], "research_context":research,
        "n_total":0, "n_firing":0, "independent_investment_votes":0,
        "calls_eligible":False, "sizing_eligible":False}, []



def norm_vol(d):
    cans = []
    for c in (d.get("spike_canaries") or []):
        if c.get("firing"):
            mx = c.get("max") or 1
            st = round(40 + 25 * (c.get("points", 0) / mx), 0)
        else:
            st = 25
        cans.append({"mechanism": "vol", "mech_label": "Volatility",
                     "name": c.get("label"), "stress": st, "band": _band(st),
                     "lead_months": 0.5, "detail": c.get("detail"),
                     "firing": bool(c.get("firing"))})
    sc = d.get("scores") or {}
    card = {"key": "vol", "label": "Volatility Turning Points", "score": sc.get("spike_risk"),
            "band": d.get("posture"), "headline": d.get("headline"),
            "n_total": len(d.get("spike_canaries") or []), "n_firing": len(cans),
            "scale": "0-100 spike-risk"}
    return card, cans


def _band5(v):
    """5-level display label for the visual barometer."""
    if v is None:
        return "NO DATA"
    return ("CALM" if v < 20 else "GUARDED" if v < 40 else
            "ELEVATED" if v < 60 else "HIGH RISK" if v < 80 else "CRISIS")


def norm_ciss(d):
    """EVERY ECB systemic-stress series the ciss-stress engine carries
    (composite, bond/equity/FX/money-market/fin-intermediary sub-indices,
    correlation, SovCISS, every country) -- one canary per series, stress =
    the series' own percentile of its full history. Defensive to either a
    dict-of-series or list-of-series payload; auto-includes any series the
    self-discovering engine adds later."""
    cans = []
    container = d.get("series") or d.get("indices") or d
    items = (list(container.values()) if isinstance(container, dict)
             else container if isinstance(container, list) else [])
    for s in items:
        if not isinstance(s, dict):
            continue
        st_block = s.get("stats") or s
        pct = st_block.get("pctile")
        if pct is None:
            continue
        label = (s.get("label") or s.get("name") or s.get("key") or "?")
        st = round(float(pct), 1)
        cans.append({"mechanism": "ciss", "mech_label": "CISS (ECB)",
                     "key": str(label), "id": "ciss:%s" % label,
                     "name": "CISS: %s" % label, "stress": st,
                     "band": _band(st), "lead_months": 1,
                     "value": st_block.get("latest"),
                     "unit": "idx (pctile %s)" % pct,
                     "detail": "ECB systemic-stress series at its %sth "
                               "percentile of full history; z=%s, 1y chg "
                               "%s." % (pct, st_block.get("zscore"),
                                        st_block.get("chg_1y")),
                     "firing": st >= 60})
        if len(cans) >= 40:
            break
    comp = next((c for c in cans if "Composite" in c["name"]), None)
    card = {"key": "ciss", "label": "CISS Systemic Stress (ECB)",
            "score": comp.get("stress") if comp else None,
            "band": comp.get("band") if comp else "NO DATA",
            "headline": "Every ECB CISS series as a canary — stress = each "
                        "series' percentile of its own full history.",
            "n_total": len(cans),
            "n_firing": sum(1 for c in cans if c["firing"]),
            "scale": "0-100 (history percentile)"}
    return card, cans


def norm_factor_regime(d):
    """Style-ratio risk-appetite z from the factor-regime engine
    (reuse-don't-rebuild: the radar already computes it)."""
    sc = d.get("risk_appetite_score")
    if sc is None:
        return {"key": "factor_regime", "label": "Factor Risk Appetite",
                "unavailable": True}, []
    st = round(max(0.0, min(100.0, 50 - sc / 2.0)), 1)
    can = {"mechanism": "factor_regime", "mech_label": "Factor Appetite",
           "name": "Style-ratio risk appetite (factor regime)",
           "stress": st, "band": _band(st), "lead_months": 1,
           "value": sc, "unit": "score -100..100",
           "detail": "Signed mean z across the 11 style ratios: %s. "
                     "Deep risk-off appetite in factor leadership precedes "
                     "index-level weakness." % (d.get("risk_appetite_read")
                                                or "?"),
           "firing": st >= 60}
    card = {"key": "factor_regime", "label": "Factor Risk Appetite",
            "score": st, "band": can["band"],
            "headline": "Risk appetite %s (%s) from the 11-ratio style "
                        "radar." % (sc, d.get("risk_appetite_read") or "?"),
            "n_total": 1, "n_firing": int(can["firing"]),
            "scale": "0-100 stress (from -100..100 appetite)"}
    return card, [can]


def norm_cftc(d):
    """Spec-positioning extremes from the COT agent cache -- crowded
    positioning at percentile extremes is a contrarian turn signal in both
    directions."""
    extremes, reversals, n_scored = [], [], 0
    container = (d.get("data") if isinstance(d, dict)
                 and isinstance(d.get("data"), dict) else d)
    values = (container.values() if isinstance(container, dict) else
              container if isinstance(container, list) else [])
    for c in values:
        if not isinstance(c, dict) or "signals" not in c:
            continue
        n_scored += 1
        sig = c.get("signals") or {}
        nm = c.get("name") or c.get("contract") or "?"
        if sig.get("extreme"):
            extremes.append(nm)
        if sig.get("reversal_risk"):
            reversals.append(nm)
    if not n_scored:
        return {"key": "cftc", "label": "CFTC Positioning Extremes",
                "unavailable": True}, []
    n = len(extremes)
    st = round(min(90.0, 25 + 8.0 * n), 1)
    can = {"mechanism": "cftc", "mech_label": "CFTC Positioning",
           "name": "Spec-positioning extremes (%d of %d contracts)"
                   % (n, n_scored),
           "stress": st, "band": _band(st), "lead_months": 2,
           "value": n, "unit": "contracts at extreme",
           "detail": "Extreme: %s. Reversal-risk: %s. Crowded futures "
                     "positioning at percentile extremes marks contrarian "
                     "turn risk both directions."
                     % (", ".join(extremes[:8]) or "none",
                        ", ".join(reversals[:6]) or "none"),
           "firing": n >= 3}
    card = {"key": "cftc", "label": "CFTC Positioning Extremes",
            "score": st, "band": can["band"],
            "headline": "%d of %d COT contracts at positioning extremes; "
                        "%d reversal-risk." % (n, n_scored, len(reversals)),
            "n_total": n_scored, "n_firing": n,
            "scale": "0-100 (from extreme count)"}
    return card, [can]


def norm_global_stress(d):
    """Global Stress Matrix per-instrument rows (Khalid 2026-07-09): the 10
    market TAPE-stress scores (drawdown/vol/trend -- a different metric
    from the RS-based leadership rows) + the credit-tier OAS ladder, each
    already 0-100. Deliberately skipped as double-counts: the escalation
    dimensions and hot_signals (derived composites / echoes of feeds that
    are already canaries here), the eq/bond/global composites (the card
    carries the index), and tier DISPERSION (the CCC-BB member canary is
    already live in the funding mechanism)."""
    from gsi_authority import qualified_score
    if qualified_score(d) is None:
        return ({"key":"global_stress","label":"Global Stress research","score":None,"band":"UNQUALIFIED",
                 "headline":"Descriptive market measurements; no qualified canary or forecast lead time.",
                 "n_total":0,"n_firing":0,"scale":None}, [])
    cans = []
    for arr_key, kind in (("equities", "equity"), ("bonds", "bond")):
        for r in (d.get(arr_key) or []):
            st = r.get("stress")
            if st is None:
                continue
            cans.append({"mechanism": "global_stress",
                         "mech_label": "Global Stress Matrix",
                         "name": "Tape stress — %s (%s)"
                                 % (r.get("market") or "?", kind),
                         "stress": st, "band": _band(st),
                         "lead_months": 0.25,
                         "value": r.get("drawdown_pct"), "unit": "% dd",
                         "detail": "%s · vol pctile %s · vs 200dma %s%%"
                                   % (r.get("level") or "?",
                                      r.get("vol_percentile"),
                                      r.get("below_sma200_pct")),
                         "firing": st >= 55})
    credit = d.get("credit") or d.get("credit_stress") or next(
        (v for v in d.values() if isinstance(v, dict)
         and isinstance(v.get("spreads"), list)), {})
    for r in (credit.get("spreads") or []):
        st = r.get("stress_score")
        if st is None:
            continue
        cans.append({"mechanism": "global_stress",
                     "mech_label": "Global Stress Matrix",
                     "name": "Credit tier — %s" % (r.get("name") or "?"),
                     "stress": st, "band": _band(st), "lead_months": 1,
                     "value": r.get("oas_pct"), "unit": "% OAS",
                     "detail": "%s · 1y pctile %s · 1m chg %sbp"
                               % (r.get("level") or "?",
                                  r.get("percentile_1y"),
                                  r.get("change_1m_bps")),
                     "firing": st >= 55})
    gsi = d.get("global_stress_index")
    card = {"key": "global_stress", "label": "Global Stress Matrix (tape)",
            "score": gsi, "band": _band(gsi),
            "headline": "Per-market tape stress (drawdown/vol/trend) + "
                        "credit-tier ladder; composites/escalation dims "
                        "excluded as double-counts.",
            "n_total": len(cans),
            "n_firing": sum(1 for c in cans if c["firing"]),
            "scale": "0-100 tape stress"}
    return card, cans


PLUMBING_DEDUPE = {
    # already voting elsewhere in the warroom -- excluded to keep the
    # equal-weight barometer honest (one canary, one vote):
    "TEMPHELPS",   # macro grid temp_help
    "MCUMFN",      # macro grid mfg_capacity (CUMFNS)
    "CISS_US", "CISS_EA", "CISS_CN",   # CISS mechanism carries all series
    "DTWEXBGS",    # dollar mechanism trend canary
    "SWP1690",     # macro grid swap_line_usage (SWPT total)
}


def norm_plumbing(d):
    """Every plumbing-aggregator indicator as its own row (Khalid
    2026-07-09): PD fails deliver/receive, ECB ILM claims/liabilities,
    SLOOS raising-spreads (large/small) + collateral requirements,
    cash/deposits at foreign-related banks, securities in bank credit,
    retail MMF balances, labour-slack cluster, INDPRO, margin loans,
    real/EM/AFE dollar indices, HK funding trio -- each at the engine's
    own stress_score_0_100. Duplicates of rows already voting are
    skipped (PLUMBING_DEDUPE, listed on the card)."""
    cans = []
    raw = d.get("raw_indicators")
    if isinstance(raw, dict):
        items = sorted(raw.items())
    elif isinstance(d.get("indicators"), list):     # older schema
        items = [(m.get("id"), m) for m in d["indicators"]]
    else:
        items = []
    for iid, m in items:
        if iid in PLUMBING_DEDUPE or not isinstance(m, dict):
            continue
        st = m.get("stress_score_0_100")
        if st is None:
            st = m.get("stress_score")   # the aggregator's actual field
        if st is None:
            st = m.get("stress")
        if st is None:
            continue
        cans.append({"mechanism": "plumbing",
                     "mech_label": "Plumbing & Stress",
                     "key": iid, "id": "plumbing:%s" % iid,
                     "name": m.get("label") or iid,
                     "stress": st, "band": _band(st), "lead_months": 0.5,
                     "value": m.get("value"),
                     "unit": "pctile %s" % m.get("percentile"),
                     "detail": "[%s] %s" % (m.get("layer") or "?",
                                            (m.get("interp") or "")[:140]),
                     "firing": st >= 55})
    comp = d.get("composite_score")
    card = {"key": "plumbing", "label": "Plumbing & Stress (aggregator)",
            "score": comp, "band": _band(comp),
            "headline": "Every plumbing-aggregator indicator as a canary "
                        "at its own 0-100 stress; %d duplicates of rows "
                        "already voting excluded (temp help, capacity, "
                        "CISS US/EA/CN, broad dollar, Fed swaps)."
                        % len(PLUMBING_DEDUPE),
            "n_total": len(cans),
            "n_firing": sum(1 for c in cans if c["firing"]),
            "scale": "0-100 stress"}
    return card, cans


EURODOLLAR_DEDUPE = {
    # concept already voting elsewhere (one canary, one vote):
    "sofr_iorb",     # grid repo_sofr_iorb
    "on_rrp",        # grid rrp_parking
    "reserves",      # grid bank_reserves
    "fed_swaps",     # grid swap_line_usage
    "broad_dollar",  # dollar mechanism
    "hy_oas",        # grid hy_credit_oas
    "cp_ois",        # grid fin_cp_bill (same fault line, OIS leg)
    "cpn_ois",       # grid cp3m_ff (same fault line, FF leg)
}


def norm_eurodollar(d):
    """Every eurodollar-plumbing metric as its own row (Khalid 2026-07-09):
    SOFR p99 tail, TGA, EFFR-IORB, bill-OIS, OFR-FSI funding, IG OAS,
    FIMA repo, Fed SRF, ECB USD provision, UST settlement fails, foreign
    custody (Snider tell), net-due-to-foreign, CNH complex (escape valve +
    HIBOR ON/3M), JPY, offshore stablecoin USD -- stress = the metric's
    own percentile where published, else its green/yellow/red status.
    Eight concept-duplicates of rows already voting are skipped
    (EURODOLLAR_DEDUPE; hk_* covered by the plumbing HK trio)."""
    STATUS_ST = {"green": 18.0, "yellow": 50.0, "red": 78.0}
    cans = []
    for lkey, layer in (d.get("layers") or {}).items():
        if not isinstance(layer, dict):
            continue
        for m in (layer.get("metrics") or []):
            if not isinstance(m, dict):
                continue
            mid = m.get("id") or ""
            if mid in EURODOLLAR_DEDUPE or mid.startswith("hk_"):
                continue
            pct = m.get("pctile")
            st = (round(float(pct), 1) if isinstance(pct, (int, float))
                  else STATUS_ST.get(m.get("status")))
            if st is None or m.get("value") is None:
                continue
            cans.append({"mechanism": "eurodollar",
                         "mech_label": "Eurodollar Plumbing",
                         "name": "€$ %s — %s" % (lkey, m.get("label")
                                                 or mid),
                         "stress": st, "band": _band(st),
                         "lead_months": 0.5,
                         "value": m.get("value"), "unit": m.get("unit"),
                         "detail": "[%s · %s] %s" % (
                             layer.get("title") or lkey,
                             (m.get("status") or "?").upper(),
                             (m.get("detail") or "")[:130]),
                         "firing": (m.get("status") == "red" or st >= 60)})
    ph = d.get("plumbing_health")
    score = round(100 - ph, 1) if isinstance(ph, (int, float)) else None
    card = {"key": "eurodollar", "label": "Eurodollar Funding Plumbing",
            "score": score, "band": _band(score),
            "headline": "Every offshore-USD plumbing metric as a canary "
                        "(stress = its own percentile or status); 8 "
                        "concept-duplicates + the HK trio excluded as "
                        "already voting.",
            "n_total": len(cans),
            "n_firing": sum(1 for c in cans if c["firing"]),
            "scale": "0-100 (100 - plumbing_health)"}
    return card, cans


def norm_alerts(d):
    """EVERY live sentinel state as its own row (Khalid 2026-07-09).
    Honest correction: the old '212 watched' was the rolling ALERT-BUFFER
    length, not a rule count. What is expandable is the live snapshot --
    each breakout, red canary, thrust, serious hyper-pump, insider decline,
    paper, value-pump and scalar watch state. Risk-ON states carry LOW
    stress; risk-OFF carry high; informational rows are non-firing."""
    snap = d.get("snapshot") or {}
    CAT = {  # key: (label, per-item stress, firing, direction note)
        "canary_reds":    ("Crisis canary RED", 62, True,  "risk-off"),
        "hp_serious":     ("Hyper-pump serious", 55, True,  "froth risk"),
        "insider_decline": ("Insider-decline name", 55, True, "risk-off"),
        "breakouts":      ("Breakout", 22, True,  "risk-on"),
        "thrusts":        ("Breadth thrust", 22, True, "risk-on"),
        "value_pump":     ("Value-pump name", 30, True, "rotation"),
        "papers":         ("New research note", 35, False, "info"),
    }
    cans = []
    names = snap.get("_canary_names") or {}
    for key, (label, st, fire, note) in CAT.items():
        items = snap.get(key)
        if isinstance(items, dict):
            items = sorted(items.keys())
        if not isinstance(items, (list, tuple)):
            continue
        for it in items[:60]:
            nm, extra = (names.get(it) or (None, None)) if \
                key == "canary_reds" else (None, None)
            cans.append({"mechanism": "alerts",
                         "mech_label": "Sentinel (live states)",
                         "name": "%s: %s" % (label, nm or it),
                         "stress": st, "band": _band(st),
                         "lead_months": 0.25,
                         "detail": "%s%s" % ((extra + " · ") if extra
                                             else "", note),
                         "firing": bool(fire)})
    for skey, label in (("altseason_phase", "Altseason phase"),
                        ("breadth_regime_day", "Breadth regime"),
                        ("semis_off_low", "Semis off low"),
                        ("smallcap_vs_high", "Small-caps vs high-beta"),
                        ("sizing_gross", "Sizing gross"),
                        ("ul_leader", "Underlooked #1")):
        v = snap.get(skey)
        if v in (None, "", [], {}):
            continue
        cans.append({"mechanism": "alerts",
                     "mech_label": "Sentinel (live states)",
                     "name": "%s: %s" % (label, str(v)[:48]),
                     "stress": 30, "band": _band(30), "lead_months": 0.25,
                     "detail": "Current sentinel watch state.",
                     "firing": False})
    recent = [str(x)[:90] for x in (d.get("changes") or [])][:8]
    card = {"key": "alerts", "label": "Live Alert Flips (Sentinel)",
            "score": d.get("n_changes"),
            "band": "ACTIVE" if (d.get("n_changes") or 0) else "QUIET",
            "headline": "Every live sentinel state expanded below; the "
                        "alert buffer holds %s recent flips."
                        % (d.get("buffer_n") or 0),
            "recent": recent, "n_total": len(cans),
            "n_firing": sum(1 for c in cans if c["firing"]),
            "buffer_n": d.get("buffer_n")}
    return card, cans

def divergences(cards):
    out = []
    by = {c["key"]: c for c in cards}
    grid = by.get("macro_grid", {}); subs = grid.get("sub_grids") or {}
    trade = (subs.get("trade_shipping") or {}).get("score")
    rates = (subs.get("rates_credit") or {}).get("score")
    if trade is not None and rates is not None and rates - trade >= 15:
        out.append({"title": "Trade boom vs financial tightening",
                    "read": "Real-time trade is calm (Trade sub-grid %.0f) while the slower Rates & Credit leads are elevated (%.0f) — a hot trade surface sitting over early financial/credit deterioration." % (trade, rates),
                    "severity": "WATCH"})
    fund = by.get("funding", {})
    fams = fund.get("families") or {}
    credit_s = (fams.get("credit") or {}).get("score")
    intern_s = (fams.get("internals") or {}).get("score")
    if credit_s is not None and intern_s is not None and credit_s - intern_s >= 20:
        out.append({"title": "Credit cracking beneath calm market internals",
                    "read": "Funding-grid credit family is stressed (%.0f) while market internals are calm (%.0f) — credit tends to crack before price confirms it." % (credit_s, intern_s),
                    "severity": "WATCH"})
    lm = by.get("leading_markets", {})
    flash = lm.get("flashing_buckets") or []
    if flash and lm.get("signal", "").startswith("EXPANSION"):
        out.append({"title": "Expansion headline, but leaders flashing",
                    "read": "Market leadership reads %s, yet %s are already flashing warnings — the earliest-turning buckets are rolling over under the surface." % (lm.get("signal"), ", ".join(flash)),
                    "severity": "WATCH"})
    dol = by.get("dollar", {}); vol = by.get("vol", {})
    if (dol.get("score") or 0) > 15 and str(vol.get("band", "")).upper() == "CALM":
        out.append({"title": "Dollar firming while vol is calm",
                    "read": "Dollar pressure is leaning pump (%s) while volatility is calm — a strengthening dollar is a slow-burn risk-off tell that often precedes a vol repricing." % dol.get("score"),
                    "severity": "WATCH"})
    return out


def brain_playbook():
    b = gj("data/brain.json")
    notes = []
    if isinstance(b, dict):
        for k in ("notes", "entries", "items", "data"):
            if isinstance(b.get(k), list):
                notes = b[k]; break
    elif isinstance(b, list):
        notes = b
    pat = re.compile(r"canary|canaries|leading indicator|early.?warning|tripwire|crack|front.?run|inversion|re.?steepen|RRP|reverse repo|bill auction|liquidity crunch|SOFR|breadth", re.I)
    hits = []
    for n in notes:
        if not isinstance(n, dict):
            continue
        txt = n.get("text") or n.get("note") or n.get("content") or ""
        if len(txt) < 40 or not pat.search(txt):
            continue
        # skip code-ish / meta notes
        if txt.strip().startswith(("#", '"""', "import", "def ")):
            continue
        hits.append({"text": txt[:400], "note_id": n.get("id"), "cat": n.get("cat"), "pinned": bool(n.get("pinned"))})
    hits.sort(key=lambda h: (not h["pinned"]))
    # dedupe by first 60 chars
    seen, uniq = set(), []
    for h in hits:
        k = h["text"][:60]
        if k in seen:
            continue
        seen.add(k); uniq.append(h)
    return [{"note_id": h["note_id"], "cat": h["cat"], "pinned": h["pinned"],
             "text_private": True} for h in uniq[:8]]


def _ymd(day):
    return day.year * 10000 + day.month * 100 + day.day


def calibrate(record, all_cans, now, history):
    """Today's readings placed on the record's own scale, and each canary marked with its record.

    record   data/canary-record.json (justhodl-warroom-weights); None leaves the board as it was
    history  this engine's own daily entries; one about three months old gives the turn its base, else the record's
             own month-end rebuild does
    """
    if not isinstance(record, dict) or not record.get("canaries"):
        for c in all_cans:
            c["record"] = {"verdict": "no record"}
        return None
    import canary_record as CR
    by_id = dict((c.get("id"), c) for c in record["canaries"])
    live = {}
    for c in all_cans:
        rec = by_id.get(c.get("id")) if c.get("id") else None
        if rec and rec.get("months"):
            live[c["id"]] = c.get("stress")
            c["record"] = {"verdict": rec.get("verdict"), "months": rec.get("months"), "from": rec.get("from"), "fired_share": rec.get("fired_share"),
                           "score_early": rec.get("auc_early"), "score_early_error": rec.get("auc_early_se"), "score_all": rec.get("auc"),
                           "fall_after_firing": rec.get("early_fall_after_firing"), "fall_after_quiet": rec.get("early_fall_after_quiet"),
                           "falls_covered": rec.get("falls_covered"), "warned_before_high": rec.get("warned_before_high"),
                           "lead_months": rec.get("lead_months"), "weight": rec.get("weight"), "flag": rec.get("flag")}
        else:
            c["record"] = {"verdict": "no record", "why": (rec or {}).get("why_not") or "its mechanism has not been rebuilt through history yet"}
    today = _ymd(now)
    base, want = None, CR._ord(today) - 91
    for h in history or []:
        cal = h.get("cal") if isinstance(h, dict) else None
        if not isinstance(cal, dict) or not cal.get("mech"):
            continue
        try:
            day = int(str(h["d"]).replace("-", ""))
        except (KeyError, ValueError):
            continue
        gap = abs(CR._ord(day) - want)
        if gap <= 10 and (base is None or gap < base["gap"]):
            base = {"day": day, "mech": cal["mech"], "from": "this engine's own reading that day", "gap": gap}
    if base:
        base.pop("gap", None)
    reading = CR.live_reading(record, live, today=today, base=base)
    if not reading:
        return None
    baro = record.get("barometer") or {}
    t3 = (baro.get("turns") or {}).get(str(CR.TURN_MONTHS)) or {}
    lvl = (baro.get("views") or {}).get("per_mechanism") or {}
    mkt = record.get("market") or {}
    out = {"level": reading.get("level"), "turn": reading.get("turn"), "cell": reading.get("cell"),
           "per_canary": reading.get("per_canary"), "earned": reading.get("earned"),
           "canaries": reading.get("canaries"), "of_tested": reading.get("of_tested"), "day": today,
           "what_is_counted": mkt and {"fall": (record.get("method") or {}).get("fall"), "months": mkt.get("months"), "fell": mkt.get("fell"), "fall_share": mkt.get("fall_share"),
                                       "early_months": mkt.get("early_months"), "early_fell": mkt.get("early_fell"), "early_fall_share": mkt.get("early_fall_share"),
                                       "index_from_high_at_cut": mkt.get("from_high_now")},
           "record": {"key": RECORD_KEY, "generated_at": record.get("generated_at"), "cut_day": record.get("cut_day"), "version": record.get("version"),
                      "tested": record.get("tested"), "defined": record.get("defined"), "verdicts": record.get("verdicts"),
                      "level_score_early": lvl.get("auc_early"), "level_score_early_error": lvl.get("auc_early_se"), "level_score_all": lvl.get("auc"),
                      "turn_score_early": (t3.get("earned") or {}).get("auc_early"), "turn_score_early_error": (t3.get("earned") or {}).get("auc_early_se"),
                      "turn_score_all": (t3.get("earned") or {}).get("auc"), "turn_months": (t3.get("earned") or {}).get("months"),
                      "turn_weights": t3.get("weights_now"), "level_from": lvl.get("from"), "turn_from": (t3.get("earned") or {}).get("from")},
           "note": ("The level says how stressed the tested canaries are against their own history: it has confirmed falls, not warned of them. "
                    "The turn - the change over about three months, mechanisms weighted by their own record - has tilted the odds ahead of falls. "
                    "Counts of what happened; not a forecast.")}
    out["history_entry"] = {"l": (reading.get("level") or {}).get("score"), "lp": (reading.get("level") or {}).get("percentile"),
                            "t": (reading.get("turn") or {}).get("change"), "tp": (reading.get("turn") or {}).get("percentile"),
                            "mech": (reading.get("level") or {}).get("by_mechanism")}
    return out


def warning_with_lists(cal, plug):
    """What the level is worth as a warning: on its own it confirmed falls and hardly warned of them; with his watchlists' crash reading in it
    (a third of the say, tested daily by scripts/watch_barometers/plug.py) it warned better in every period. The level itself stays as measured."""
    t = watch_plug.turn(plug, "canaries", (cal.get("level") or {}).get("score"))
    if t:
        import canary_record as CR
        cal["warning"] = dict(t, band=CR.band_of(t["place"]), own_band=CR.band_of(t["own_place"]))
    return cal


MECHS = [("data/canary-grid.json", norm_macro_grid), ("data/crisis-canaries.json", norm_crisis),
         ("data/leading-markets.json", norm_leading_markets), ("data/dollar-radar.json", norm_dollar),
         ("data/vol-radar.json", norm_vol),
         ("data/ciss-stress.json", norm_ciss),
         ("data/factor-regime.json", norm_factor_regime),
         ("data/cftc-all-cache.json", norm_cftc),
         ("data/global-stress.json", norm_global_stress),
         ("data/plumbing-stress.json", norm_plumbing),
         ("data/eurodollar-plumbing.json", norm_eurodollar),
         ("data/alert-sentinel.json", norm_alerts)]


def lambda_handler(event=None, context=None):
    now = datetime.now(timezone.utc)
    cards, all_cans = [], []
    for key, fn in MECHS:
        d = gj(key)
        if not d:
            cards.append({"key": key.split("/")[-1].replace(".json", ""), "label": key, "unavailable": True})
            continue
        try:
            card, cans = fn(d)
            asof = (d.get("generated_at") or d.get("as_of")
                    or d.get("timestamp") or d.get("updated_at"))
            card["feed_as_of"] = asof
            try:
                dtv = datetime.fromisoformat(
                    str(asof).replace("Z", "+00:00"))
                if dtv.tzinfo is None:
                    dtv = dtv.replace(tzinfo=timezone.utc)
                card["feed_age_h"] = round(
                    (now - dtv).total_seconds() / 3600.0, 1)
                card["stale"] = card["feed_age_h"] > 36
            except Exception:
                card["feed_age_h"] = None
                card["stale"] = None
            cards.append(card); all_cans.extend(cans)
        except Exception as e:
            cards.append({"key": key, "error": str(e)[:80]})
    firing = [c for c in all_cans if c.get("firing")]
    def _lead_num(c):
        v = c.get("lead_months")
        return float(v) if isinstance(v, (int, float)) else 99.0
    firing.sort(key=lambda c: (-(c.get("stress") or 0), _lead_num(c)))
    # master early-warning = weighted blend of the mechanisms that publish a 0-100 stress
    grid = next((c for c in cards if c.get("key") == "macro_grid"), {})
    fund = next((c for c in cards if c.get("key") == "funding"), {})
    vol = next((c for c in cards if c.get("key") == "vol"), {})
    parts = [(grid.get("score"), 0.45), (fund.get("score"), 0.35), (vol.get("score"), 0.20)]
    num = sum(v * w for v, w in parts if v is not None)
    den = sum(w for v, w in parts if v is not None)
    master_ew = round(num / den, 1) if den else None
    divs = divergences(cards)
    # ── MASTER BAROMETER (Khalid spec 2026-07-09): EQUAL WEIGHT PER CANARY.
    # Every watched canary gets exactly one vote of its 0-100 stress —
    # macro grid, market leadership, dollar, vol each per-canary; funding
    # counts each family's score once per member canary (the alert rows are
    # members of those families, so they are excluded to avoid double
    # counting). Sentinel alert-rules are binary flips, not stress gauges,
    # and are shown separately, not averaged.
    votes = []
    for c in all_cans:
        st = c.get("stress")
        if st is None or c.get("family_member"):
            continue
        if c.get("synthetic_family"):
            votes.extend([st] * int(c.get("n_members") or 1))
        elif c.get("mechanism") in ("macro_grid", "leading_markets",
                                    "dollar", "vol", "ciss",
                                    "factor_regime", "cftc", "funding",
                                    "alerts", "global_stress", "plumbing",
                                    "eurodollar"):
            votes.append(st)
    baro = round(sum(votes) / len(votes), 1) if votes else None
    # ── per-mechanism view: each mechanism = ONE vote = the mean stress
    # of its member canaries (canaries stay equal WITHIN a mechanism).
    # Fixes the row-count artifact where a feed publishing more series
    # would outvote a single-series mechanism 50-to-1.
    mech_view = {}
    for card in cards:
        mk = card.get("key")
        member = [c.get("stress") for c in all_cans
                  if c.get("mechanism") == mk
                  and isinstance(c.get("stress"), (int, float))
                  and not c.get("family_member")]
        ms = round(sum(member) / len(member), 1) if member else None
        if ms is not None:
            fire = [c.get("stress") for c in all_cans
                    if c.get("mechanism") == mk and c.get("firing")
                    and isinstance(c.get("stress"), (int, float))]
            fpct = round(100.0 * len(fire) / len(member), 1)
            fmean = round(sum(fire) / len(fire), 1) if fire else None
            mech_view[mk] = {"score": ms, "band": _band(ms),
                             "band5": _band5(ms),
                             "label": card.get("label"),
                             "n_canaries": len(member),
                             "firing_pct": fpct,
                             "firing_mean_stress": fmean,
                             "breadth_flag": ("BROAD_NOT_DEEP" if
                                              fpct >= 40 and (fmean or 0)
                                              < 70 else "DEEP" if
                                              (fmean or 0) >= 75 else
                                              None)}
    pm_vals = [v["score"] for v in mech_view.values()]
    pm = round(sum(pm_vals) / len(pm_vals), 1) if pm_vals else None
    # ── earned view: per-mechanism scores x event-study weights ──
    wj = gj("data/warroom-weights.json") or {}
    wmap = {k: (v.get("weight") or 1.0)
            for k, v in (wj.get("mechanisms") or {}).items()}
    num = den = 0.0
    for mk, mv in mech_view.items():
        w = float(wmap.get(mk, 1.0))
        mv["weight"] = round(w, 3)
        mv["weight_status"] = ((wj.get("mechanisms") or {}).get(mk) or
                               {}).get("status", "EQUAL_PRIOR")
        num += w * mv["score"]
        den += w
    earned = round(num / den, 1) if den else None
    # ── Highest-conviction leads (Khalid 2026-07-09): evidence-gated
    # strip -- ONLY mechanisms whose event-study record shows >=75%
    # crisis hit-rate AND <=20% false alarms. Computed from the live
    # weights file every run; if nothing qualifies the strip says so.
    leads = []
    for mk, mv in (wj.get("mechanisms") or {}).items():
        if mv.get("status") != "LEARNED":
            continue
        hr, fa = mv.get("hit_rate"), mv.get("false_alarm_rate")
        if hr is None or fa is None or hr < 0.75 or fa > 0.20:
            continue
        leads.append({"key": mk,
                      "label": (mech_view.get(mk) or {}).get("label")
                      or mk,
                      "score": (mech_view.get(mk) or {}).get("score"),
                      "band5": (mech_view.get(mk) or {}).get("band5"),
                      "hit_rate": hr,
                      "hits": mv.get("hits"),
                      "n_crises": mv.get("n_crises_covered"),
                      "mean_lead_months": mv.get("mean_lead_months"),
                      "false_alarm_rate": fa,
                      "weight": mv.get("weight")})
    leads.sort(key=lambda x: (-(x["hit_rate"] or 0),
                              x["false_alarm_rate"] or 1))
    conviction = {"criterion": ">=75% crisis hit-rate and <=20% false "
                               "alarms, from the live event-study "
                               "(8 windows, 1997-2023)",
                  "n_qualifying": len(leads), "leads": leads}
    # ── 2.0: today's readings on the scale of the canaries' own record ──
    record = gj(RECORD_KEY)
    prior = gj("data/warroom-history.json")
    calibrated = calibrate(record, all_cans, now, prior if isinstance(prior, list) else [])
    if calibrated:
        warning_with_lists(calibrated, watch_plug.load(S3))
    # ── history + velocity (Khalid item 1+3): one snapshot per UTC
    # date (engine runs hourly -- today's entry is overwritten), capped
    # 1200 days; 21d velocity = delta vs the nearest snapshot >=21 days
    # older. None until history accrues -- honest warm-up.
    today = now.strftime("%Y-%m-%d")
    hist = gj("data/warroom-history.json") or []
    if not isinstance(hist, list):
        hist = []
    n_fire_total = sum(1 for c in all_cans if c.get("firing"))
    entry = {"d": today, "pc": baro, "pm": pm, "ew": earned,
             "cal": (calibrated or {}).get("history_entry"),
             "votes": len(votes), "nfire": n_fire_total,
             "mech": {k: v["score"] for k, v in mech_view.items()},
             "fire": {k: [v.get("firing_pct"),
                          v.get("firing_mean_stress")]
                      for k, v in mech_view.items()}}
    hist = [h for h in hist if h.get("d") != today] + [entry]
    hist = sorted(hist, key=lambda h: h.get("d", ""))[-1200:]
    dry = bool((event or {}).get("dry_run")) if isinstance(event, dict) else False
    try:
        if not dry:
            S3.put_object(Bucket=BUCKET, Key="data/warroom-history.json",
                          Body=json.dumps(hist).encode(),
                          ContentType="application/json",
                          CacheControl="max-age=600")
    except Exception as e:
        print("[warroom] history write: %s" % e)

    def _vel(field):
        cur = entry.get(field)
        base = None
        for h in reversed(hist[:-1]):
            try:
                dd = (datetime.strptime(today, "%Y-%m-%d")
                      - datetime.strptime(h["d"], "%Y-%m-%d")).days
            except Exception:
                continue
            if dd >= 21:
                base = h.get(field)
                break
        if cur is None or base is None:
            return None
        return round(cur - base, 1)
    mech_vel = {}
    for mk in mech_view:
        base = None
        for h in reversed(hist[:-1]):
            try:
                dd = (datetime.strptime(today, "%Y-%m-%d")
                      - datetime.strptime(h["d"], "%Y-%m-%d")).days
            except Exception:
                continue
            if dd >= 21 and mk in (h.get("mech") or {}):
                base = h["mech"][mk]
                break
        if base is not None:
            mech_vel[mk] = round(mech_view[mk]["score"] - base, 1)
            mech_view[mk]["velocity_21d"] = mech_vel[mk]
    velocity = {"per_canary_21d": _vel("pc"),
                "per_mechanism_21d": _vel("pm"),
                "earned_21d": _vel("ew"),
                "by_mechanism": mech_vel,
                "history_days": len(hist),
                "note": "21d change; null until 21 days of history "
                        "accrue (started 2026-07-09)."}
    b_pcts = [v["firing_pct"] for v in mech_view.values()]
    f_means = [v["firing_mean_stress"] for v in mech_view.values()
               if v.get("firing_mean_stress") is not None]
    breadth_intensity = {
        "firing_total": n_fire_total, "n_canaries": len(all_cans),
        "firing_pct": round(100.0 * n_fire_total /
                            max(1, len(all_cans)), 1),
        "mean_firing_stress": (round(sum(f_means) / len(f_means), 1)
                               if f_means else None),
        "mean_mech_firing_pct": (round(sum(b_pcts) / len(b_pcts), 1)
                                 if b_pcts else None),
        "divergence": ("BREADTH_WITHOUT_INTENSITY" if b_pcts and
                       sum(b_pcts) / len(b_pcts) >= 30 and f_means and
                       sum(f_means) / len(f_means) < 68 else None),
        "note": "Breadth = how MANY canaries are flashing; intensity = "
                "how HOT the flashing ones run. Broad-but-cool tapes "
                "differ from narrow-but-burning ones."}
    barometer = {"score": baro, "band": _band(baro), "n_votes": len(votes),
                 "velocity": velocity,
                 "breadth_intensity": breadth_intensity,
                 "conviction_leads": conviction,
                 "views": {
                     "per_canary": {"score": baro, "band": _band(baro),
                                    "band5": _band5(baro),
                                    "n_votes": len(votes)},
                     "per_mechanism": {"score": pm, "band": _band(pm),
                                       "band5": _band5(pm),
                                       "n_mechanisms": len(pm_vals),
                                       "by_mechanism": mech_view},
                     "earned": {"score": earned, "band": _band(earned),
                                "band5": _band5(earned),
                                "n_mechanisms": len(pm_vals),
                                "weights_asof": wj.get("generated_at"),
                                "n_learned": wj.get("n_learned"),
                                "method": (wj.get("method") or "")[:220]}},
                 "method": "equal_weight_per_canary",
                 "note": ("Every watched canary = one equal vote of its "
                          "0-100 stress — including every individual "
                          "funding-plumbing member and every live "
                          "sentinel state (operator instruction "
                          "2026-07-09).")}
    # ── forward grading (Khalid item 2): emit a harvester-compatible
    # SPY stance from the EARNED view so the scorecard grades the
    # barometer itself (forward excess-vs-SPY, signed by direction).
    # FLAT band (40-55) emits nothing -- no gradeable claim.
    picks = []
    if earned is not None:
        if earned < 40:
            picks = [{"ticker": "SPY", "direction": "LONG",
                      "score": round(40 - earned, 1),
                      "note": "barometer risk-on band"}]
        elif earned >= 55:
            # harvester grades all picks LONG -- express risk-off as
            # LONG the inverse-S&P ETF (real instrument, faithful sign)
            picks = [{"ticker": "SH", "direction": "LONG",
                      "score": round(earned - 55 + 5, 1),
                      "note": "barometer risk-off band (inverse ETF)"}]
    if calibrated:
        calibrated.pop("history_entry", None)
    n_voting = len(mech_view)
    out = {"engine": "justhodl-canary-warroom", "version": VERSION, "generated_at": now.isoformat(),
           "calibrated": calibrated,
           "top_picks": picks,
           "barometer": barometer,
           "master": {"early_warning_0_100": master_ew, "band": _band(master_ew),
                      "n_firing": len(firing), "n_canaries": len(all_cans),
                      "n_divergences": len(divs),
                      "n_mechanisms_voting": n_voting, "n_mechanisms_watched": WATCHED,
                      "headline": "%d of %d canaries firing across %d voting mechanisms (%d watched); early-warning %s (%s). %d cross-mechanism divergence%s." % (
                          len(firing), len(all_cans), n_voting, WATCHED, master_ew, _band(master_ew), len(divs), "" if len(divs) == 1 else "s")},
           "mechanisms": cards, "firing": firing[:40], "all_canaries": all_cans,
           "divergences": divs, "brain_playbook": brain_playbook(),
           "note": "Unified early-warning across every canary mechanism the platform runs, plus the operator's own brain playbook. Real aggregated data — not advice."}
    if dry:
        return {"ok": True, "dry_run": True, "document": sanitize_public(OUT_KEY, out)}
    S3.put_object(Bucket=BUCKET, Key=OUT_KEY, Body=json.dumps(sanitize_public(OUT_KEY, out), ensure_ascii=False, default=str).encode("utf-8"),
                  ContentType="application/json; charset=utf-8", CacheControl="max-age=1800")
    return {"ok": True, "version": VERSION, "calibrated": bool(calibrated), "barometer": baro, "per_mechanism": pm, "earned": earned, "master_ew": master_ew, "n_firing": len(firing), "n_divergences": len(divs)}


_orig_handler_4219 = lambda_handler


def lambda_handler(event=None, context=None):
    """bus_canaries — bus enrichment wrapper (core untouched)."""
    r = _orig_handler_4219(event, context)
    if isinstance(r, dict) and r.get("dry_run"):
        return r                                   # a dry run writes nothing, so there is nothing to enrich
    try:
        _bus = (json.loads(S3.get_object(
            Bucket=BUCKET,
            Key="data/indicator-bus.json")["Body"].read())
            or {}).get("indicators") or {}
        _doc = json.loads(S3.get_object(
            Bucket=BUCKET, Key=OUT_KEY)["Body"].read())
        import statistics as _st
        def _pct_neg(sfx):
            _v = [v.get("v") for k, v in _bus.items()
                  if k.endswith(sfx)
                  and isinstance(v.get("v"), (int, float))]
            return (round(100 * sum(1 for x in _v if x < 0)
                          / len(_v), 1) if _v else None)
        _intr = [v.get("v") for k, v in _bus.items()
                 if k.endswith("INTR")
                 and isinstance(v.get("v"), (int, float))
                 and -2 < v["v"] < 60]
        _hot = sorted(k for k, v in _bus.items()
                      if k.endswith("IRYY")
                      and isinstance(v.get("v"), (int, float))
                      and v["v"] > 6)
        _blk = {"marker": "ops4219",
                "ip_contracting_pct": _pct_neg("IPYY"),
                "gdp_contracting_pct": _pct_neg("GDPYY"),
                "inflation_hot_n": len(_hot),
                "inflation_hot_sample": _hot[:8],
                "note": "global breadth canaries from the bus"}
        _doc["bus_canaries"] = _blk
        S3.put_object(Bucket=BUCKET, Key=OUT_KEY,
                      Body=json.dumps(sanitize_public(OUT_KEY, _doc), default=str).encode(),
                      ContentType="application/json")
        print("[bus_canaries] wired: " + json.dumps(_blk)[:120])
    except Exception as _e:
        print("[bus_canaries] EXC " + type(_e).__name__)
    return r

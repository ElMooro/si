"""justhodl-boom-radar — catalyst-convergence boom detector.

The largest price booms happen when INDEPENDENT confirmations stack on the same
name. This engine fuses six independent dimensions and ranks names by how many
agree (convergence) — convergence is far more predictive than any single signal:

  BEAT     earnings-tracker  — recent EPS+revenue surprise (Benzinga PEAD)
  ANALYST  analyst-actions   — guidance raise / PT raise / upgrade (Benzinga)
  ESTIMATE estimate-revisions— forward-EPS growth + upward revision (FMP+Benzinga)
  FLOW     flow-lookthrough + flow-confluence fill
  SQUEEZE  squeeze-pretrigger + options-confluence SQUEEZE_FUEL fill
  BREAKOUT 52wk-quality-breakout — technical breakout confirmation

boom_score = sum(dimension sub-scores) x convergence multiplier. Names with >=3
independent confirmations are BOOM CANDIDATES; >=4 -> top_picks to the harvester
(MEASURE-BEFORE-TRUST). Display/discovery engine — NOT wired into decision engines.
"""
import json
import time
from collections import defaultdict
from datetime import datetime, timezone

import boto3

try:  # no stock or fund goes out as a buy while Copp says no (Khalid, 2027-01-02; aws/shared/copp_gate_docs.py)
    import copp_gate_docs
    copp_gate_docs.install()
except ImportError:
    pass
S3 = boto3.client("s3", region_name="us-east-1")
BUCKET = "justhodl-dashboard-live"
OUT_KEY = "data/boom-radar.json"

try:
    from engine_trust import trust as _trust, status as _trust_status
except Exception:
    def _trust(signal_type, default=1.0):
        return default
    def _trust_status(signal_type):
        return "UNKNOWN"

DIM_WEIGHT = {"BEAT": 1.0, "ANALYST": 1.1, "ESTIMATE": 1.0, "FLOW": 1.0,
              "SQUEEZE": 1.2, "BREAKOUT": 0.8}
DIM_TRUST_KEY = {
    "BEAT": "eng:earnings-tracker",
    "ANALYST": "eng:analyst-actions",
    "ESTIMATE": "eng:estimate-revisions",
    "FLOW": "eng:flow-lookthrough",
    "SQUEEZE": "eng:squeeze-pretrigger",
    "BREAKOUT": "eng:52wk-quality-breakout",
}


def getj(key):
    try:
        return __import__("provider_flow_research").guard(key, json.loads(S3.get_object(Bucket=BUCKET, Key=key)["Body"].read()))
    except Exception:
        return None


def _tk(item):
    if isinstance(item, str):
        return item.strip().upper()
    if isinstance(item, dict):
        for k in ("ticker", "symbol", "sym", "t"):
            v = item.get(k)
            if v:
                return str(v).strip().upper()
    return None


def _clamp(x, lo=0.0, hi=1.0):
    return max(lo, min(hi, x))


def lambda_handler(event=None, context=None):
    t0 = time.time()
    dims = defaultdict(dict)

    et = getj("data/earnings-tracker.json") or {}
    for s in et.get("pead_signals", []) or []:
        tk = _tk(s)
        sc = s.get("pead_score")
        if tk and isinstance(sc, (int, float)) and sc >= 60:
            dims["BEAT"][tk] = (_clamp((sc - 50) / 40), f"{s.get('pead_label','beat')} ({sc})")

    aa = getj("data/analyst-actions.json") or {}
    for g in aa.get("guidance_raises", []) or []:
        tk = _tk(g)
        if tk:
            dims["ANALYST"][tk] = (1.0, f"guidance raised {g.get('fiscal_period','')}{g.get('fiscal_year','')}")
    for r in aa.get("pt_raises", []) or []:
        tk = _tk(r); pct = r.get("pt_pct")
        if tk and tk not in dims["ANALYST"]:
            dims["ANALYST"][tk] = (_clamp((pct or 0) / 20, 0.3, 1.0), f"PT raised +{round(pct or 0,0)}% ({r.get('firm','')})")
    for a in aa.get("most_bullish", []) or []:
        tk = _tk(a); ns = a.get("net_score")
        if tk and tk not in dims["ANALYST"] and isinstance(ns, (int, float)) and ns > 0:
            dims["ANALYST"][tk] = (_clamp(ns / 15, 0.3, 1.0), f"net analyst +{ns}")

    er = getj("data/estimate-revisions.json") or {}
    # Same-fiscal snapshot revisions FIRST. FY2 vs FY1 slope is not a revision.
    rev_map = er.get("by_ticker") or {}
    for s in (er.get("upward_revisions") or []) + (er.get("downward_revisions") or []):
        tk = _tk(s)
        rv = s.get("eps_rev_pct")
        if tk and isinstance(rv, (int, float)):
            dims["ESTIMATE"][tk] = (_clamp(0.5 + rv / 20, 0.3, 1.0), f"same-fiscal EPS snapshot {rv:+.1f}%")
    for tk, s in rev_map.items():
        if tk in dims["ESTIMATE"]:
            continue
        rv = (s or {}).get("eps_rev_pct") if isinstance(s, dict) else None
        if isinstance(rv, (int, float)) and abs(rv) >= 1:
            dims["ESTIMATE"][tk] = (_clamp(0.5 + rv / 20, 0.3, 1.0), f"same-fiscal EPS snapshot {rv:+.1f}%")
    # FY slope is labelled separately and never fills ESTIMATE when no snapshot exists.
    for s in er.get("estimate_strength_leaders") or []:
        tk = _tk(s)
        st = s.get("estimate_strength")
        g = s.get("fwd_eps_growth_pct")
        if tk and tk not in dims["ESTIMATE"] and isinstance(st, (int, float)) and st >= 70 and s.get("eps_rev_pct") is not None:
            dims["ESTIMATE"][tk] = (_clamp((st - 50) / 40), f"est strength {st} (revision-backed)")
        elif tk and isinstance(g, (int, float)):
            pass  # growth slope is not a revision — leave ESTIMATE empty

    fl = getj("data/flow-lookthrough.json") or {}
    for s in fl.get("actual_accumulation", []) or []:
        tk = _tk(s); bps = s.get("delta_bps_mcap")
        if tk and isinstance(bps, (int, float)) and bps > 0:
            dims["FLOW"][tk] = (_clamp(bps / 300, 0.4, 1.0), f"ETF accumulation {round(bps,0)}bps")
    for s in fl.get("thematic_rotation_leaders", []) or []:
        tk = _tk(s); bps = s.get("flow_bps_mcap")
        if tk and tk not in dims["FLOW"] and isinstance(bps, (int, float)) and bps > 0:
            dims["FLOW"][tk] = (_clamp(bps / 250, 0.35, 0.95), f"thematic inflow {round(bps,0)}bps")
    for s in fl.get("inflow_leaders", []) or []:
        tk = _tk(s); bps = s.get("flow_bps_mcap")
        if tk and tk not in dims["FLOW"] and isinstance(bps, (int, float)) and bps > 0:
            dims["FLOW"][tk] = (_clamp(bps / 200, 0.25, 0.85), f"ETF inflow {round(bps,0)}bps")
    for s in fl.get("top_picks", []) or []:
        tk = _tk(s)
        if tk and tk not in dims["FLOW"]:
            dims["FLOW"][tk] = (0.6, "ETF flow pick")
    fc = getj("data/flow-confluence.json") or {}
    for s in (fc.get("by_posture") or {}).get("ACCUMULATION") or []:
        tk = _tk(s)
        if tk and tk not in dims["FLOW"]:
            dims["FLOW"][tk] = (0.7, "flow-confluence ACCUMULATION")
    for s in (fc.get("by_posture") or {}).get("STEALTH_ACCUMULATION") or []:
        tk = _tk(s)
        if tk and tk not in dims["FLOW"]:
            dims["FLOW"][tk] = (0.55, "flow-confluence STEALTH")
    tm = fc.get("ticker_map") or {}
    if isinstance(tm, dict):
        for tk, rec in tm.items():
            if not isinstance(rec, dict):
                continue
            post = rec.get("posture") or ""
            if post in ("ACCUMULATION", "STEALTH_ACCUMULATION", "ACCUMULATION_LEAN") and tk not in dims["FLOW"]:
                dims["FLOW"][tk] = (0.5 if "LEAN" in post else 0.65, f"flow-confluence {post}")

    sq = getj("data/squeeze-pretrigger.json") or {}
    squeeze_regime_strength = sq.get("signal_strength")
    squeeze_state = sq.get("state")
    for lk in ("imminent_setups", "pretrigger_setups", "early_setups",
               "top_squeeze_risk", "top_squeeze_tickers", "top_covering", "top_crowded_shorts"):
        for s in sq.get(lk, []) or []:
            tk = _tk(s)
            if tk and tk not in dims["SQUEEZE"]:
                dims["SQUEEZE"][tk] = (0.8, f"squeeze {lk.replace('_', ' ')}")
    oc = getj("data/options-confluence.json") or {}
    for s in (oc.get("by_posture") or {}).get("SQUEEZE_FUEL") or []:
        tk = _tk(s)
        if tk and tk not in dims["SQUEEZE"]:
            dims["SQUEEZE"][tk] = (0.7, "options-confluence SQUEEZE_FUEL")

    bo = getj("data/52wk-quality-breakout.json") or {}
    bo_list = bo if isinstance(bo, list) else (bo.get("picks") or bo.get("breakouts")
              or bo.get("top_picks") or bo.get("results") or bo.get("candidates") or [])
    for s in bo_list or []:
        tk = _tk(s)
        if tk and tk not in dims["BREAKOUT"]:
            dims["BREAKOUT"][tk] = (0.7, "52wk quality breakout")

    dims_present = {d: len(v) for d, v in dims.items() if v}
    trust_w = {}
    gated = []
    for d, base in DIM_WEIGHT.items():
        st = _trust_status(DIM_TRUST_KEY.get(d, d))
        tw = float(_trust(DIM_TRUST_KEY.get(d, d), 1.0) or 0)
        trust_w[d] = {"status": st, "trust": tw, "weight": round(base * tw, 3)}
        if st == "DEPRECATED" or tw <= 0:
            gated.append(d)
            dims.pop(d, None)
    agg = defaultdict(lambda: {"ticker": None, "dims": [], "raw": 0.0, "reasons": []})
    for d, m in dims.items():
        w = (trust_w.get(d) or {}).get("weight", DIM_WEIGHT.get(d, 1.0))
        for tk, (sub, reason) in m.items():
            a = agg[tk]
            a["ticker"] = tk
            a["dims"].append(d)
            a["raw"] += sub * w
            a["reasons"].append(f"{d}: {reason}")

    hair, hair_why = 1.0, None
    bv = getj("data/bond-vol.json") or {}
    rg = getj("data/regime.json") or {}
    state = str(bv.get("regime") or bv.get("state") or rg.get("regime") or rg.get("state") or "").lower()
    try:
        move = float(bv.get("move") or bv.get("composite") or bv.get("level") or 0)
    except (TypeError, ValueError):
        move = 0
    if "risk-off" in state or "risk_off" in state or "stress" in state:
        hair, hair_why = 0.82, "regime risk-off haircut"
    elif move >= 130:
        hair, hair_why = 0.88, "elevated bond-vol haircut"
    bad = set()
    bn = getj("data/beneish.json") or {}
    for it in (bn.get("manipulators") or bn.get("high_risk") or bn.get("flags") or []):
        if isinstance(it, dict):
            sy = _tk(it)
            if sy:
                bad.add(sy)

    cands = []
    for tk, a in agg.items():
        n = len(a["dims"])
        boom = a["raw"] * (1 + 0.4 * (n - 1))
        notes = []
        if hair < 1.0:
            boom *= hair
            notes.append(hair_why)
        if tk in bad:
            boom *= 0.75
            notes.append("Beneish flag")
        boom = round(boom, 2)
        rec = {"ticker": tk, "boom_score": boom, "convergence": n,
               "dimensions": sorted(a["dims"]), "reasons": a["reasons"]}
        if notes:
            rec["overlays"] = notes
        cands.append(rec)
    cands.sort(key=lambda c: (c["convergence"], c["boom_score"]), reverse=True)

    boom_candidates = [c for c in cands if c["convergence"] >= 2][:60]
    high_conviction = [c for c in cands if c["convergence"] >= 3]
    pick_pool = high_conviction or [c for c in cands if c["convergence"] >= 2 and c["boom_score"] >= 1.6]
    top_picks = [{"ticker": c["ticker"], "score": c["boom_score"],
                  "convergence": c["convergence"], "dimensions": c["dimensions"]}
                 for c in pick_pool][:15]

    out = {
        "engine": "justhodl-boom-radar", "version": "1.2.0",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "thesis": "Booms come from CONVERGENCE — independent bullish signals stacking on "
                  "one name. Fuses earnings beats, analyst guidance/PT, estimate strength, "
                  "ETF accumulation, squeeze pressure (proven alpha), and breakouts.",
        "dimensions_loaded": dims_present,
        "squeeze_regime": {"state": squeeze_state, "signal_strength": squeeze_regime_strength},
        "n_scanned": len(agg),
        "n_2way": sum(1 for c in cands if c["convergence"] >= 2),
        "n_3way": len(high_conviction),
        "n_4way_plus": sum(1 for c in cands if c["convergence"] >= 4),
        "boom_candidates": boom_candidates,
        "high_conviction": high_conviction[:30],
        "top_picks": top_picks,
        "methodology": {
            "convergence": "count of independent dimensions flagging a name bullish",
            "boom_score": "sum(weighted dimension sub-scores) x (1 + 0.4*(convergence-1))",
            "dimensions": list(DIM_WEIGHT.keys()),
            "trust_gate": trust_w,
            "gated_off": gated,
        },
        "caveats": [
            "Discovery/convergence engine — measure-before-trust; NOT wired into decision engines.",
            "Several inputs (analyst-actions, estimate-revisions, flow-lookthrough) are themselves "
            "still being graded vs SPY; convergence raises the bar but does not bypass measurement.",
            "DEPRECATED input dims are dropped (trust 0). FLOW at ALPHA_NEGATIVE is haircut, not deleted.",
        ],
        "overlays": {"regime_haircut": hair, "regime_state": state or None,
                     "forensic_flagged": len(bad)},
        "elapsed_s": round(time.time() - t0, 1),
    }
    S3.put_object(Bucket=BUCKET, Key=OUT_KEY, Body=json.dumps(out, default=str).encode(),
                  ContentType="application/json", CacheControl="public, max-age=600")
    return {"statusCode": 200, "body": json.dumps({
        "dimensions_loaded": dims_present, "n_scanned": len(agg),
        "n_2way": out["n_2way"], "n_3way": out["n_3way"], "n_4way_plus": out["n_4way_plus"],
        "n_picks": len(top_picks),
        "top": [(c["ticker"], c["convergence"], c["boom_score"]) for c in cands[:8]],
        "elapsed_s": out["elapsed_s"]})}

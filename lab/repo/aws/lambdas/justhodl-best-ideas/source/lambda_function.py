"""
justhodl-best-ideas  the platform's master house view.

The platform runs a dozen independent opportunity engines  bagger DNA,
earnings drift, estimate revisions, price breakouts, deep value,
fundamental quality, buyback cannibals, insider clusters, sector catch-up.
Each is a single lens. This engine asks the question that actually matters
to a retail investor: which names does the WHOLE research stack agree on?

The institutional idea is multi-factor confluence. Two engines in the same
family (two earnings engines, say) agreeing is barely independent
confirmation. A name confirmed across ORTHOGONAL families  growth AND
value AND capital-return AND insider buying  is genuinely rare, and that
agreement is what professional allocators pay up for. So the score is
driven first by how many independent FACTOR FAMILIES confirm a name,
then by raw engine count, then by how strongly each engine flags it.

This is NOT the Boom Board. The Boom Board hunts growth/breakout names
that could run hard. The Best Ideas board is style-agnostic: a boring,
cheap, cash-generative compounder with insider buying can top this list
and never appear on the Boom Board. It is the platform's single ranked
answer to "what should I actually look at right now."

INPUT   the S3 JSON output of 12 opportunity engines + screener/data.json
OUTPUT  data/best-ideas.json        SCHEDULE daily 14:45 UTC
Pure synthesis  no external API. Real data only. Research, not advice.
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
s3 = boto3.client("s3")
S3_BUCKET = "justhodl-dashboard-live"
OUT_KEY = "data/best-ideas.json"

SPECS = [
    ("bagger", "Bagger Engine", "data/bagger-engine.json", ["top_100"],
     "symbol", "bagger_score", "GROWTH",
     "carries multibagger growth DNA", None),
    ("revaccel", "Revenue Acceleration", "data/revenue-acceleration.json",
     ["all_qualifying"], "symbol", "score", "GROWTH",
     "revenue growth is accelerating quarter over quarter", None),
    ("earnpead", "Earnings PEAD", "data/earnings-pead.json",
     ["all_qualifying"], "symbol", "score", "EARNINGS",
     "has a serial earnings-beat streak", 70),
    ("peadsig", "PEAD Signals", "data/pead-signals.json",
     ["all_qualifying"], "symbol", "score", "EARNINGS",
     "post-earnings drift is running in its favour", 70),
    ("epsrev", "EPS growth slope (FY2 vs FY1, NOT a revision)", "data/eps-revision-velocity.json",
     ["all_qualifying"], "symbol", "score", "GROWTH",
     "has a steep FY2 vs FY1 consensus EPS slope (projected growth, not a same-fiscal revision)", 80),
    ("estrev", "Same-fiscal estimate revisions", "data/estimate-revisions.json",
     ["upward_revisions"], "ticker", "eps_rev_pct", "EARNINGS",
     "same-fiscal consensus EPS was revised up vs our prior snapshot", None),
    ("flowlt", "ETF look-through pressure", "data/flow-lookthrough.json",
     ["actual_accumulation"], "ticker", "flow_bps_mcap", "FLOW",
     "ETF flow × holdings weight implies accumulation (estimate, not a print)", None),
    ("earnqual", "Earnings cash-flow quality", "data/earnings-quality.json",
     ["top_20_high_quality"], "ticker", None, "QUALITY",
     "cash conversion and accruals screen as high quality (FMP filings)", None),
    ("momentum", "Momentum Breakout", "data/momentum-breakout.json",
     ["all_qualifying"], "symbol", "score", "MOMENTUM",
     "is in a confirmed technical price breakout", 70),
    ("deepvalue", "Deep Value", "data/deep-value.json",
     ["all_qualifying"], "symbol", "score", "VALUE",
     "trades at a deep-value discount to intrinsic worth", None),
    ("asym", "Asymmetric Scorer", "data/asymmetric-scorer.json",
     ["top_setups"], "symbol", "composite_score", "VALUE",
     "screens as an asymmetric risk/reward setup", None),
    ("quality", "Fundamentals X-Ray", "data/fundamentals.json",
     ["companies"], "ticker", None, "QUALITY",
     "has pristine fundamentals (DCF, Altman-Z, Piotroski)", None),
    ("cannibal", "Capital-Return Cannibal", "data/capital-return.json",
     ["cannibals"], "symbol", "cannibal_score", "CAPITAL",
     "management is shrinking the share count with FCF-funded buybacks",
     None),
    ("insider", "Insider Cluster", "data/insider-aggregate.json",
     ["notable_cluster_buys"], "symbol", None, "SMART_MONEY",
     "a cluster of company insiders are buying their own stock", None),
    ("catchup", "Beta-Laggard Catch-Up", "data/beta-laggards.json",
     ["top_candidates"], "symbol", "catch_up_score", "ROTATION",
     "is set up to catch up to leaders in a working sector", None),
    ("divgrow", "Dividend-Growth Compounder", "data/dividend-growth.json",
     ["compounders"], "symbol", "compounder_score", "INCOME",
     "compounds a reliably growing, well-covered dividend", None),
    ("gfvalue", "GuruFocus Value", "data/gf-value.json",
     ["deepest_value"], "ticker", "margin_of_safety_pct", "VALUE",
     "trades at a meaningful margin of safety to multi-method intrinsic "
     "value (DCF + EV/EBIT + Graham)", 30),
    ("magic", "Magic Formula", "data/magic-formula.json",
     ["top_30"], "ticker", None, "VALUE",
     "screens cheap on the Greenblatt Magic Formula (high earnings yield "
     "+ high ROIC)", 30),
    ("starmine", "StarMine Analyst Conviction",
     "data/starmine.json", ["top_25_conviction"], "ticker",
     "starmine_score", "EARNINGS",
     "carries top-quartile analyst conviction on the Refinitiv StarMine "
     "framework (rating revisions + price-target drift + earnings "
     "surprise persistence)", 25),
    ("predict", "GuruFocus Predictability", "data/predictability.json",
     ["most_predictable_top_15"], "ticker", "composite_r2", "QUALITY",
     "has elite 10-year revenue and EPS predictability (top-decile "
     "regression R^2 on revenue and EPS growth — moat marker)", 15),
    ("smartbeta", "MSCI Smart Beta Composite",
     "data/smart-beta.json", ["top_25_diversified"], "ticker",
     "composite", "QUALITY",
     "scores top-quartile on the multi-factor smart-beta composite "
     "(value + quality + momentum + low-vol)", 25),
    ("eva", "Stern Stewart EVA Spread", "data/eva-spread.json",
     ["top_10_eva_spread"], "ticker", "eva_spread_pct", "QUALITY",
     "earns substantially above its cost of capital (Stern Stewart EVA "
     "Spread = ROIC - WACC; Bennett Stewart 2002 EVA Momentum positive)",
     10),
    ("smart13f", "13F Smart-Money Consensus",
     "data/13f-positions.json", ["most_bought"], "ticker",
     "n_funds_buying", "SMART_MONEY",
     "tracked smart-money 13F filers are net adding shares this "
     "quarter (consensus institutional accumulation)", 25),
    ("stealth", "Stealth Accumulation", "data/stealth-accumulation.json",
     ["convergence"], "symbol", "score", "SMART_MONEY",
     "shows stealth accumulation on the tape (volume without headlines)",
     40),
    ("optflow", "Options Flow", "data/options-flow-scanner.json",
     ["unusual"], "symbol", "score", "FLOW",
     "current sampled option bars are research-only", 40),
    ("squeeze", "Squeeze Pre-Trigger", "data/squeeze-pretrigger.json",
     ["imminent_setups"], "symbol", "score", "RISK",
     "sits in a short-squeeze pre-trigger (crowding / borrow stress)", 25),
]

FAMILY_LABEL = {
    "GROWTH": "Growth", "EARNINGS": "Earnings momentum",
    "MOMENTUM": "Price momentum", "VALUE": "Value",
    "QUALITY": "Fundamental quality", "CAPITAL": "Capital allocation",
    "SMART_MONEY": "Insider / smart money", "ROTATION": "Sector rotation",
    "INCOME": "Dividend growth",
    "FLOW": "Options / flow",
    "RISK": "Squeeze / crowding",
}


from momentum_research_boundary import BASIS as MOMENTUM_BASIS, DIRECT as MOMENTUM_SOURCE, exclusion as momentum_exclusion, current as momentum_current, guard as momentum_guard, transition_state as momentum_transition_state, transition_abstention as momentum_transition_abstention

def num(v):
    try:
        f = float(v)
        return f if f == f else None
    except (TypeError, ValueError):
        return None


def dig(obj, path):
    cur = obj
    for p in path:
        if isinstance(cur, dict):
            cur = cur.get(p)
        else:
            return None
    return cur


def harvest(spec):
    """Return {SYMBOL: strength 0-1} for one engine."""
    eid, label, key, path, symf, scoref, fam, phrase, cap = spec
    if key == "data/momentum-breakout.json":
        return {}, "research_only_momentum_observations_no_vote"
    try:
        obj = json.loads(s3.get_object(
            Bucket=S3_BUCKET, Key=key)["Body"].read())
    except Exception as e:
        return {}, f"unreadable: {str(e)[:80]}"
    # A file whose engine stopped has no vote: the scorer that stopped on Aug 4 2026 still backed names here in December.
    day = str(obj.get("generated_at") or obj.get("as_of") or "")[:10] if isinstance(obj, dict) else ""
    if day[:2] == "20" and day < time.strftime("%Y-%m-%d", time.gmtime(time.time() - 10 * 86400)):
        return {}, "stopped, last written " + day
    if key == "data/options-flow-scanner.json":
        return {}, "research_only_option_observations_no_vote"
    if key == "data/insider-aggregate.json":
        from insider_research import qualified_signal
        if qualified_signal(obj) is None: return {}, "research_only_unqualified_insider_sample"
    obj = momentum_guard(key, obj)
    lst = dig(obj, path)
    if not isinstance(lst, list) or not lst:
        if isinstance(obj, dict):
            for k in (
                "all_qualifying", "convergence", "top_smart_money_only",
                "unusual", "imminent_setups", "pretrigger_setups",
                "early_setups", "setups", "candidates", "items",
                "rows", "names", "top",
            ):
                v = obj.get(k)
                if isinstance(v, list) and v:
                    lst = v
                    break
            if not isinstance(lst, list) or not lst:
                data = obj.get("data")
                if isinstance(data, list) and data:
                    lst = data
                elif isinstance(data, dict):
                    for k in ("unusual", "flow", "rows", "items"):
                        v = data.get(k)
                        if isinstance(v, list) and v:
                            lst = v
                            break
    if not isinstance(lst, list) or not lst:
        return {}, "empty"
    rows = []
    for it in lst:
        if not isinstance(it, dict):
            continue
        sym = (it.get(symf) or it.get("symbol") or it.get("ticker") or "")
        sym = str(sym).upper().strip()
        if not sym:
            continue
        sc = num(it.get(scoref)) if scoref else None
        if sc is None:
            sc = (num(it.get("piotroski")) or num(it.get("n_buyers"))
                  or num(it.get("score")) or 1.0)
        rows.append((sym, sc))
    rows.sort(key=lambda x: x[1], reverse=True)
    if cap:
        rows = rows[:cap]
    if not rows:
        return {}, "empty"
    n = len(rows)
    out = {}
    for i, (sym, _) in enumerate(rows):
        out[sym] = round(1.0 - (i / n) * 0.7, 4)
    return out, f"{n} qualified"


def _load_json(key):
    try:
        return __import__("provider_flow_research").guard(key, json.loads(s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()))
    except Exception:
        return None


def regime_haircut():
    """Temper ALL conviction when bond-vol / regime says risk-off.
    Missing docs = no haircut (honest), never a fake risk-on."""
    cut, why = 1.0, None
    bv = _load_json("data/bond-vol.json") or {}
    rg = _load_json("data/regime.json") or {}
    state = (str(bv.get("regime") or bv.get("state") or rg.get("regime")
                 or rg.get("state") or "")).lower()
    move = num(bv.get("move") or bv.get("composite") or bv.get("level"))
    if "risk-off" in state or "risk_off" in state or "stress" in state:
        cut, why = 0.82, "regime risk-off haircut"
    elif move is not None and move >= 130:
        cut, why = 0.88, "elevated bond-vol haircut"
    return cut, why, state or None, move


def forensic_flags():
    """Beneish manipulators + critical SEC events: haircut, not a fake family hit."""
    bad = set()
    notes = {}
    bn = _load_json("data/beneish.json") or {}
    for it in (bn.get("manipulators") or bn.get("high_risk") or bn.get("flags") or []):
        if not isinstance(it, dict):
            continue
        sy = str(it.get("ticker") or it.get("symbol") or "").upper().strip()
        if sy:
            bad.add(sy)
            notes[sy] = "Beneish manipulation flag"
    sec = __import__("sec_search_research").guard("data/sec-filings-intel.json", _load_json("data/sec-filings-intel.json")) or {}
    for it in (sec.get("events") or sec.get("critical") or []):
        if not isinstance(it, dict):
            continue
        sev = str(it.get("severity") or "").lower()
        if sev not in ("critical", "high"):
            continue
        sy = str(it.get("ticker") or it.get("symbol") or "").upper().strip()
        if sy:
            bad.add(sy)
            notes[sy] = notes.get(sy, "SEC material event")
    return bad, notes


def lambda_handler(event, context):
    t0 = time.time()
    now = datetime.now(timezone.utc)
    ref = {}
    try:
        sc = json.loads(s3.get_object(
            Bucket=S3_BUCKET, Key="screener/data.json")["Body"].read())
        rows = sc.get("stocks")
        if not isinstance(rows, list):
            bs = sc.get("by_symbol") or {}
            rows = list(bs.values()) if isinstance(bs, dict) else []
        for r in rows:
            if isinstance(r, dict) and r.get("symbol"):
                sy = r["symbol"].upper()
                ref[sy] = {
                    "name": r.get("name") or sy,
                    "sector": r.get("sector"),
                    "market_cap": num(r.get("marketCap")),
                    "price": num(r.get("price")),
                    "target": num(r.get("priceTargetMedian"))
                    or num(r.get("priceTargetMean")),
                }
    except Exception as e:
        print(f"[conviction] screener ref read failed: {e}")

    flags = defaultdict(list)
    coverage = {}
    for spec in SPECS:
        eid, label, key, path, symf, scoref, fam, phrase, cap = spec
        got, status = harvest(spec)
        coverage[eid] = {"label": label, "family": fam, "status": status,
                         "n": len(got)}
        for sym, strength in got.items():
            flags[sym].append((eid, label, fam, phrase, strength))

    stack = []
    for sym, hits in flags.items():
        fams = sorted({h[2] for h in hits})
        if len(fams) < 2:
            continue
        engines_hit = len(hits)
        avg_strength = sum(h[4] for h in hits) / engines_hit
        fam_c = min(len(fams), 5) / 5.0
        eng_c = min(engines_hit, 7) / 7.0
        score = round(100 * (0.55 * fam_c + 0.25 * eng_c
                             + 0.20 * avg_strength), 1)
        tier = ("CONVICTION TITAN" if len(fams) >= 4
                else "HIGH CONVICTION" if len(fams) == 3
                else "CONFIRMED")
        r = ref.get(sym, {})
        price = r.get("price")
        target = r.get("target")
        upside = (round((target - price) / price * 100, 1)
                  if price and target and price > 0 else None)
        sigs = sorted(hits, key=lambda h: h[4], reverse=True)
        signals = [{"engine": h[1], "family": h[2],
                    "family_label": FAMILY_LABEL.get(h[2], h[2]),
                    "note": h[3], "strength": round(h[4], 2)}
                   for h in sigs]
        by_fam = {}
        for h in sigs:
            by_fam.setdefault(h[2], h[3])
        fam_names = [FAMILY_LABEL.get(f, f) for f in fams]
        clause = "; ".join(
            f"{FAMILY_LABEL.get(f, f).lower()} ({by_fam[f]})"
            for f in sorted(by_fam, key=lambda f: -max(
                h[4] for h in sigs if h[2] == f)))
        why = (
            f"{r.get('name', sym)} is confirmed by {engines_hit} "
            f"independent engine{'s' if engines_hit != 1 else ''} across "
            f"{len(fams)} orthogonal factor families "
            f"({', '.join(fam_names)}). In plain terms: {clause}. When "
            "signals this different all point the same way, the noise "
            "from any one of them cancels out  that agreement is the "
            "platform's highest-conviction read."
            + (f" Analyst target ${target:.2f} ({upside:+.0f}%)."
               if target and upside is not None else ""))
        stack.append({
            "symbol": sym, "name": r.get("name", sym),
            "sector": r.get("sector"), "market_cap": r.get("market_cap"),
            "price": price, "conviction_score": score,
            "conviction_tier": tier,
            "families_hit": len(fams), "engines_hit": engines_hit,
            "families": fam_names,
            "price_target": target, "upside_pct": upside,
            "signals": signals, "why": why,
            "risk": ("Multi-factor confluence cancels single-signal noise "
                     "but not market or macro risk. Crowded high-conviction "
                     "names can still de-rate together in a broad "
                     "drawdown  size positions accordingly."),
        })

    hair, hair_why, regime_state, move_lvl = regime_haircut()
    bad, bad_notes = forensic_flags()
    for s in stack:
        notes = []
        if hair < 1.0:
            s["conviction_score"] = round(s["conviction_score"] * hair, 1)
            notes.append(hair_why)
        sy = s["symbol"]
        if sy in bad:
            s["conviction_score"] = round(s["conviction_score"] * 0.75, 1)
            s["forensic_flag"] = bad_notes.get(sy)
            notes.append(bad_notes.get(sy))
            s["risk"] = (s.get("risk") or "") + " Forensic overlay: " + (bad_notes.get(sy) or "flagged") + "."
        if notes:
            s["overlays"] = notes
    stack.sort(key=lambda x: (x["families_hit"], x["conviction_score"]),
               reverse=True)
    # Ticker-360 is diagnostic inventory, never another independent vote.
    from ticker_coverage_context import load as load_coverage_context
    t360_context = load_coverage_context(s3, S3_BUCKET)
    t360 = t360_context['by_ticker']
    for s in stack:
        tv = t360.get(s.get('symbol', ''))
        s['t360_coverage'] = tv['coverage_count'] if tv else None
        s['t360_domains'] = tv['domains'] if tv else []
        s['t360_context'] = tv
    titans = [s for s in stack if s["conviction_tier"] == "CONVICTION TITAN"]
    high = [s for s in stack if s["conviction_tier"] == "HIGH CONVICTION"]
    out = {
        "momentum_research_exclusion": momentum_exclusion(),
        "schema_version": "1.2.1-t360-context",
        "method": "cross_engine_factor_confluence",
        "ticker_360_context": {k:v for k,v in t360_context.items() if k != "by_ticker"},
        "generated_at": now.isoformat(),
        "elapsed_s": round(time.time() - t0, 2),
        "ok": len(stack) >= 1,
        "headline": (
            f"Heuristic screen: {len(stack)} names span multiple configured factor families. "
            "Independence and predictive performance are unverified."),
        "how_to_read": (
            "Factor families classify inputs; their count does not establish independent evidence. "
            "Existing conviction tiers are heuristic labels, not calibrated probabilities. "
            "Ticker-360 coverage is descriptive context and never adds a score or vote."),
        "n_total": len(stack),
        "n_titans": len(titans),
        "n_high_conviction": len(high),
        "stack": stack[:80],
        "titans": titans[:25],
        "high_conviction": high[:30],
        "family_legend": FAMILY_LABEL,
        "engine_coverage": coverage,
        "overlays": {
            "regime_haircut": hair,
            "regime_state": regime_state,
            "bond_vol": move_lvl,
            "forensic_flagged": len(bad),
        },
        "disclaimer": ("Research context only. These heuristic scores are not validated "
                       "forecasts or portfolio sizing guidance."),
    }
    s3.put_object(Bucket=S3_BUCKET, Key=OUT_KEY,
                  Body=json.dumps(out, default=str).encode("utf-8"),
                  ContentType="application/json",
                  CacheControl="public, max-age=3600")
    print(f"[best-ideas] {len(stack)} names | {len(titans)} titans | "
          f"{len(high)} high | {out['elapsed_s']}s")
    return {"statusCode": 200, "body": json.dumps({
        "ok": out["ok"], "n_total": len(stack), "titans": len(titans),
        "high": len(high)})}

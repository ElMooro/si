"""
justhodl-flow-confluence  ·  v1.1  —  THE FLOW / POSITIONING SYNTHESIZER
================================================================================
Companion to options-confluence. The audit found the flow/positioning cluster
even more fragmented (~35 engines, ~1 cross-read): 13F institutional buying, dark-
pool accumulation, ETF look-through flows, short positioning, stealth accumulation —
each measuring real money movement, none fused. So a name bought by institutions
AND accumulating in the dark pool AND seeing ETF inflows looked the same as one
flagged by a single feed. This synthesizer fuses them into ONE net flow posture
per name, with a confluence count, so corroborated smart-money movement is legible.

Fuses (per ticker, alpha-gated):
  • institutional (13F)  — 13f-positions most_bought/most_sold, smart-money clusters
  • dark pool            — dark-pool top_accumulation / top_distribution
  • ETF look-through     — flow-lookthrough actual_accumulation/distribution, capital-flow
  • short positioning    — short-interest (squeeze risk / covering), finra-short squeeze
  • stealth              — stealth-accumulation convergence
  • options flow         — unusual tape confirm
  • squeeze pre-trigger  — crowding flag (heavy_short, no extra score)

Posture: SHORT_SQUEEZE_SETUP (heavy short + accumulation/covering) / ACCUMULATION /
DISTRIBUTION / STEALTH_ACCUMULATION / *_LEAN / MIXED. ALPHA_NEGATIVE flow engines
(e.g. etf_rotation) dropped via the engine-trust gate. Output is a clean signal
consumable by best-setups/master-ranker.
"""
import json, time
from datetime import datetime, timezone
import boto3
from holdings_derived_boundary import DIRECT, CLUSTER, exclusions
from capital_research_boundary import context as capital_context

VERSION = "1.3.2"
BUCKET = "justhodl-dashboard-live"
OUT_KEY = "data/flow-confluence.json"
s3 = boto3.client("s3", "us-east-1")

TRUST_KEY = {"capital-flow": "capital_flow", "etf-flows": "etf_rotation",
             "flow-lookthrough": "etf_flow_extreme"}


def _read(key):
    try: return __import__("provider_flow_research").guard(key, json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()))
    except Exception: return {}

def _tk(x):
    if isinstance(x, dict): return (x.get("ticker") or x.get("symbol") or "").upper()
    if isinstance(x, str): return x.strip().upper()
    return ""


def preferred_share(ticker):
    """Nasdaq's fifth letter M, N, O or P marks a preferred issue (FCNCO, FCNCP). The buyback yield of the common stock
    beside it says nothing about that share."""
    return isinstance(ticker, str) and len(ticker) == 5 and ticker.isalpha() and ticker[-1] in "MNOP"


def lambda_handler(event, context):
    t0 = time.time()
    et = _read("data/engine-trust.json")
    trust_by = {e.get("signal_type"): e for e in (et.get("engines") or []) if isinstance(e, dict)}
    def gated(file_key):
        info = trust_by.get(TRUST_KEY.get(file_key))
        if not info: return True, 1.0
        if info.get("alpha_status") == "ALPHA_NEGATIVE": return False, 1.0
        if info.get("alpha_status") == "ALPHA_PROVEN":
            return True, max(1.0, min(1.35, info.get("effective_trust") or 1.0))
        return True, 1.0

    acc = {}
    def touch(tk): return acc.setdefault(tk, {"ticker": tk, "score": 0.0, "engines": set(),
                                              "heavy_short": False, "covering": False, "stealth": False, "tags": []})
    def add(tk, eng, dscore=0.0, heavy_short=False, covering=False, stealth=False, tag=None):
        if not tk or len(tk) > 6: return
        a = touch(tk); a["engines"].add(eng); a["score"] += dscore
        if heavy_short: a["heavy_short"] = True
        if covering: a["covering"] = True
        if stealth: a["stealth"] = True
        if tag and tag not in a["tags"]: a["tags"].append(tag)

    holding_inputs = {DIRECT: _read(DIRECT), CLUSTER: _read(CLUSTER)}
    # Retained as source context; no ticker universe, score or agreement votes.

    dp = __import__("offexchange_context").decision_view(_read("data/dark-pool.json"))
    for it in (dp.get("top_accumulation") or []):
        if isinstance(it, dict): add(_tk(it), "dark-pool", 0.7, tag="dark-pool accumulation")
    for it in (dp.get("top_distribution") or []):
        if isinstance(it, dict): add(_tk(it), "dark-pool", -0.7, tag="dark-pool distribution")

    inc, lift = gated("flow-lookthrough")
    if inc:
        fl = _read("data/flow-lookthrough.json")
        for it in (fl.get("actual_accumulation") or []):
            if isinstance(it, dict): add(_tk(it), "etf-lookthrough", 0.6 * lift, tag="ETF inflow accumulation")
        for it in (fl.get("actual_distribution") or []):
            if isinstance(it, dict): add(_tk(it), "etf-lookthrough", -0.6 * lift, tag="ETF outflow")

    capital_evidence = capital_context(_read("data/capital-flow.json"))

    si = __import__("short_interest_context").decision_view(_read("data/short-interest.json"))
    for bk in ("top_squeeze_risk", "top_crowded_shorts", "top_high_dtc"):
        for it in (si.get(bk) or []):
            if isinstance(it, dict): add(_tk(it), "short-interest", 0.0, heavy_short=True, tag="heavy short interest")
    for it in (si.get("top_covering") or []):
        if isinstance(it, dict): add(_tk(it), "short-interest", 0.4, covering=True, tag="shorts covering")
    for it in (__import__("short_volume_context").decision_view(_read("data/finra-short.json")).get("squeeze_candidates") or []):
        if isinstance(it, dict): add(_tk(it), "finra-short", 0.0, heavy_short=True, tag="FINRA squeeze candidate")

    sa = _read("data/stealth-accumulation.json")
    for bk in ("convergence", "top_smart_money_only", "all_qualifying"):
        for it in (sa.get(bk) or []):
            if isinstance(it, dict): add(_tk(it), "stealth", 0.5, stealth=True, tag="stealth accumulation")

    scanner_source = _read("data/options-flow-scanner.json")
    scanner_exclusion = __import__("option_scanner_boundary").context(scanner_source)
    of = __import__("option_scanner_boundary").guard("data/options-flow-scanner.json", scanner_source)
    of_lists = []
    for bk in ("unusual", "flow", "rows", "items"):
        v = of.get(bk)
        if isinstance(v, list): of_lists.append(v)
    data = of.get("data")
    if isinstance(data, list): of_lists.append(data)
    elif isinstance(data, dict):
        for bk in ("unusual", "flow", "rows"):
            v = data.get(bk)
            if isinstance(v, list): of_lists.append(v)
    seen_of = set()
    for lst in of_lists:
        for it in lst:
            if not isinstance(it, dict): continue
            tk = _tk(it)
            if not tk or tk in seen_of: continue
            seen_of.add(tk)
            add(tk, "options-flow", 0.35, tag="unusual options flow")

    sq = _read("data/squeeze-pretrigger.json")
    for bk in ("imminent_setups", "pretrigger_setups", "early_setups", "setups", "candidates"):
        for it in (sq.get(bk) or []):
            if isinstance(it, dict):
                add(_tk(it), "squeeze", 0.0, heavy_short=True, tag="squeeze pre-trigger")

    for it in (_read("data/insider-clusters.json").get("clusters") or []):
        if isinstance(it, dict):
            ni = it.get("n_insiders") or 0
            add(_tk(it), "insider", min(0.9, 0.4 + 0.1 * ni), tag=f"insider cluster ({ni})")
    bb = _read("data/buyback-yield-ranking.json")
    for bk in ("top_20_ranked", "all_ranked"):
        for it in (bb.get(bk) or []):
            if isinstance(it, dict):
                ny = it.get("ttm_buyback_yield_net_pct") or 0
                if ny > 1 and not preferred_share(_tk(it)):
                    add(_tk(it), "buyback", min(0.7, 0.3 + 0.05 * ny), tag=f"buyback yield {ny:.1f}%")
    ibc = _read("data/insider-buyback-confluence.json")
    for bk in ("top_confluences", "all_confluences", "high_conviction"):
        for it in (ibc.get(bk) or []):
            if isinstance(it, dict): add(_tk(it), "insider-buyback", 0.8, tag="insider+buyback confluence")

    hair, hair_why = 1.0, None
    bv = _read("data/bond-vol.json") or {}
    rg = _read("data/regime.json") or {}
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
    bn = _read("data/beneish.json") or {}
    for it in (bn.get("manipulators") or bn.get("high_risk") or bn.get("flags") or []):
        if isinstance(it, dict):
            sy = _tk(it)
            if sy: bad.add(sy)

    book = []
    for tk, a in acc.items():
        if hair < 1.0:
            a["score"] = a["score"] * hair
            if hair_why and hair_why not in a["tags"]:
                a["tags"].append(hair_why)
        if tk in bad:
            a["score"] = a["score"] * 0.75
            a["forensic_flag"] = "Beneish manipulation flag"
            a["tags"].append("Beneish flag")
        a["n_engines"] = len(a["engines"]); a["engines"] = sorted(a["engines"]); a["score"] = round(a["score"], 3)
        s = a["score"]
        if a["heavy_short"] and (s > 0.3 or a["covering"]):
            a["posture"] = "SHORT_SQUEEZE_SETUP"
        elif s >= 0.6 and a["n_engines"] >= 2:
            a["posture"] = "ACCUMULATION"
        elif s <= -0.6:
            a["posture"] = "DISTRIBUTION"
        elif a["stealth"] and s > 0:
            a["posture"] = "STEALTH_ACCUMULATION"
        elif s >= 0.3:
            a["posture"] = "ACCUMULATION_LEAN"
        elif s <= -0.3:
            a["posture"] = "DISTRIBUTION_LEAN"
        else:
            a["posture"] = "MIXED"
        book.append(a)

    book.sort(key=lambda x: (-x["n_engines"], -abs(x["score"])))
    by_posture, n_posture = {}, {}
    for p in ("SHORT_SQUEEZE_SETUP", "ACCUMULATION", "DISTRIBUTION", "STEALTH_ACCUMULATION",
              "ACCUMULATION_LEAN", "DISTRIBUTION_LEAN"):
        every = [b for b in book if b["posture"] == p]
        by_posture[p], n_posture[p] = every[:25], len(every)      # the list stops at 25, the count does not
    multi = [b for b in book if b["n_engines"] >= 2]

    # Ticker-360 is diagnostic inventory, never another independent vote.
    from ticker_coverage_context import load as load_coverage_context
    t360_context = load_coverage_context(s3, BUCKET)
    t360 = t360_context['by_ticker']
    for b in book:
        tv = t360.get(b['ticker'])
        b['t360_coverage'] = tv['coverage_count'] if tv else None
        b['t360_domains'] = tv['domains'] if tv else []
        b['t360_context'] = tv
    cross_validated = []  # Coverage has no validated predictive or independence evidence.

    out = {"engine": "flow-confluence", "version": VERSION, "generated_at": datetime.now(timezone.utc).isoformat(),
           "duration_s": round(time.time() - t0, 1),
           "holdings_exclusions": exclusions(holding_inputs),
           "capital_flow_exclusion": capital_evidence,
           "thesis": "Heuristic flow/positioning screen. Direct 13F, smart-money clusters and CapitalFlow contribute no score or agreement count. Other indirect paths, independence and predictive performance remain unqualified.",
           "alpha_gate": "ALPHA_NEGATIVE flow engines dropped (e.g. etf_rotation) via engine-trust.",
           "counts": {"names": len(book), "multi_engine": len(multi),
                      "t360_indexed": t360_context["indexed_rows"], "cross_validated": len(cross_validated),
                      **{p.lower(): v for p, v in n_posture.items()}},
           "multi_engine_confluence": multi[:40],
           "by_posture": by_posture,
           "ticker_map": {b["ticker"]: {"posture": b["posture"], "score": b["score"], "n_engines": b["n_engines"], "engines": b["engines"],
                                        "heavy_short": b["heavy_short"], "stealth": b["stealth"], "tags": b["tags"],
                                        "t360_coverage": b.get("t360_coverage"), "t360_domains": b.get("t360_domains", [])}
                          for b in book},
           "overlays": {"regime_haircut": hair, "regime_state": state or None,
                        "forensic_flagged": len(bad)},
           "cross_validated_tickers": cross_validated,
           "cross_validation_status": "unqualified",
           "ticker_360_context": {k:v for k,v in t360_context.items() if k != "by_ticker"},
           "note": "New synthesizer — consumable by best-setups/master-ranker so flow confluence counts as one coherent factor."}
    out["options_scanner_exclusion"] = scanner_exclusion
    s3.put_object(Bucket=BUCKET, Key=OUT_KEY, Body=json.dumps(out, default=str).encode(),
                  ContentType="application/json", CacheControl="public, max-age=900")
    print("[flow-confluence v%s] names=%d multi=%d squeeze=%d accum=%d distrib=%d stealth=%d" % (
        VERSION, len(book), len(multi), len(by_posture["SHORT_SQUEEZE_SETUP"]), len(by_posture["ACCUMULATION"]),
        len(by_posture["DISTRIBUTION"]), len(by_posture["STEALTH_ACCUMULATION"])))
    return {"statusCode": 200, "body": json.dumps(out["counts"])}

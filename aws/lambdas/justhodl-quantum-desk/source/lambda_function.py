"""
justhodl-quantum-desk -- the Quant PM Desk (cross-engine meta-allocator)
=========================================================================
ops 4257 · v1.0.0

WHY THIS EXISTS
---------------
The fleet has 766 engines answering narrow questions: regime (router /
cycle-clock / nowcast-desk), forward returns (asset-compass 12m,
forward-returns 10y), stock selection (best-setups / master-ranker),
flows (etf-fund-flows quadrants), crypto cycle (crypto-cycle-risk),
plumbing (global-liquidity), and a veto layer (risk-gate). No engine sits
where the PM sits at a hedge fund's Monday meeting: reading every desk's
book at once and writing ONE blotter -- "given everything we know, which
asset class do we hold this quarter, and which names, sized how."

This engine is that meeting. It is DETERMINISTIC (no LLM calls -- the LLM
layer can be down without degrading this desk) and every number it emits
is decomposed into named legs with the source artifact and its age, so
the output is auditable line-by-line, the way GMO / Bridgewater publish
their reasoning, not just their conclusion.

KHALID DOCTRINE (encoded, weight-tunable via env)
-------------------------------------------------
Buy quality below the 200-day, at capitulation/stealth-accumulation
flow quadrants, with huge modeled upside and small modeled downside,
where the macro regime's historical playbook AND today's liquidity
plumbing both favor the class. Never fight the risk-gate. Missing data
is disclosed as ABSTAIN legs -- never invented.

LAYERS
------
  L1 REGIME CONSENSUS  router + cycle-clock + nowcast-desk vote;
                       disagreement is disclosed, not hidden.
  L2 VETO / SIZING     risk-gate posture caps verdicts; its
                       sizing_multiplier scales every position.
  L3 ASSET LADDER      one row per investable class, scored on 6 legs:
                       discount(200dma/drawdown) · asymmetry(up/down) ·
                       strategic(10y ER percentile) · regime_fit
                       (historical playbook matrix) · plumbing(liquidity
                       slope x class beta) · cycle(crypto on-chain floor).
  L4 MONEY MAP         best-setups names gated by their class's ladder
                       verdict, boosted at CAPITULATION /
                       STEALTH_ACCUMULATION, penalized at
                       DISTRIBUTION_RALLY, sized by the risk-gate.

PLAYBOOK BASE RATES (L3 regime_fit leg) -- documented, not hidden
-----------------------------------------------------------------
STAGFLATION      1973-74, 1977-80, 2021-22: commodities/gold/energy led
                 (gold +140% '77-'80), long duration & long-multiple
                 growth worst; T-bills preserved; value > growth.
LATE_CYCLE       1999-2000, 2006-07: quality/energy/defensives lead,
                 small-caps & HY credit deteriorate first.
RECESSION_BUST   2001, 2008-09, 2020Q1: long treasuries + cash lead,
                 equities/commodities/crypto drawdown; the BUY zone for
                 the NEXT cycle forms here (deep-discount leg dominates).
REFLATION        2003, 2009-10, 2020H2-2021: small value, EM, energy,
                 crypto lead violently off the low; bonds lag.
GOLDILOCKS       1995-99, 2013-17: US large growth leads, vol sellers
                 win, gold flat; everything risk-on works, bonds ok.
DISINFLATION     1982-85, 2023-24: duration + large growth lead as real
                 yields fall; commodities lag.
NEUTRAL          uninformative prior 0.5 everywhere.

Sources are sibling artifacts in s3://justhodl-dashboard-live; each is
read defensively (multiple field-name fallbacks -- house wrapper
doctrine: never assume a sibling's schema, read what is there, disclose
what is not).

OUT: data/quantum-desk.json (+ rolling data/quantum-desk-history.json)
"""

import json
import os
import time
from datetime import datetime, timezone

try:  # no stock or fund goes out as a buy while Copp says no (Khalid, 2027-01-02; aws/shared/copp_gate_docs.py)
    import copp_gate_docs
    copp_gate_docs.install()
except ImportError:
    pass
try:
    import boto3
except ImportError:      # fixture-mode unit tests run without the SDK
    boto3 = None

VERSION = "2.3.4"
OPS = 4257
REGION = os.environ.get("AWS_REGION", "us-east-1")
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
OUT_KEY = "data/quantum-desk.json"
HIST_KEY = "data/quantum-desk-history.json"
LOCAL_DIR = os.environ.get("QD_LOCAL_DIR")  # unit-test fixture mode only

s3 = boto3.client("s3", region_name=REGION) if (boto3 and not LOCAL_DIR) else None  # noqa("s3", region_name=REGION) if not LOCAL_DIR else None
# ── weights (env-tunable; renormalized over legs actually present) ──────
def _w(name, dflt):
    try:
        return float(os.environ.get(name, dflt))
    except Exception:
        return dflt

W = {
    "discount":  _w("W_DISCOUNT", 0.22),   # below 200dma / drawdown depth
    "asymmetry": _w("W_ASYM",     0.22),   # modeled upside vs downside
    "strategic": _w("W_STRAT",    0.14),   # 10y ER vs own history
    "regime":    _w("W_REGIME",   0.16),   # playbook base rate
    "plumbing":  _w("W_PLUMB",    0.13),   # liquidity slope x class beta
    "cycle":     _w("W_CYCLE",    0.13),   # crypto on-chain floor/blowoff
}
MM_W = {  # money-map name-level weights
    "conviction": _w("MM_W_CONV",  0.34),  # best-setups composite (carries
                                           # census moat/quality + factor
                                           # + industry priors already)
    "quadrant":   _w("MM_W_QUAD",  0.22),  # flow-quadrant bottom-buyer bias
    "class_gate": _w("MM_W_CLASS", 0.24),  # its asset class's ladder score
    "flow":       _w("MM_W_FLOW",  0.20),  # squeeze fuel / smart money
}

SOURCES = {
    "sources_census":  {"key": "data/quantum-desk-sources.json",     "max_age_h": 24 * 14},
    "canary_warroom":  {"key": "data/canary-warroom.json",           "max_age_h": 26},
    "ka_metrics":      {"key": "data/ka-metrics.json",               "max_age_h": 30},
    "global_recession": {"key": "data/global-recession.json",        "max_age_h": 30},
    "macro_nowcast":   {"key": "data/macro-nowcast.json",            "max_age_h": 30},
    "us_cycle":        {"key": "data/us-cycle.json",                 "max_age_h": 30},
    "fi_census":       {"key": "data/fi-census.json",                "max_age_h": 40},
    "etf_true_flows":  {"key": "data/etf-true-flows.json",           "max_age_h": 40},
    "bond_vol":        {"key": "data/bond-vol.json",                 "max_age_h": 40},
    "stress_scenarios": {"key": "data/stress-scenarios.json",        "max_age_h": 60},
    "signal_backtest": {"key": "data/signal-backtest.json",          "max_age_h": 90},
    "cftc_deep":       {"key": "data/cftc-deep-view.json",           "max_age_h": 200},
    "rotation_dash":   {"key": "data/rotation-dashboard.json",       "max_age_h": 40},
    "tail_risk":       {"key": "data/tail-risk.json",                "max_age_h": 40},
    "treasury_noise":  {"key": "data/treasury-noise.json",           "max_age_h": 40},
    "industry_boom":   {"key": "data/industry-boom.json",            "max_age_h": 40},
    "boom_stage":      {"key": "data/boom-stage.json",               "max_age_h": 40},
    "alpha_decay":     {"key": "data/alpha-decay.json",              "max_age_h": 40},
    "treasury_rehypo": {"key": "data/treasury-rehypo.json",          "max_age_h": 40},
    "trend_reversal":  {"key": "data/trend-reversal.json",           "max_age_h": 30},
    "asset_compass":   {"key": "data/asset-compass.json",            "max_age_h": 30},
    "forward_returns": {"key": "data/forward-returns.json",          "max_age_h": 200},
    "best_setups":     {"key": "data/best-setups.json",              "max_age_h": 8},
    "master_alloc":    {"key": "data/master-allocation.json",        "max_age_h": 30},
    "router":          {"key": "data/regime-conditional-router.json","max_age_h": 30},
    "cycle_clock":     {"key": "data/cycle-clock.json",              "max_age_h": 30},
    "nowcast":         {"key": "data/nowcast-desk.json",             "max_age_h": 30},
    "risk_gate":       {"key": "data/risk-gate.json",                "max_age_h": 30},
    "liquidity":       {"key": "data/global-liquidity.json",         "max_age_h": 80},
    "crypto_cycle":    {"key": "data/crypto-cycle-risk.json",        "max_age_h": 12},
    "etf_flows":       {"key": "etf-flows/daily.json",               "max_age_h": 40},
    "indicator_bus":   {"key": "data/indicator-bus.json",            "max_age_h": 40},
}

# ── canonical classes + liquidity beta (sensitivity of class to rising
#    net liquidity; sign/magnitude from 2009-2025 QE/QT episode betas) ──
CLASSES = {
    "US_LARGE":       0.7, "US_SMALL_VALUE": 0.8, "INTL_DM": 0.6,
    "EM":             0.8, "GOLD":           0.4, "SILVER":  0.6,
    "COMMODITIES":    0.5, "ENERGY":         0.4, "BONDS_LONG": 0.2,
    "TBILLS":        -0.2, "TIPS":           0.1, "CREDIT_HY": 0.6,
    "BTC":            1.0, "ETH":            1.0, "REITS":   0.6,
    "CASH":          -0.3,
}

PLAYBOOK = {  # regime -> class -> historical base-rate fit 0..1
    "STAGFLATION": {
        "GOLD": .95, "SILVER": .85, "COMMODITIES": .9, "ENERGY": .9,
        "TIPS": .75, "TBILLS": .65, "US_SMALL_VALUE": .55, "CASH": .6,
        "EM": .5, "INTL_DM": .45, "US_LARGE": .35, "CREDIT_HY": .3,
        "REITS": .3, "BONDS_LONG": .15, "BTC": .45, "ETH": .4,
    },
    "LATE_CYCLE": {
        "ENERGY": .8, "GOLD": .7, "US_LARGE": .55, "TBILLS": .65,
        "TIPS": .6, "COMMODITIES": .65, "CASH": .6, "INTL_DM": .5,
        "SILVER": .55, "US_SMALL_VALUE": .35, "EM": .4, "CREDIT_HY": .3,
        "REITS": .35, "BONDS_LONG": .45, "BTC": .45, "ETH": .4,
    },
    "RECESSION_BUST": {
        "BONDS_LONG": .9, "TBILLS": .8, "CASH": .75, "GOLD": .65,
        "TIPS": .6, "US_LARGE": .3, "US_SMALL_VALUE": .25, "INTL_DM": .25,
        "EM": .2, "COMMODITIES": .2, "ENERGY": .2, "SILVER": .35,
        "CREDIT_HY": .2, "REITS": .2, "BTC": .25, "ETH": .2,
    },
    "REFLATION": {
        "US_SMALL_VALUE": .9, "EM": .85, "ENERGY": .8, "BTC": .9,
        "ETH": .85, "SILVER": .8, "COMMODITIES": .75, "CREDIT_HY": .75,
        "INTL_DM": .7, "US_LARGE": .65, "REITS": .65, "GOLD": .55,
        "TIPS": .45, "BONDS_LONG": .25, "TBILLS": .2, "CASH": .15,
    },
    "GOLDILOCKS": {
        "US_LARGE": .85, "INTL_DM": .65, "EM": .6, "US_SMALL_VALUE": .6,
        "CREDIT_HY": .65, "REITS": .6, "BTC": .7, "ETH": .65,
        "BONDS_LONG": .55, "TIPS": .5, "GOLD": .35, "SILVER": .35,
        "COMMODITIES": .4, "ENERGY": .4, "TBILLS": .35, "CASH": .3,
    },
    "DISINFLATION": {
        "BONDS_LONG": .85, "US_LARGE": .8, "REITS": .65, "TIPS": .6,
        "CREDIT_HY": .6, "INTL_DM": .55, "EM": .5, "US_SMALL_VALUE": .5,
        "GOLD": .5, "BTC": .6, "ETH": .55, "TBILLS": .45,
        "SILVER": .4, "COMMODITIES": .3, "ENERGY": .3, "CASH": .35,
    },
    "NEUTRAL": {c: .5 for c in CLASSES},
}

REGIME_ALIASES = {
    "STAGFLATION": "STAGFLATION", "STAGFLATIONARY": "STAGFLATION",
    "LATE-CYCLE": "LATE_CYCLE", "LATE_CYCLE": "LATE_CYCLE",
    "LATECYCLE": "LATE_CYCLE", "SLOWDOWN": "LATE_CYCLE",
    "RECESSION": "RECESSION_BUST", "BUST": "RECESSION_BUST",
    "CONTRACTION": "RECESSION_BUST", "DEFLATION": "RECESSION_BUST",
    "RISK_OFF": "RECESSION_BUST",
    "REFLATION": "REFLATION", "RECOVERY": "REFLATION",
    "EARLY-CYCLE": "REFLATION", "EARLY_CYCLE": "REFLATION",
    "EXPANSION": "GOLDILOCKS", "GOLDILOCKS": "GOLDILOCKS",
    "MID-CYCLE": "GOLDILOCKS", "MID_CYCLE": "GOLDILOCKS",
    "DISINFLATION": "DISINFLATION", "DISINFLATIONARY": "DISINFLATION",
    # real sibling vocabularies (nowcast quadrant, cycle-clock
    # investment-clock, router sleeves) -- ops 4258 ground truth
    "SOFT LANDING": "GOLDILOCKS", "SOFT-LANDING": "GOLDILOCKS",
    "HARD LANDING": "RECESSION_BUST", "HARD-LANDING": "RECESSION_BUST",
    "OVERHEAT": "LATE_CYCLE", "DOWNTURN": "RECESSION_BUST",
    "DEFLATION-BUST": "RECESSION_BUST", "DEFLATION_BUST": "RECESSION_BUST",
}
REGIME_KEYS = ("regime", "phase", "cycle_phase", "primary_regime",
               "nowcast_regime", "label", "quadrant_regime", "state")


def deep_find_regime(doc, depth=5):
    """Bounded walk: first alias-mappable regime string under a
    regime-ish key, in stable order. Survives sibling refactors."""
    if depth < 0 or doc is None:
        return None
    if isinstance(doc, dict):
        for k in REGIME_KEYS:                      # direct hits first
            v = doc.get(k)
            if isinstance(v, str):
                r = norm_regime(v)
                if r:
                    return r
        for k in sorted(doc):                      # then descend, stable
            r = deep_find_regime(doc[k], depth - 1)
            if r:
                return r
    elif isinstance(doc, list):
        for item in doc[:20]:
            r = deep_find_regime(item, depth - 1)
            if r:
                return r
    return None


def deep_find_setups(doc, depth=4):
    """First list[dict] that looks like setups rows (ticker/symbol +
    conviction/score on several items)."""
    if depth < 0 or doc is None:
        return None
    if isinstance(doc, list):
        hits = [x for x in doc[:80] if isinstance(x, dict)
                and (x.get("ticker") or x.get("symbol"))
                and (x.get("conviction") is not None
                     or x.get("score") is not None)]
        if len(hits) >= 3:
            return doc
    if isinstance(doc, dict):
        for k in ("setups", "top", "rows", "items", "list"):  # fast paths
            r = deep_find_setups(doc.get(k), depth - 1)
            if r:
                return r
        for k in sorted(doc):
            r = deep_find_setups(doc[k], depth - 1)
            if r:
                return r
    elif isinstance(doc, list):
        for item in doc[:10]:
            r = deep_find_setups(item, depth - 1)
            if r:
                return r
    return None

CLASS_KEYWORDS = [  # asset-name -> canonical class (first match wins)
    (("BITCOIN", "BTC"), "BTC"), (("ETHEREUM", "ETH"), "ETH"),
    (("T-BILL", "TBILL", "BIL", "SHV", "SGOV", "0-3 MONTH"), "TBILLS"),
    (("TIP",), "TIPS"),
    (("LONG TREASUR", "TREASUR", "TLT", "IEF", "20+", "ZROZ", "EDV",
      "LONG BOND"), "BONDS_LONG"),
    (("HIGH YIELD", "HYG", "JNK", "CREDIT"), "CREDIT_HY"),
    (("GOLD", "GLD", "IAU"), "GOLD"), (("SILVER", "SLV"), "SILVER"),
    (("ENERGY", "XLE", "OIL", "USO", "CRUDE"), "ENERGY"),
    (("COMMODIT", "DBC", "GSG", "PDBC"), "COMMODITIES"),
    (("REIT", "VNQ", "REAL ESTATE"), "REITS"),
    (("EMERGING", "EEM", "VWO", " EM "), "EM"),
    (("INTERNATIONAL", "DEVELOPED", "EAFE", "EFA", "VEA", "EX-US"), "INTL_DM"),
    (("SMALL", "VALUE", "IWM", "AVUV", "RUSSELL 2000", "VBR"), "US_SMALL_VALUE"),
    (("CASH", "MONEY MARKET"), "CASH"),
    (("S&P", "SPY", "VOO", "US LARGE", "NASDAQ", "QQQ", "US EQUIT",
      "US STOCK", "LARGE CAP", "TOTAL MARKET", "VTI"), "US_LARGE"),
]


# ── tolerant plumbing ───────────────────────────────────────────────────
def _now():
    return datetime.now(timezone.utc)


def clamp(v, lo=0.0, hi=1.0):
    return max(lo, min(hi, v))


def num(v):
    try:
        f = float(v)
        return f if f == f else None  # NaN guard
    except (TypeError, ValueError):
        return None


def dig(doc, *paths):
    """First non-None value at any of several dotted paths."""
    for p in paths:
        cur = doc
        ok = True
        for part in p.split("."):
            if isinstance(cur, dict) and part in cur:
                cur = cur[part]
            else:
                ok = False
                break
        if ok and cur is not None:
            return cur
    return None


def read_source(name, spec):
    """-> (doc|None, meta{status, age_h, key})."""
    key = spec["key"]
    try:
        if LOCAL_DIR:
            path = os.path.join(LOCAL_DIR, os.path.basename(key))
            if not os.path.exists(path):
                return None, {"status": "missing", "age_h": None, "key": key}
            with open(path) as f:
                doc = json.load(f)
            age_h = 0.0
        else:
            obj = s3.get_object(Bucket=BUCKET, Key=key)
            doc = json.loads(obj["Body"].read())
            age_h = round(
                (_now() - obj["LastModified"]).total_seconds() / 3600.0, 1)
        if __import__("provider_flow_research").covered(key):
            return None, {"status": "research_only", "age_h": age_h, "key": key, "reason": "flow_observations_do_not_qualify_an_investment_vote"}
        if key == 'data/master-allocation.json':
            return __import__('master_allocation_authority').decision_view(doc), {'status':'research_only','age_h':age_h,'key':key}
        stale = age_h is not None and age_h > spec["max_age_h"]
        return __import__("nowcast_research").guard(key,__import__("cycle_research").guard(key,__import__("tail_research").guard(key,doc))), {"status": "stale" if stale else "ok",
                     "age_h": age_h, "key": key}
    except Exception as e:
        return None, {"status": "missing", "age_h": None, "key": key,
                      "error": str(e)[:120]}


COMPASS_CLASS = {  # asset-compass row["class"] vocabulary (ops 4259 probe)
    "cash": "CASH", "tbill": "TBILLS", "tbills": "TBILLS",
    "gold": "GOLD", "silver": "SILVER", "energy": "ENERGY",
    "commodities": "COMMODITIES", "commodity": "COMMODITIES",
    "btc": "BTC", "bitcoin": "BTC", "eth": "ETH", "ethereum": "ETH",
    "reit": "REITS", "reits": "REITS", "tips": "TIPS",
    "bonds": "BONDS_LONG", "bond": "BONDS_LONG",
    "duration": "BONDS_LONG", "long_treasury": "BONDS_LONG",
    "bonds_long": "BONDS_LONG", "treasuries": "BONDS_LONG",
    "credit": "CREDIT_HY", "hy": "CREDIT_HY",
    "em": "EM", "em_equity": "EM", "intl": "INTL_DM", "dm": "INTL_DM",
    "intl_dm": "INTL_DM", "ex_us": "INTL_DM",
    "small_value": "US_SMALL_VALUE", "us_small": "US_SMALL_VALUE",
    "small": "US_SMALL_VALUE", "value": "US_SMALL_VALUE",
    "equity": "US_LARGE", "us_equity": "US_LARGE", "us_large": "US_LARGE",
    "spx": "US_LARGE", "growth": "US_LARGE",
}


def classify_asset(name):
    raw = str(name or "").strip().lower()
    if raw in COMPASS_CLASS:
        return COMPASS_CLASS[raw]
    up = " %s " % raw.upper()
    for keys, cls in CLASS_KEYWORDS:
        if any(k in up for k in keys):
            return cls
    return None


def norm_regime(label):
    if not label:
        return None
    up = str(label).upper().replace("·", " ").strip()
    for alias, canon in REGIME_ALIASES.items():
        if alias in up:
            return canon
    return None


# ── L1 regime consensus ─────────────────────────────────────────────────
def regime_consensus(docs):
    votes = []
    for src, paths in (
        ("global_recession", ("regime", "status", "verdict", "label")),
        ("router",      ("regime", "primary_regime", "sleeve.regime")),
        ("cycle_clock", ("regime", "phase", "cycle_phase", "clock.phase",
                         "label")),
        ("nowcast",     ("regime", "nowcast_regime", "label",
                         "desk.regime")),
    ):
        doc = docs.get(src)
        if not doc:
            continue
        r = norm_regime(dig(doc, *paths)) or deep_find_regime(doc)
        if r:
            votes.append({"source": src, "regime": r})
    abst = []
    for src2, doc in (("router", docs.get("router")),):
        if doc:
            lbl = dig(doc, "primary_regime", "regime")
            if lbl and not norm_regime(lbl) and \
                    not any(v["source"] == src2 for v in votes):
                abst.append({"source": src2, "label": str(lbl)[:40],
                             "note": "explicitly uncertain -- abstains"})
    if not votes:
        return {"regime": "NEUTRAL", "votes": [], "abstained": abst,
                "unanimous": False,
                "note": "no regime engine readable -- neutral prior"}
    counts = {}
    for v in votes:
        counts[v["regime"]] = counts.get(v["regime"], 0) + 1
    win = max(counts, key=counts.get)
    return {"regime": win, "votes": votes, "abstained": abst,
            "unanimous": len(counts) == 1 and len(votes) > 1,
            "disagreement": sorted(counts) if len(counts) > 1 else None}


# ── L2 risk-gate ────────────────────────────────────────────────────────
def risk_layer(doc):
    from risk_gate_authority import context
    return context(doc, max_age_h=30)


# ── L3 ladder legs ──────────────────────────────────────────────────────
def leg_discount(row):
    """Depth below 200dma (preferred) or drawdown-from-high. 0.5 = at
    trend; 1.0 = deeply below (Khalid's buy zone); 0.0 = far above."""
    tr = row.get("trend")
    if isinstance(tr, dict):
        pv = num(tr.get("px_vs_200dma_pct"))   # ops 4261: the exact
        if pv is not None:                     # field for Khalid's lens
            gap = pv / 100.0
            return clamp(0.5 - gap * 2.5), "px_vs_200dma", round(pv, 1)
        lbl = str(tr.get("label") or "")
        import re as _re
        m = _re.search(r"(-?\d+(?:\.\d+)?)\s*%", lbl)
        gap = None
        if m:
            gap = float(m.group(1)) / 100.0
            if "BELOW" in lbl.upper() and gap > 0:
                gap = -gap
        elif "BELOW" in lbl.upper():
            gap = -0.08          # below trend, magnitude unstated
        elif "ABOVE" in lbl.upper():
            gap = 0.08
        if gap is not None:
            return clamp(0.5 - gap * 2.5), "trend_label", \
                round(gap * 100, 1)
    price = num(dig(row, "price", "last", "close"))
    ma = None
    for f in ("ma200", "sma200", "dma200", "ma_200", "sma_200",
              "ma200_price"):
        ma = num(row.get(f))
        if ma:
            break
    if price and ma and ma > 0:
        gap = (price - ma) / ma           # negative = below trend
        return clamp(0.5 - gap * 2.5), "vs_200dma", round(gap * 100, 1)
    dd = num(dig(row, "drawdown_pct", "drawdown", "dd_pct",
                 "off_high_pct"))
    if dd is not None:
        d = abs(dd) / 100.0 if abs(dd) > 1 else abs(dd)
        return clamp(0.35 + d * 1.3), "drawdown", round(-abs(d) * 100, 1)
    return None, None, None


def leg_asymmetry(row):
    up = num(dig(row, "upside_pct", "upside", "er_upside"))
    dn = num(dig(row, "downside_pct", "downside", "er_downside"))
    if up is not None and dn is not None and abs(dn) > 0.01:
        ratio = up / abs(dn)
        return clamp(ratio / 4.0), round(ratio, 2)   # 4:1 saturates
    asym = row.get("asym")
    if isinstance(asym, dict):
        rt = num(asym.get("ratio"))            # ops 4261: precomputed,
        if rt is not None:                     # capped at 25 upstream
            return clamp(rt / 4.0), round(rt, 2)
        ups = [num(v) for k, v in asym.items()
               if any(t in k.lower() for t in ("up", "bull", "gain"))]
        dns = [num(v) for k, v in asym.items()
               if any(t in k.lower() for t in ("down", "bear", "loss",
                                               "risk", "dd"))]
        u = next((x for x in ups if x is not None), None)
        dn2 = next((x for x in dns if x is not None), None)
        if u is not None and dn2 is not None and abs(dn2) > 1e-9:
            ratio = abs(u) / abs(dn2)
            return clamp(ratio / 4.0), round(ratio, 2)
        rt = num(asym.get("ratio")) or num(asym.get("score"))
        if rt is not None:
            return clamp(rt / 4.0 if rt > 1.2 else rt), rt
    a = num(dig(row, "asymmetry", "asym_score", "asymmetry_score"))
    if a is not None:
        return clamp(a if a <= 1 else a / 100.0), a
    ex = num(row.get("excess_vs_cash_pp"))     # last resort: modeled 1y
    if ex is not None:                         # excess return vs cash
        return clamp(0.5 + ex / 20.0), None
    return None, None


def leg_strategic(fr_doc, cls, name):
    if not fr_doc:
        return None, None
    rows = (dig(fr_doc, "assets", "rows", "classes") or [])
    if isinstance(rows, dict):
        rows = [dict(v, name=k) for k, v in rows.items()
                if isinstance(v, dict)]
    best = None
    for r in rows:
        rn = str(dig(r, "name", "asset", "class", "ticker") or "")
        if classify_asset(rn) == cls or rn.upper() in str(name).upper():
            best = r
            break
    if not best:
        return None, None
    pct = num(dig(best, "current_vs_history_percentile",
                  "er_percentile", "percentile", "er_vs_history_pct"))
    if pct is not None:  # high ER vs own history = historically cheap
        p = pct / 100.0 if pct > 1 else pct
        return clamp(p), round(p * 100)
    er = num(dig(best, "er_10y", "expected_return_10y", "er",
                 "forward_return"))
    if er is not None:
        e = er if abs(er) < 1 else er / 100.0
        return clamp(0.5 + e * 3.0), round(e * 100, 1)
    return None, None


def leg_plumbing(liq_doc, cls):
    if not liq_doc or liq_doc.get("calls_eligible") is not True:
        return None, None
    slope = None
    def _scan(d, depth=3):
        if depth < 0:
            return None
        if isinstance(d, dict):
            for k, v in d.items():
                kl = k.lower()
                if any(t in kl for t in ("slope", "delta", "chg",
                                         "change", "momentum", "13w",
                                         "4w", "trend")) \
                        and num(v) is not None:
                    return num(v)
            for v in d.values():
                x = _scan(v, depth - 1)
                if x is not None:
                    return x
        return None
    slope = _scan(liq_doc)
    if slope is None:
        lvl = num(dig(liq_doc, "index", "gli", "global_liquidity_index",
                      "net_liquidity"))
        if lvl is None:
            return None, None
        slope = 0.0  # level known, direction not -> neutral
    direction = clamp(0.5 + (0.5 if slope > 0 else -0.5 if slope < 0
                             else 0.0) * 0.8)
    beta = CLASSES.get(cls, 0.5)
    return clamp(0.5 + (direction - 0.5) * beta * 2.0), \
        ("rising" if slope > 0 else "falling" if slope < 0 else "flat")


def leg_cycle(cc_doc, cls):
    if cls not in ("BTC", "ETH") or not cc_doc:
        return None, None
    mvrv = num(dig(cc_doc, "mvrv", "btc.mvrv", "metrics.mvrv",
                   "cycle.mvrv"))
    nupl = num(dig(cc_doc, "nupl", "btc.nupl", "metrics.nupl"))
    risk = num(dig(cc_doc, "risk_score", "dump_risk", "score"))
    detail = {"mvrv": mvrv, "nupl": nupl, "risk": risk}
    if mvrv is not None:
        if mvrv < 1.0:
            return 0.95, detail       # below realized price: cycle floor
        if mvrv < 1.3:
            return 0.75, detail
        if mvrv > 3.0:
            return 0.10, detail       # blowoff
        return clamp(1.0 - (mvrv - 1.0) / 2.5), detail
    if risk is not None:
        r = risk / 100.0 if risk > 1 else risk
        return clamp(1.0 - r), detail
    return None, None


def score_legs(legs):
    used = {k: v for k, v in legs.items() if v is not None}
    if not used:
        return None, []
    tot = sum(W[k] for k in used)
    return round(sum(W[k] * used[k] for k in used) / tot, 3), sorted(used)


def verdict_for(score, legs, risk, canary_veto=False):
    if risk.get("allows_new_entries") is not True or risk.get("sizing_multiplier") is None:
        return "ABSTAIN"
    if canary_veto and score is not None and score >= 0:
        score = min(score, 0.72)  # RED barometer: never BUY_ZONE
    if score is None:
        return "ABSTAIN"
    v = ("BUY_ZONE" if score >= 0.66 and (legs.get("discount") or 0) >= 0.5
         else "ACCUMULATE" if score >= 0.55
         else "NEUTRAL" if score >= 0.42 else "AVOID")
    if (risk.get("posture") or "").upper().startswith("RISK_OFF") \
            and v == "BUY_ZONE":
        v = "ACCUMULATE"  # gate caps aggression, never inverted
    return v


def _khalid_index_block(doc):
    """Khalid's original composite, honored beside the risk-gate."""
    if not doc:
        return None
    ri = num(dig(doc, "risk_index", "khalid_index", "score"))
    return {"risk_index": ri, "grade": dig(doc, "grade", "rating"),
            "phase": dig(doc, "phase", "market_phase"),
            "llm_status": doc.get("llm_status"),
            "note": "original Khalid Index composite (ka-metrics)"}


def _canary_block(doc):
    """Canary war-room master barometer -- equal weight per canary
    (Khalid spec 2026-07-09). Second veto layer at RED."""
    if not doc:
        return None
    # real doc shape (warroom source, ops 4278): master.band,
    # master.early_warning_0_100, master.n_firing, firing[] names
    level = dig(doc, "master.band", "master_barometer.level", "level")
    score = num(dig(doc, "master.early_warning_0_100",
                    "master_barometer.score", "score"))
    firing = doc.get("firing") or dig(doc, "master_barometer.triggered")
    if isinstance(firing, list):
        def _fname(f):
            if isinstance(f, dict):
                return (f.get("label") or f.get("canary")
                        or f.get("name") or f.get("key")
                        or "%s:%s" % (f.get("mechanism", "?"),
                                      f.get("mech_key")
                                      or f.get("metric") or "?"))
            return str(f)
        firing = [str(_fname(f))[:30] for f in firing[:8]]
    n_f = num(dig(doc, "master.n_firing"))
    n_c = num(dig(doc, "master.n_canaries"))
    return {"level": str(level)[:20] if level else None,
            "score": score,
            "n_firing": n_f, "n_canaries": n_c,
            "triggered": firing if isinstance(firing, list) else None,
            "headline": (dig(doc, "master.headline") or "")[:160] or None,
            "veto_active": str(level or "").upper() in
            ("RED", "CRITICAL", "ALERT", "SEVERE")}


def _coverage_block(census):
    c = (census or {}).get("census") or {}
    return {"engines": c.get("engines"),
            "live_artifacts": c.get("live_artifacts"),
            "fresh_26h": c.get("fresh_26h"),
            "ticker_sources_consulted":
            len((census or {}).get("per_ticker_sources") or []),
            "census_at": (census or {}).get("generated_at")}


NAMEISH = ("name", "id", "pair", "label", "title", "industry", "market", "ticker")


def _rows_with(doc, need, depth=0, path="$"):
    """First list of dicts carrying the needed fields; 'name' matches
    any name-ish key (fleet engines use id/pair/label too)."""
    if depth > 4 or doc is None:
        return None
    if isinstance(doc, list) and doc and isinstance(doc[0], dict):
        def has(field):
            keys = NAMEISH if field == "name" else (field,)
            return any(any(k in r for k in keys) for r in doc[:4])
        if all(has(n) for n in need):
            return doc
    if isinstance(doc, dict):
        for k in list(doc)[:40]:
            r = _rows_with(doc[k], need, depth + 1, path + "." + str(k))
            if r:
                return r
    if isinstance(doc, list):
        for x in doc[:5]:
            r = _rows_with(x, need, depth + 1)
            if r:
                return r
    return None


def build_macro_board(docs):
    """ops 4292: the macro a PM checks before any buy -- straight from
    the fleet's own engines, defensively read, honest Nones."""
    out = {}
    nc = docs.get("macro_nowcast")
    rows = _rows_with(nc, ("name", "z")) or []
    top = sorted((r for r in rows if num(r.get("z")) is not None),
                 key=lambda r: -abs(num(r.get("z"))))[:6]
    out["nowcast"] = {
        "regime": dig(nc or {}, "regime", "nowcast_regime", "label"),
        "top": [{"name": str(next((r[k] for k in NAMEISH
                                    if r.get(k)), "?"))[:30],
                 "z": round(num(r.get("z")), 2),
                 "signal": r.get("signal")} for r in top]} if nc else None
    uc = docs.get("us_cycle")
    if uc:
        legs = _rows_with(uc, ("name", "z")) or []
        worst = sorted((r for r in legs if num(r.get("z")) is not None),
                       key=lambda r: -abs(num(r.get("z"))))[:3]
        out["us_cycle"] = {"score": num(dig(
                               uc, "cycle_score.score_0_100",
                               "score", "cycle_score.score")),
                           "level": dig(uc, "cycle_score.level",
                                        "level", "band"),
                           "worst": [{"name": next(
                               (r[k] for k in NAMEISH
                                if r.get(k)), "?"),
                                      "z": round(num(r.get("z")), 2)}
                                     for r in worst]}
    fi = docs.get("fi_census")
    if fi:
        rows = _rows_with(fi, ("name", "z")) or []
        out["credit"] = [{"name": str(next((r[k] for k in NAMEISH
                                            if r.get(k)), "?"))[:18],
                          "z": round(num(r.get("z")), 2)}
                         for r in rows[:5]
                         if num(r.get("z")) is not None] or None
    bv = docs.get("bond_vol")
    if bv:
        rows = _rows_with(bv, ("z",)) or []
        zs = [num(r.get("z")) for r in rows if num(r.get("z"))
              is not None]
        out["bond_vol_z"] = round(zs[0], 2) if zs else None
    bs = docs.get("boom_stage")
    if bs:
        sigs = bs.get("signals") or []
        out["boom_stage"] = {
            "n_signals": len(sigs),
            "top": [str(s0.get("line") or
                        "%s:%s" % (s0.get("type"), s0.get("pair"))
                        )[:80] for s0 in sigs[:2]] or None,
            "stage": dig(bs, "stage", "label", "phase")}
    gr = docs.get("global_recession")
    if gr:
        out["global_recession"] = {
            "status": dig(gr, "status", "regime", "verdict"),
            "confirmed": dig(gr, "confirmed", "n_confirmed"),
            "watch": dig(gr, "watch", "n_watch")}
    return out or None


def build_risk_panel(docs, risk, canary):
    """Risk-gate decomposed + the veto stack with flip conditions."""
    rg = docs.get("risk_gate") or {}
    legs = _rows_with(rg, ("name",)) or []
    legs = [l for l in legs if any(k in l for k in
                                   ("score", "value", "state",
                                    "signal"))][:8]
    panel = {"gate_legs": [{"name": str(l.get("name"))[:34],
                            "value": l.get("score", l.get("value")),
                            "state": l.get("state", l.get("signal"))}
                           for l in legs] or None,
             "veto_stack": [
        {"name": "risk-gate", "state": risk.get("posture"),
         "sizing_x": risk.get("sizing_multiplier"),
         "active": (risk.get("sizing_multiplier") is None or risk["sizing_multiplier"] < 1),
         "flips_when": "A reviewed portfolio-sizing model qualifies with reproducible "
                       "out-of-sample evidence and current eligible inputs; no threshold alone grants permission."},
        {"name": "canary-barometer",
         "state": "%s %s" % ((canary or {}).get("level"),
                             (canary or {}).get("score")),
         "active": bool((canary or {}).get("veto_active")),
         "flips_when": "master band reaches RED (caps BUY_ZONE) / "
                       "eases below WATCH"},
    ]}
    return panel


def build_decision(ladder, risk, canary, hist_rows, money_map):
    """The buy/no-buy card for the top class: checklist, blockers,
    and what changed since the previous snapshot."""
    if not ladder:
        return None
    top = ladder[0]
    L = top.get("legs") or {}
    checklist = [{"leg": k, "value": L.get(k),
                  "ok": (L.get(k) is not None and L[k] >= 0.5)}
                 for k in ("discount", "asymmetry", "strategic",
                           "regime", "plumbing", "cycle")
                 if k in L]
    blockers = []
    if (risk.get("sizing_multiplier") is None or risk["sizing_multiplier"] < 1):
        blockers.append(risk.get("note") or "Risk Gate sizing authority unavailable; abstain from a new recommendation")
    if (canary or {}).get("veto_active"):
        blockers.append("canary barometer RED veto: BUY_ZONE capped")
    prev = hist_rows[-2] if hist_rows and len(hist_rows) >= 2 else {}
    prev_scores = prev.get("scores") or {}
    deltas = []
    for r in ladder[:6]:
        pv = prev_scores.get(r["class"])
        if pv is not None and r.get("score") is not None:
            deltas.append({"class": r["class"],
                           "d": round(r["score"] - pv, 3)})
    prev_names = set(prev.get("top_names") or [])
    now_names = [m["ticker"] for m in money_map[:8]]
    return {
        "class": top["class"], "verdict": top["verdict"] if risk.get("allows_new_entries") is True else "ABSTAIN",
        "score": top["score"],
        "checklist": checklist,
        "n_ok": sum(1 for c in checklist if c["ok"]),
        "blockers": blockers,
        "since_yesterday": {
            "regime_prev": prev.get("regime"),
            "sizing_prev": prev.get("sizing_x"),
            "score_deltas": deltas,
            "names_in": [n for n in now_names[:3]
                         if n not in prev_names] or None,
            "names_out": [n for n in prev_names
                          if n not in now_names] or None,
        } if prev else None,
        "note": "checklist marks legs >= 0.50; blockers are the live "
                "veto stack; deltas vs previous snapshot",
    }


def _flow_badges(docs, ladder):
    """ETF creation/redemption direction per ladder asset."""
    doc = docs.get("etf_true_flows")
    if not doc:
        return
    def _scan(key, tag):
        for r in (doc.get(key) or [])[:40]:
            yield str(r.get("ticker") or "").upper(), tag
    fl = dict(list(_scan("inflows", "INFLOW"))
              + list(_scan("outflows", "OUTFLOW")))
    for r in ladder:
        t = str(r.get("asset") or "").upper()
        if t in fl:
            r["etf_flow"] = fl[t]


def _stress_and_backtest(docs, money_map):
    sc = docs.get("stress_scenarios")
    rows = dig(sc or {}, "asset_impact.all")
    if not (isinstance(rows, list) and rows):
        rows = _rows_with(sc, ("ticker", "expected_return_pct")) or []
    by = {str(r.get("ticker")).upper(): num(
        r.get("expected_return_pct")) for r in rows}
    ALIAS = {"GLD": ("GLD", "GOLD", "GC", "XAU"),
             "IEF": ("IEF", "UST10", "ZN", "BONDS", "TLT"),
             "SLV": ("SLV", "SILVER", "SI", "XAG"),
             "SPY": ("SPY", "SPX", "ES", "US_LARGE"),
             "IWM": ("IWM", "RTY", "US_SMALL"),
             "BTC": ("BTC", "BTCUSD", "BITCOIN"),
             "ETH": ("ETH", "ETHUSD"),
             "EEM": ("EEM", "EM"), "EFA": ("EFA", "INTL"),
             "HYG": ("HYG", "CREDIT_HY"), "DBC": ("DBC",
                                                  "COMMODITIES"),
             "VNQ": ("VNQ", "REITS"), "CASH": ("CASH", "BIL")}
    def _stress_for(tick, cls):
        for k in (tick, cls) + ALIAS.get(tick, ()):
            v = by.get(str(k).upper())
            if v is not None:
                return v
        return None
    bt = docs.get("signal_backtest") or {}
    # by_verdict is a SUMMARY dict: verdict -> {n, win_rate, avg, ...}
    vstats = {str(k).upper(): num((v or {}).get("win_rate"))
              for k, v in (bt.get("by_verdict") or {}).items()
              if isinstance(v, dict)}

    def _win_for(verdict):
        if not verdict:
            return None
        vu = str(verdict).upper()
        if vu in vstats:
            return vstats[vu]
        tok = vu.split()[0]
        for k, w in vstats.items():
            if k.startswith(tok) or vu.startswith(k.split()[0]):
                return w
        return None
    for r in (globals().get("_LADDER_REF") or []):
        er = _stress_for(str(r.get("asset") or "").upper(),
                         str(r.get("class") or "").upper())
        if er is not None:
            r["stress_er_pct"] = round(er, 1)
    for m in money_map:
        er = by.get(m["ticker"])
        if er is not None:
            m["stress_er_pct"] = round(er, 1)
        wv = _win_for(m.get("setup_verdict"))
        if wv is not None:
            m["verdict_hist_winrate"] = wv
        if m.get("price") is None:  # best-setups has no price; the
            # evidence chips do (momentum/options engines)
            for c in m.get("evidence") or []:
                pv = num(c.get("current_price")
                         or c.get("stock_price") or c.get("price"))
                if pv is not None:
                    m["price"] = pv
                    break


CFTC_ALIAS = {"GLD": ("GOLD", "GC"), "SLV": ("SILVER", "SI "),
              "IEF": ("10-YEAR", "10Y", "UST 10", "ZN"),
              "SPY": ("S&P", "E-MINI S", "ES "),
              "IWM": ("RUSSELL", "RTY"),
              "BTC": ("BITCOIN", "BTC"), "ETH": ("ETHER",),
              "DBC": ("CRUDE", "WTI"), "HYG": (), "EEM": (),
              "EFA": (), "VNQ": (), "CASH": ()}


def attach_positioning(docs, ladder):
    """CFTC net-spec context per ladder class (ops 4297)."""
    doc = docs.get("cftc_deep")
    rows = _rows_with(doc, ("name",)) or []
    rows = [r for r in rows
            if any(k in r for k in ("net_pctile", "percentile",
                                    "pct_rank", "net_pct", "z", "net",
                                    "net_speculator",
                                    "net_commercial"))]
    if not rows:
        return
    def val(r):
        pk = next((k for k in ("net_pctile", "percentile", "pct_rank")
                   if r.get(k) is not None), None)
        return (num(r.get(pk)) if pk else None,
                num(r.get("net_speculator") or r.get("net")
                    or r.get("net_pct") or r.get("z")))
    for lr in ladder:
        keys = (lr["asset"].upper(),) + CFTC_ALIAS.get(
            lr["asset"].upper(), ())
        for r in rows:
            nm = str(next((r[k] for k in NAMEISH if r.get(k)),
                          "")).upper()
            if any(k and k in nm for k in keys):
                pct_, net_ = val(r)
                if pct_ is not None or net_ is not None:
                    lr["cftc"] = {"pctile": pct_, "net": net_,
                                  "market": nm[:24]}
                break


def attach_rotation(docs, ladder):
    doc = docs.get("rotation_dash") or {}
    rows = None
    for k in ("assets", "rows", "ranked", "board", "universe",
              "eligible"):
        v = doc.get(k)
        if isinstance(v, list) and v and isinstance(v[0], dict) \
                and (v[0].get("ticker") or v[0].get("label")):
            rows = v
            break
    if rows is None:  # exhaustive depth-1: any list of ranked rows
        for v in doc.values():
            if isinstance(v, list) and v and isinstance(v[0], dict) \
                    and v[0].get("ticker") and (
                        v[0].get("rank") is not None
                        or v[0].get("quadrant")
                        or dig(v[0], "rrg.quadrant")):
                rows = v
                break
    rows = rows or _rows_with(doc, ("name",)) or []
    rows = [r for r in rows if isinstance(r, dict)
            and (r.get("rank") is not None or r.get("quadrant")
                 or dig(r, "rrg.quadrant"))]
    if not rows:
        return
    for lr in ladder:
        t = lr["asset"].upper()
        for r in rows:
            nm = str(next((r[k] for k in NAMEISH if r.get(k)),
                          "")).upper()
            if nm == t or t in nm.split("/"):
                lr["rrg"] = {"rank": r.get("rank"),
                             "quadrant": r.get("quadrant")
                             or dig(r, "rrg.quadrant")
                             or r.get("phase") or r.get("state")}
                break


def risk_extras(docs, panel):
    tr = docs.get("tail_risk")
    if tr:
        panel["tail_risk"] = {
            "score": num(dig(tr, "score", "tail_score", "composite",
                             "prob_tail", "tail_prob",
                             "percentile")),
            "level": dig(tr, "level", "band", "status", "regime",
                         "verdict"),
        }
    tn = docs.get("treasury_noise")
    if tn:
        panel["treasury"] = {
            "score": num(dig(tn, "score", "stress", "noise",
                             "composite.score")),
            "level": dig(tn, "level", "band", "status", "regime"),
        }
    rh = docs.get("treasury_rehypo")
    if rh:
        panel["rehypo"] = {
            "composite": num(dig(rh, "composite")),
            "band": dig(rh, "band"),
            "legs": {k: (v or {}).get("z")
                     for k, v in (rh.get("legs") or {}).items()},
            "missing": rh.get("legs_missing")}
    ad = docs.get("alpha_decay")
    rows = _rows_with(ad, ("signal",)) or _rows_with(ad,
                                                    ("name",)) or []
    if rows:
        bad = [str(next((r[k] for k in ("signal",) + NAMEISH
                         if r.get(k)), "?"))[:34]
               for r in rows
               if str(r.get("status", "")).upper().startswith(
                   ("DECAY", "DEAD", "BROKEN"))
               or r.get("alert") in (True, "True")]
        panel["signal_health"] = {"n_checked": len(rows),
                                  "decayed": bad[:8] or None}


def mm_sector_boom(docs, money_map):
    doc = docs.get("industry_boom")
    rows = (dig(doc or {}, "league") or
            _rows_with(doc, ("name",)) or [])
    rows = [r for r in rows if isinstance(r, dict)
            and (r.get("boom_score") is not None
                 or r.get("score") is not None)]
    if not rows:
        return
    bm = {}
    sec_acc = {}
    for r in rows:
        sc_ = num(r.get("boom_score", r.get("score")))
        if sc_ is None:
            continue
        nm = str(next((r[k] for k in NAMEISH if r.get(k)),
                      "")).upper()
        if nm:
            bm[nm] = sc_
        se = str(r.get("sector") or "").upper()
        if se:
            sec_acc.setdefault(se, []).append(sc_)
    for se, vs in sec_acc.items():
        bm.setdefault(se, round(sum(vs) / len(vs), 1))
    for m in money_map:
        sec = m.get("sector")
        if not sec:
            for c in m.get("evidence") or []:
                if c.get("sector"):
                    sec = c["sector"]
                    break
        if not sec:
            continue
        su = str(sec).upper()
        import re as _re
        hit = None
        if su in bm:
            hit = (su, bm[su])
        else:
            for k, v in bm.items():
                if v is None:
                    continue
                if _re.search(r"\b%s\b" % _re.escape(su), k) or \
                        _re.search(r"\b%s\b" % _re.escape(k), su):
                    hit = (k, v)
                    break
        if hit:
            m["sector_boom"] = {"sector": str(sec)[:22],
                                "industry": hit[0][:26],
                                "score": round(hit[1], 1)}


def build_ladder(docs, regime, risk):
    CANARY_VETO = bool((_canary_block(docs.get("canary_warroom"))
                        or {}).get("veto_active"))
    compass = docs.get("asset_compass") or {}
    rows = dig(compass, "assets", "rows") or []
    if isinstance(rows, dict):
        rows = [dict(v, name=k) for k, v in rows.items()
                if isinstance(v, dict)]
    ladder, seen = [], set()
    for row in rows:
        name = dig(row, "name", "asset", "ticker") or "?"
        cls = row.get("class") if row.get("class") in CLASSES else \
            classify_asset(row.get("class")) or classify_asset(name)
        if not cls or cls in seen:
            continue
        seen.add(cls)
        d, d_basis, d_val = leg_discount(row)
        a, a_ratio = leg_asymmetry(row)
        st, st_val = leg_strategic(docs.get("forward_returns"), cls, name)
        pl, pl_dir = leg_plumbing(docs.get("liquidity"), cls)
        cy, cy_det = leg_cycle(docs.get("crypto_cycle"), cls)
        legs = {"discount": d, "asymmetry": a, "strategic": st,
                "regime": PLAYBOOK.get(regime, PLAYBOOK["NEUTRAL"])
                .get(cls, 0.5),
                "plumbing": pl, "cycle": cy}
        score, used = score_legs(legs)
        ladder.append({
            "class": cls, "asset": name, "score": score,
            "verdict": verdict_for(score, legs, risk, canary_veto=CANARY_VETO),
            "legs": {k: (round(v, 3) if isinstance(v, float) else v)
                     for k, v in legs.items()},
            "legs_used": used,
            "audit": {
                "discount": {"basis": d_basis, "pct_vs_trend": d_val},
                "asymmetry_ratio": a_ratio,
                "strategic": st_val, "liquidity": pl_dir,
                "cycle": cy_det,
                "dd_now_pct": num((row.get("asym") or {}).get("dd_now_pct"))
                if isinstance(row.get("asym"), dict) else None,
                "asym_status": (row.get("asym") or {}).get("status")
                if isinstance(row.get("asym"), dict) else None,
                "compass": {k: row.get(k) for k in
                            ("price", "er_1y_pct", "excess_vs_cash_pp")
                            if k in row},
            },
        })
    cc = docs.get("crypto_cycle")
    if cc:  # compass carries no crypto -- build rows from the real
        # on-chain artifact. MVRV = price/realized-price, a legitimate
        # discount-vs-fair analog (below 1.0 = below aggregate cost basis).
        for cls in ("BTC", "ETH"):
            if cls in seen:
                continue
            cy, cy_det = leg_cycle(cc, cls)
            if cy is None:
                continue
            seen.add(cls)
            mvrv = (cy_det or {}).get("mvrv")
            disc = clamp(0.5 + (1.0 - mvrv) * 0.8) if mvrv else None
            pl, pl_dir = leg_plumbing(docs.get("liquidity"), cls)
            st, st_val = leg_strategic(docs.get("forward_returns"),
                                       cls, cls)
            legs = {"discount": disc, "asymmetry": None,
                    "strategic": st,
                    "regime": PLAYBOOK.get(regime,
                                           PLAYBOOK["NEUTRAL"]).get(cls, .5),
                    "plumbing": pl, "cycle": cy}
            score, used = score_legs(legs)
            ladder.append({
                "class": cls, "asset": "%s (on-chain)" % cls,
                "score": score,
                "verdict": verdict_for(score, legs, risk, canary_veto=CANARY_VETO),
                "legs": {k: (round(v, 3) if isinstance(v, float) else v)
                         for k, v in legs.items()},
                "legs_used": used,
                "audit": {"strategic": st_val,
                          "discount": {"basis": "mvrv_vs_realized",
                                       "pct_vs_trend":
                                       round((mvrv - 1) * 100, 1)
                                       if mvrv else None},
                          "cycle": cy_det, "liquidity": pl_dir,
                          "source": "crypto-cycle-risk (compass has no "
                                    "crypto rows)"},
            })
    ladder.sort(key=lambda r: (r["score"] is not None, r["score"] or 0),
                reverse=True)
    return ladder


# ── L4 money map ────────────────────────────────────────────────────────
QUAD_BONUS = {"STEALTH_ACCUMULATION": 1.0, "CAPITULATION": 0.85,
              "TREND_CONFIRMED": 0.55, "DISTRIBUTION_RALLY": 0.10}


def _nav(doc, path):
    """Navigate a census path like '$.congress.top_buys' or
    '$.entries[].flagged_scores'; [] flattens lists."""
    cur = [doc]
    for seg in path.split(".")[1:]:
        nxt = []
        flat = seg.endswith("[]")
        seg = seg[:-2] if flat else seg
        for c in cur:
            v = c.get(seg) if isinstance(c, dict) else None
            if v is None:
                continue
            if flat and isinstance(v, list):
                nxt.extend(v)
            else:
                nxt.append(v)
        cur = nxt
    return cur


def _chip_fields(entry, fields):
    keep = {}
    for f in fields:
        if f in ("ticker", "symbol", "Ticker", "name") or f not in entry:
            continue
        v = entry[f]
        if isinstance(v, (dict, list)):
            continue
        keep[f] = round(v, 3) if isinstance(v, float) else str(v)[:26]
        if len(keep) >= 3:
            break
    return keep


def build_evidence(census, tickers):
    """ops 4278: consult EVERY ticker-keyed artifact the fleet produces
    (the 4277 census) for each candidate name. Data-driven -- new
    engines join automatically when the census re-runs. Fresh only."""
    srcs = (census or {}).get("per_ticker_sources") or []
    ev = {t: [] for t in tickers}
    used, skipped = set(), 0
    for meta in srcs:
        key = meta.get("key")
        if not key or key == "data/best-setups.json":
            continue
        try:
            if LOCAL_DIR:
                import os as _o
                fp = _o.path.join(LOCAL_DIR, key.split("/")[-1])
                if not _o.path.exists(fp):
                    skipped += 1
                    continue
                doc = json.load(open(fp))
            else:
                o = s3.get_object(Bucket=BUCKET, Key=key)
                age_h = (datetime.now(timezone.utc)
                         - o["LastModified"]).total_seconds() / 3600
                if age_h > 72:
                    skipped += 1
                    continue
                doc = json.loads(o["Body"].read())
        except Exception:
            skipped += 1
            continue
        short = key.replace("data/", "").replace(".json", "")
        hit = False
        for node in _nav(doc, meta.get("path") or "$"):
            if meta.get("mode") == "dict" and isinstance(node, dict):
                for t in tickers:
                    e = node.get(t)
                    if isinstance(e, dict):
                        ev[t].append({"src": short, **_chip_fields(
                            e, meta.get("fields") or [])})
                        hit = True
            else:
                rows = node if isinstance(node, list) else [node]
                for row in rows:
                    if not isinstance(row, dict):
                        continue
                    rt = str(row.get("ticker") or row.get("symbol")
                             or row.get("Ticker") or "").upper()
                    if rt in ev:
                        ev[rt].append({"src": short, **_chip_fields(
                            row, meta.get("fields") or [])})
                        hit = True
        if hit:
            used.add(short)
    for t in ev:
        seen, uniq = set(), []
        for c in ev[t]:
            if c["src"] in seen:
                continue
            seen.add(c["src"])
            uniq.append(c)
        ev[t] = uniq[:8]
    return ev, {"consulted": len(srcs), "hit_sources": len(used),
                "skipped_stale_or_err": skipped}


def build_money_map(docs, ladder, risk, top_n=12):
    bs = docs.get("best_setups") or {}
    setups = deep_find_setups(bs) or []
    if not setups:
        return [], "best-setups unreadable -- money map ABSTAINS " \
                   "(names never invented)"
    class_score = {r["class"]: (r["score"] or 0.5) for r in ladder}
    size_mult = risk.get("sizing_multiplier")
    out = []
    for srow in setups[:60]:
        tk = dig(srow, "ticker", "symbol")
        if not tk:
            continue
        conv = num(srow.get("conviction"))
        conv_n = clamp((conv or 50) / 100.0)
        quad = srow.get("industry_flow_quadrant")
        quad_n = QUAD_BONUS.get(quad, 0.5)
        etf = str(dig(srow, "industry_etf", "rotation_etf") or "").upper()
        # sector/ETF-aware class gate: miners gate on GOLD, energy on
        # ENERGY, etc.; generic equities gate on US_LARGE
        ETF_CLASS = {"GDX": "GOLD", "GDXJ": "GOLD", "SIL": "SILVER",
                     "XLE": "ENERGY", "XOP": "ENERGY", "OIH": "ENERGY",
                     "XME": "COMMODITIES", "URA": "COMMODITIES",
                     "IYR": "REITS", "VNQ": "REITS", "HYG": "CREDIT_HY"}
        cls = ETF_CLASS.get(etf) \
            or classify_asset(dig(srow, "sector", "industry_tag",
                                  "class") or "") \
            or "US_LARGE"
        gate = clamp(class_score.get(cls, 0.5))
        sq = srow.get("squeeze_fuel")
        sm = dig(srow, "khalid_note.stance", "smart_money")
        flow_n = clamp(0.5 + (0.25 if sq else 0)
                       + (0.25 if str(sm).upper() in
                          ("BULL", "BULLISH", "LONG", "ACCUMULATE")
                          else 0))
        fit = round(MM_W["conviction"] * conv_n + MM_W["quadrant"] * quad_n
                    + MM_W["class_gate"] * gate + MM_W["flow"] * flow_n, 3)
        out.append({
            "ticker": tk, "name": srow.get("name"),
            "class": cls, "khalid_fit": fit,
            "size_hint_x": round(size_mult, 2) if size_mult is not None else None,
            "sizing_eligible": False, "sizing_reason": risk.get("note"),
            "conviction": conv, "flow_quadrant": quad,
            "squeeze_fuel": bool(sq),
            "earnings_in_days": srow.get("earnings_in_days"),
            "setup_verdict": srow.get("verdict"),
            "why": (str(srow.get("why"))[:220]
                    if srow.get("why") else None),
            "price": num(srow.get("price")
                         or srow.get("current_price")),
            "red_flags": len(srow.get("red_flags") or []) or None,
            "panel_mult": srow.get("khalid_panel_multiplier"),
            "why": (srow.get("why") or "")[:300] or None,
            "legs": {"conviction": round(conv_n, 3),
                     "quadrant": quad_n, "class_gate": round(gate, 3),
                     "flow": round(flow_n, 3)},
        })
    # hydrate from the RICH top_setups list explicitly (deep_find may
    # have selected a slimmer list without why/verdict/price)
    bs_doc = docs.get("best_setups") or {}
    rich = dig(bs_doc, "top_setups") or []
    if not (isinstance(rich, list) and rich
            and isinstance(rich[0], dict) and "why" in rich[0]):
        def _find_rich(d, depth=0):
            if depth > 3:
                return None
            if isinstance(d, list) and d and isinstance(d[0], dict)                     and "why" in d[0] and "ticker" in d[0]:
                return d
            if isinstance(d, dict):
                for v in d.values():
                    rr = _find_rich(v, depth + 1)
                    if rr:
                        return rr
            return None
        rich = _find_rich(bs_doc) or []
    idx = {}
    for s_ in list(rich) + list(setups):
        t_ = str(s_.get("ticker") or "").upper()
        if t_ and t_ not in idx:
            idx[t_] = s_
    for m_ in out:
        s_ = idx.get(m_["ticker"]) or {}
        if not m_.get("why") and s_.get("why"):
            m_["why"] = str(s_["why"])[:220]
        if m_.get("price") is None:
            m_["price"] = num(s_.get("price")
                              or s_.get("current_price"))
        if not m_.get("setup_verdict"):
            m_["setup_verdict"] = s_.get("verdict") or s_.get("rating")
        if m_.get("earnings_in_days") is None:
            m_["earnings_in_days"] = s_.get("earnings_in_days")
    ev_map, ev_stats = build_evidence(docs.get("sources_census"),
                                      [r["ticker"] for r in out[:40]])
    W_EV = float(os.environ.get("MM_W_EVIDENCE", "0.15"))
    for r in out:
        chips = ev_map.get(r["ticker"]) or []
        r["evidence"] = chips
        r["n_corroborating"] = len(chips)
        r["khalid_fit"] = round(clamp(
            r["khalid_fit"] * (1 - W_EV)
            + W_EV * clamp(len(chips) / 6.0)), 3)
    globals()["_EV_STATS"] = ev_stats
    out.sort(key=lambda r: r["khalid_fit"], reverse=True)
    return out[:top_n], None


# ── handler ─────────────────────────────────────────────────────────────
def lambda_handler(event=None, context=None):
    t0 = time.time()
    docs, health = {}, {}
    for name, spec in SOURCES.items():
        doc, meta = read_source(name, spec)
        docs[name] = doc
        health[name] = meta

    reg = regime_consensus(docs)
    regime = reg["regime"]
    risk = risk_layer(docs.get("risk_gate"))
    ladder = build_ladder(docs, regime, risk)
    money_map, mm_note = build_money_map(docs, ladder, risk)

    ok_n = sum(1 for m in health.values() if m["status"] == "ok")
    top = ladder[0] if ladder else None
    out = {
        "version": VERSION, "ops": OPS,
        "generated_at": _now().isoformat(),
        "doctrine": ("Research aggregation only. Existing heuristic rankings are not "
                     "validated return forecasts or independent confirmations. "
                     "No position size is authorized; abstention does not order liquidation."),
        "regime": reg,
        "risk_gate": risk,
        "khalid_index": _khalid_index_block(docs.get("ka_metrics")),
        "canary_barometer": _canary_block(docs.get("canary_warroom")),
        "fleet_coverage": _coverage_block(docs.get("sources_census")),
        "evidence_stats": globals().get("_EV_STATS"),
        "macro_board": (globals().__setitem__(
            "_MB", build_macro_board(docs)) or globals()["_MB"]),
        "boom_stage": (globals().get("_MB") or {}).get("boom_stage"),
        "risk_panel": build_risk_panel(
            docs, risk, _canary_block(docs.get("canary_warroom"))),
        "best_asset_class": ({"class": top["class"],
                              "verdict": top["verdict"],
                              "score": top["score"]} if top else None),
        "asset_ladder": ladder,
        "money_map": money_map,
        "money_map_note": mm_note,
        "decision": None,  # filled below with history context
        "weights": {"ladder": W, "money_map": MM_W},
        "data_health": {"sources_ok": ok_n,
                        "sources_total": len(SOURCES),
                        "detail": health},
        "elapsed_s": round(time.time() - t0, 2),
    }

    if not LOCAL_DIR:
        s3.put_object(Bucket=BUCKET, Key=OUT_KEY,
                      Body=json.dumps(out, default=str).encode(),
                      ContentType="application/json",
                      CacheControl="max-age=300")
        try:  # rolling history (regime + winners), capped
            try:
                hist = json.loads(s3.get_object(
                    Bucket=BUCKET, Key=HIST_KEY)["Body"].read())
            except Exception:
                hist = {"rows": []}
            out["decision"] = build_decision(
                ladder, risk, out.get("canary_barometer"),
                hist.get("rows") or [], money_map)
            globals()["_LADDER_REF"] = ladder
            _flow_badges(docs, ladder)
            attach_positioning(docs, ladder)
            rev = docs.get("trend_reversal") or {}
            rv = {str(r0.get("ticker")).upper(): r0
                  for r0 in rev.get("rows") or []
                  if isinstance(r0, dict)}
            for lr in ladder:
                r0 = rv.get(str(lr.get("asset")).upper())
                if r0 and (r0.get("reversal_score") or 0) >= 25:
                    lr["reversal"] = {
                        "score": r0["reversal_score"],
                        "direction": r0.get("direction"),
                        "top": (r0.get("signals") or [{}])[0]
                        .get("signal")}
            for m in money_map:
                r0 = rv.get(m["ticker"])
                if r0 and (r0.get("reversal_score") or 0) >= 25:
                    m["reversal"] = {
                        "score": r0["reversal_score"],
                        "direction": r0.get("direction")}
            attach_rotation(docs, ladder)
            risk_extras(docs, out.get("risk_panel") or {})
            mm_sector_boom(docs, money_map)
            _stress_and_backtest(docs, money_map)
            out["asset_ladder"] = ladder
            out["money_map"] = money_map
            hist["rows"] = (hist.get("rows") or [])[-179:] + [{
                "t": out["generated_at"], "regime": regime,
                "top_class": top["class"] if top else None,
                "top_names": [m["ticker"] for m in money_map[:8]],
                "sizing_x": risk.get("sizing_multiplier"),
                # v2.1: per-class scores so the page can draw real
                # sparklines as days accumulate
                "scores": {r["class"]: r["score"] for r in ladder
                           if r.get("score") is not None},
                "barometer": (out.get("canary_barometer") or {}
                              ).get("score"),
            }]
            s3.put_object(Bucket=BUCKET, Key=HIST_KEY,
                          Body=json.dumps(hist).encode(),
                          ContentType="application/json")
        except Exception as e:
            print("[quantum-desk] history append failed: %s" % e)
        try:  # re-put with decision/flow/stress enrichments included
            s3.put_object(Bucket=BUCKET, Key=OUT_KEY,
                          Body=json.dumps(out, default=str).encode(),
                          ContentType="application/json",
                          CacheControl="max-age=300")
        except Exception as e:
            print("[quantum-desk] enriched re-put failed: %s" % e)

    print("[quantum-desk] regime=%s sources=%d/%d ladder=%d map=%d "
          "top=%s %.1fs" % (regime, ok_n, len(SOURCES), len(ladder),
                            len(money_map),
                            top["class"] if top else "-",
                            out["elapsed_s"]))
    return {"ok": True, "regime": regime, "sources_ok": ok_n,
            "ladder": len(ladder), "money_map": len(money_map),
            "best_class": top["class"] if top else None}


if __name__ == "__main__":
    print(json.dumps(lambda_handler(), indent=2))

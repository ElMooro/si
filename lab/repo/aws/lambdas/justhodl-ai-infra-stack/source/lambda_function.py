"""
justhodl-ai-infra-stack — OWN THE WHOLE STACK
=============================================
Thesis: don't bet on which AI model/app wins — own the INFRASTRUCTURE every
winner must buy. This engine maps the full AI build-out stack, layer by layer,
and ranks the names in each — ACROSS ALL CAPS with a small-cap tilt (smaller =
more upside) — by momentum + accumulation flow + bottleneck + revenue inflection.

STACK LAYERS (ordered, primary assignment by this order):
  silicon -> equipment -> memory -> foundry -> networking -> optical ->
  power_grid -> cooling -> datacenter_buildout -> datacenter_reits

Each layer = curated canonical SEEDS (always shown, so the whole stack is mapped
even where quiet) PLUS universe names in the layer's industries that are
SIGNAL-BACKED (flow signal or strong momentum) — this surfaces the micro/nano
enablers that hardcoded lists miss.

OVERLAYS (existing fresh S3 outputs + FMP):
  universe (cap/industry) · FMP /stable price-change (1M/3M) + profile (mktCap)
  options-flow · stealth-accumulation · short-pressure · microcap-float-squeeze
  finra-short · volatility-squeeze · pre-pump-signals · revenue-acceleration
  bottleneck-boom (AI-infra supply-bottleneck flag, if available)

OUTPUT data/ai-infra-stack.json   SCHEDULE daily 13:45 UTC. Real data, research only.
"""

try:  # no stock or fund goes out as a buy while Copp says no (Khalid, 2027-01-02; aws/shared/copp_gate_docs.py)
    import copp_gate_docs
    copp_gate_docs.install()
except ImportError:
    pass
try:  # bank-first FMP (aws/shared/fmp_bankfirst): /stable answered from the warehouse banks when fresh, else live
    from fmp_bankfirst import install as _fmp_bankfirst_install
    _fmp_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass
import json
import time
import urllib.request
import urllib.parse
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed

import boto3
from managed_secret import managed_secret  # audit 2026-09-08 INST-06: no literal credentials

try:
    import taiwan_read          # aws/shared, bundled beside this file: the one reader of the Taiwan monthly-sales reading
except Exception:  # noqa: BLE001 - the stack never waits for it
    taiwan_read = None

VERSION = "1.1.0"
S3_BUCKET = "justhodl-dashboard-live"
OUT_KEY = "data/ai-infra-stack.json"
FMP = managed_secret(('FMP', 'FMP_KEY', 'FMP_API_KEY'), ("/justhodl/fmp/api-key",))
s3 = boto3.client("s3", region_name="us-east-1")

CAP_BOOST = {"nano": 30, "micro": 25, "small": 18, "mid": 8, "large": 3, "mega": 0}
SMALL_BUCKETS = {"nano", "micro", "small"}

# ordered layers: (key, label, description, seed_tickers, industry_keywords)
LAYERS = [
    ("silicon", "Silicon / Compute", "GPUs, accelerators, custom ASICs, analog/RF — the brains.",
     ["NVDA", "AMD", "AVGO", "MRVL", "QCOM", "ARM", "INTC", "TXN", "ADI", "ON", "MCHP",
      "MPWR", "LSCC", "SITM", "AMBA", "NVTS", "CRUS", "ALGM", "POWI", "SLAB", "RMBS",
      "SMTC", "SWKS", "QRVO", "AOSL", "HIMX", "NVEC", "INDI", "GSIT", "MX"],
     ["Semiconductors"]),
    ("equipment", "Semi Equipment / WFE", "Litho, etch, deposition, metrology, test, subsystems — the toolmakers.",
     ["AMAT", "LRCX", "KLAC", "ASML", "TER", "ENTG", "MKSI", "ONTO", "ACLS", "UCTT",
      "ACMR", "COHU", "FORM", "KLIC", "AEIS", "NVMI", "CAMT", "ICHR", "PLAB", "VECO",
      "AMKR", "AEHR", "ASYS", "CCMP", "KOPN"],
     ["Semiconductor Equipment & Materials"]),
    ("memory", "Memory / HBM", "DRAM, NAND, HBM, controllers — the AI memory wall.",
     ["MU", "SNDK", "WDC", "STX", "SIMO", "NTAP", "PSTG"], []),
    ("foundry", "Foundry / Fab", "Wafer fabrication capacity.",
     ["TSM", "GFS", "UMC"], []),
    ("networking", "Networking / Interconnect", "Switches, NICs, fabric — moving the bits in the datacenter.",
     ["ANET", "CSCO", "JNPR", "EXTR", "COMM", "CALX", "DGII", "NTGR"],
     ["Communication Equipment"]),
    ("optical", "Optical / Photonics", "Transceivers, lasers, optical components — the photonics layer.",
     ["COHR", "LITE", "FN", "AAOI", "POET", "MTSI", "CIEN", "INFN", "OCC", "EMKR", "LASR"], []),
    ("power_grid", "Power / Grid", "Generation, electrical gear, grid, nuclear/SMR — the energy bottleneck.",
     ["VST", "CEG", "NRG", "GEV", "ETN", "POWL", "HUBB", "NVT", "GNRC", "BE", "PLUG",
      "AES", "TLN", "SMR", "OKLO", "LEU", "CCJ", "EOSE", "FLNC", "AGX", "BWXT"],
     ["Utilities - Independent Power Producers", "Electrical Equipment & Parts"]),
    ("cooling", "Cooling / Thermal", "Liquid cooling, thermal management, datacenter HVAC.",
     ["VRT", "SMCI", "MOD", "AAON", "CARR", "JCI", "KULR"], []),
    ("datacenter_buildout", "Datacenter Build-out", "Electrical/mechanical EPC building the datacenters.",
     ["PWR", "MYRG", "PRIM", "EME", "STRL", "IESC", "FIX", "APG", "ROAD"],
     ["Engineering & Construction"]),
    ("neocloud", "Neoclouds / GPU Cloud", "GPU-as-a-service clouds renting out AI compute — the new compute landlords.",
     ["CRWV", "NBIS"], []),
    ("miners_to_ai", "Miners → AI Datacenters", "Bitcoin miners repurposing power + sites into AI/HPC datacenters — the crossover re-rate Aschenbrenner rode.",
     ["IREN", "CORZ", "RIOT", "CLSK", "HUT", "BTDR", "CIFR", "WULF", "BTBT", "APLD"], []),
    ("datacenter_reits", "Datacenter REITs", "Colocation / hyperscale real estate.",
     ["EQIX", "DLR", "IRM"], ["REIT - Specialty"]),
]



# Which groups of Taiwan's hardware chain read on which layer of the stack (2026-12-07). Taiwan-listed companies file their
# revenue every month, by the 10th of the next one: the layer's fundamentals weeks before a US quarter is reported.
TAIWAN_ROLES = {
    "silicon": (["Chip design"], "the same business: Taiwan's chip designers"),
    "equipment": (["Chip equipment and test"], "the same business: Taiwan's chip equipment and test makers"),
    "memory": (["Memory"], "the same business: Taiwan's memory makers"),
    "foundry": (["Foundry", "Packaging and test"], "the same business: Taiwan's foundries and their packaging and test houses"),
    "networking": (["Networking and connectors"], "the same business: Taiwan's switch and connector makers"),
    "cooling": (["Power and cooling"], "the same business: Taiwan's power-supply and cooling makers"),
    "datacenter_buildout": (["Server makers", "Server mechanics"], "what goes into the datacenters: the servers and racks Taiwan's makers ship"),
}


def taiwan_layer(stack, names, client=None):
    """Taiwan's monthly company sales beside the stack (context: no composite uses it). Each layer with a matching group
    gains `taiwan_sales`; a name that is itself a Taiwan filer with a US listing (TSM, UMC, ASX) gains its own month in
    `taiwan_monthly_sales`. Returns the document's `taiwan_chain` block."""
    if taiwan_read is None:
        return {"ok": False, "why": "the reader is not in this build"}
    try:
        book = taiwan_read.load(client or s3, S3_BUCKET)
        block = taiwan_read.brief(book)
        if not block.get("ok"):
            return block
        for layer in stack:
            roles, relation = TAIWAN_ROLES.get(layer.get("layer"), (None, None))
            reading = taiwan_read.roles(book, roles) if roles else None
            if reading:
                layer["taiwan_sales"] = dict(reading, relation=relation)
        filers = taiwan_read.us_listed(book)
        for row in names:
            own = filers.get(row.get("symbol"))
            if own:
                row["taiwan_monthly_sales"] = {k: own.get(k) for k in ("month", "revenue_twd_bn", "yoy", "mom", "yoy_3m", "quickening", "record")}
        block["headline"] = taiwan_read.headline(book)
        block["layers_with_a_reading"] = [layer["layer"] for layer in stack if "taiwan_sales" in layer]
        block["use"] = "context beside each layer and each Taiwan filer: composites, heat and picks do not use it"
        return block
    except Exception as e:  # noqa: BLE001 - the stack publishes without the reading and says so
        return {"ok": False, "why": "the Taiwan reading was left out: %s" % type(e).__name__}


def _volatility_research_abstention():
    """OHLCV transforms and legacy tiers cannot grant investment authority."""
    return {"source": "data/volatility-squeeze.json", "status": "research_only_abstain",
            "basis": "price-compression-abstention.v1", "investment_votes": 0,
            "calls_eligible": False, "forecast_qualified": False, "sizing_eligible": False,
            "execution_eligible": False, "independent_evidence_eligible": False, "call": None,
            "reason": "Related price/volume descriptions are one evidence root; no validated direction, breakout probability or returns."}


def _read(key):
    if key == "data/volatility-squeeze.json":
        return _volatility_research_abstention()
    try:
        return json.loads(s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read())
    except Exception as e:
        print(f"[read] {key}: {e}")
        return None


def _num(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def _fmp(path):
    url = f"https://financialmodelingprep.com/stable/{path}{'&' if '?' in path else '?'}apikey={FMP}"
    try:
        raw = urllib.request.urlopen(
            urllib.request.Request(url, headers={"User-Agent": "jh-aiis"}), timeout=12).read()
        return json.loads(raw)
    except Exception:
        return None


def fmp_changes(symbol):
    d = _fmp(f"stock-price-change?symbol={urllib.parse.quote(symbol)}")
    if isinstance(d, list) and d:
        d = d[0]
    if isinstance(d, dict):
        return _num(d.get("1M")), _num(d.get("3M"))
    return None, None


def fmp_mktcap(symbol):
    d = _fmp(f"profile?symbol={urllib.parse.quote(symbol)}")
    if isinstance(d, list) and d:
        d = d[0]
    if isinstance(d, dict):
        return _num(d.get("marketCap"))
    return None


def bucket_from_mc(mc):
    if not mc:
        return ""
    if mc < 5e7:
        return "nano"
    if mc < 3e8:
        return "micro"
    if mc < 2e9:
        return "small"
    if mc < 1e10:
        return "mid"
    if mc < 2e11:
        return "large"
    return "mega"


def build_universe_index(universe):
    idx, by_ind = {}, {}
    for s in (universe or {}).get("stocks", []):
        sym = s.get("symbol")
        if not sym:
            continue
        idx[sym] = {"name": s.get("name"), "industry": s.get("industry") or "",
                    "market_cap": s.get("market_cap"), "cap_bucket": s.get("cap_bucket") or ""}
        if idx[sym]["industry"]:
            by_ind.setdefault(idx[sym]["industry"], []).append(sym)
    return idx, by_ind


def build_flow_index():
    flows = {}

    def add(sym, t, extra=None):
        if sym:
            flows.setdefault(sym, []).append(t)

    def qual(doc, t, key="all_qualifying"):
        for q in (doc or {}).get(key, []) or []:
            if isinstance(q, dict):
                add(q.get("symbol"), t)

    qual(_read("data/options-flow-scanner.json"), "OPTIONS_UOA")
    st = _read("data/stealth-accumulation.json")
    for r in (st or {}).get("top_smart_money_only", []) or []:
        if (r.get("n_funds_buying") or 0) > 0 or (r.get("score") or 0) >= 70:
            add(r.get("ticker"), "SMART_MONEY_13F")
    for r in (st or {}).get("top_short_covering_only", []) or []:
        add(r.get("ticker"), "SHORT_COVERING")
    for n in (__import__("short_volume_context").decision_view(_read("data/short-pressure.json")) or {}).get("names", []) or []:
        if "cover" in (n.get("state") or "").lower():
            add(n.get("ticker"), "SHORT_COVERING")
    qual(_read("data/microcap-float-squeeze.json"), "FLOAT_SQUEEZE")
    for r in (__import__("short_volume_context").decision_view(_read("data/finra-short.json")) or {}).get("squeeze_candidates", []) or []:
        add(r.get("symbol"), "SHORT_SQUEEZE")
    qual(_read("data/volatility-squeeze.json"), "VOL_COILED_SPRING")
    qual(_read("data/pre-pump-signals.json"), "OBV_ACCUMULATION")
    ra = _read("data/revenue-acceleration.json")
    qual(ra, "REV_ACCELERATION")
    for q in ((ra or {}).get("summary") or {}).get("microcap_picks", []) or []:
        if isinstance(q, dict):
            add(q.get("symbol"), "REV_ACCEL_MICROCAP")
    return flows


def bottleneck_set():
    bb = _read("data/bottleneck-boom.json")
    out = set()
    if not bb:
        return out
    for k in ("all_qualifying", "candidates", "top_candidates"):
        for q in bb.get(k, []) or []:
            if isinstance(q, dict):
                s = q.get("symbol") or q.get("ticker")
                if s:
                    out.add(s)
    summ = bb.get("summary") or {}
    for k in ("top_25_overall", "tier_s", "tier_a"):
        for q in summ.get(k, []) or []:
            if isinstance(q, dict) and (q.get("symbol") or q.get("ticker")):
                out.add(q.get("symbol") or q.get("ticker"))
    return out


def lambda_handler(event, context):
    t0 = time.time()
    universe = _read("data/universe.json")
    uni, by_ind = build_universe_index(universe)
    flows = build_flow_index()
    bottleneck = bottleneck_set()
    rev_set = {q.get("symbol") for q in (_read("data/revenue-acceleration.json") or {}).get("all_qualifying", []) or []
               if isinstance(q, dict)}

    # 1) assemble candidate -> primary layer.
    #    Pass 1: ALL canonical seeds across every layer FIRST — seeds always beat industry
    #    discovery, so memory names (MU, SNDK, WDC) are never vacuumed into silicon by the
    #    shared "Semiconductors" keyword. Pass 2: industry-keyword discovery fills non-seeds.
    primary, layer_of = {}, {}
    for key, label, desc, seeds, kws in LAYERS:
        for s in seeds:
            if s not in layer_of:
                layer_of[s] = key
                primary.setdefault(key, set()).add(s)
    for key, label, desc, seeds, kws in LAYERS:
        for kw in kws:
            for sym in by_ind.get(kw, []):
                if sym not in layer_of:
                    layer_of[sym] = key
                    primary.setdefault(key, set()).add(("disc", sym))

    # flatten symbols to fetch
    syms = set()
    for key, members in primary.items():
        for m in members:
            syms.add(m[1] if isinstance(m, tuple) else m)
    # fetch returns (all) + mktcap (missing from universe)
    sym_list = sorted(syms)
    ret = {}
    with ThreadPoolExecutor(max_workers=20) as ex:
        fut = {ex.submit(fmp_changes, s): s for s in sym_list}
        for f in as_completed(fut):
            ret[fut[f]] = f.result()
    missing_mc = [s for s in sym_list if not uni.get(s, {}).get("market_cap")]
    mc_extra = {}
    with ThreadPoolExecutor(max_workers=20) as ex:
        fut = {ex.submit(fmp_mktcap, s): s for s in missing_mc[:250]}
        for f in as_completed(fut):
            v = f.result()
            if v:
                mc_extra[fut[f]] = v

    def meta_for(sym):
        m = dict(uni.get(sym, {}))
        if not m.get("market_cap") and mc_extra.get(sym):
            m["market_cap"] = mc_extra[sym]
        if not m.get("cap_bucket"):
            m["cap_bucket"] = bucket_from_mc(m.get("market_cap"))
        return m

    stack, all_names = [], []
    for key, label, desc, seeds, kws in LAYERS:
        members = primary.get(key, set())
        rows = []
        for m in members:
            disc = isinstance(m, tuple)
            sym = m[1] if disc else m
            r1, r3 = ret.get(sym, (None, None))
            sig = flows.get(sym, [])
            # discovered names must be signal-backed or strongly trending
            if disc and not sig and not (r1 is not None and r1 > 15):
                continue
            mu = meta_for(sym)
            bkt = mu.get("cap_bucket") or ""
            small = bkt in SMALL_BUCKETS
            cb = CAP_BOOST.get(bkt, 5)
            mom = (r1 or 0) * 0.7 + (r3 or 0) * 0.3
            bn = sym in bottleneck
            rv = sym in rev_set
            comp = round(mom + len(sig) * 9 + (15 if bn else 0) + (12 if rv else 0) + cb, 1)
            rows.append({
                "symbol": sym, "name": mu.get("name"), "layer": key,
                "cap_bucket": bkt, "market_cap": mu.get("market_cap"), "is_small_cap": small,
                "ret_1m_pct": round(r1, 1) if r1 is not None else None,
                "ret_3m_pct": round(r3, 1) if r3 is not None else None,
                "flow_signals": sig, "bottleneck": bn, "rev_accel": rv,
                "source": "discovered" if disc else "seed", "composite": comp,
            })
        rows.sort(key=lambda x: x["composite"], reverse=True)
        moms = [x["ret_1m_pct"] for x in rows if x["ret_1m_pct"] is not None]
        stack.append({
            "layer": key, "label": label, "description": desc, "n_names": len(rows),
            "layer_heat_1m_pct": round(sum(moms) / len(moms), 1) if moms else None,
            "n_small_cap": sum(1 for x in rows if x["is_small_cap"]),
            "names": rows[:20],
        })
        all_names.extend(rows)

    taiwan = taiwan_layer(stack, all_names)

    # cross-stack top picks — small-cap tilted (composite already includes cap boost)
    top = sorted(all_names, key=lambda x: x["composite"], reverse=True)
    top_small = [x for x in top if x["is_small_cap"]][:15]
    hottest = sorted([s for s in stack if s["layer_heat_1m_pct"] is not None],
                     key=lambda s: s["layer_heat_1m_pct"], reverse=True)

    out = {
        "engine": "ai-infra-stack", "version": VERSION,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "thesis": "Own the infrastructure every AI winner must buy — agnostic to which model/app wins.",
        "summary": {
            "n_layers": len(stack), "n_names": len(all_names),
            "n_small_cap": sum(1 for x in all_names if x["is_small_cap"]),
            "hottest_layers": [{"layer": s["label"], "heat_1m_pct": s["layer_heat_1m_pct"]} for s in hottest[:5]],
            "top_picks": top[:20], "top_small_cap_picks": top_small,
        },
        "stack": stack,
        "taiwan_chain": taiwan,
        "methodology": {
            "membership": "curated canonical seeds per layer (always shown) + universe names in layer "
                          "industries that are signal-backed (flow signal or >15% 1M)",
            "cap_tilt": "composite adds cap boost nano+30/micro+25/small+18/mid+8/large+3/mega+0",
            "composite": "0.7*1M + 0.3*3M momentum + 9*n_flow_signals + 15*bottleneck + 12*rev_accel + cap_boost",
            "flow_signals": "options UOA / 13F / short-covering / float-squeeze / short-squeeze / "
                            "vol-coil / OBV-accum / rev-accel (small-cap sources included)",
        },
        "sources": ["universe", "FMP price-change+profile", "options-flow", "stealth-accumulation",
                    "short-pressure", "microcap-float-squeeze", "finra-short", "volatility-squeeze",
                    "pre-pump-signals", "revenue-acceleration", "bottleneck-boom", "taiwan-revenue (monthly company sales, context)"],
        "disclaimer": "Curated taxonomy + live overlays. Real data, research only — not advice.",
        "elapsed_s": round(time.time() - t0, 2),
    }
    s3.put_object(Bucket=S3_BUCKET, Key=OUT_KEY, Body=json.dumps(out).encode(),
                  ContentType="application/json")
    print(f"[ai-infra-stack] layers={len(stack)} names={len(all_names)} "
          f"small={out['summary']['n_small_cap']} {out['elapsed_s']}s")
    return {"statusCode": 200, "body": json.dumps({"ok": True, "n_layers": len(stack),
            "n_names": len(all_names), "n_small_cap": out["summary"]["n_small_cap"]})}

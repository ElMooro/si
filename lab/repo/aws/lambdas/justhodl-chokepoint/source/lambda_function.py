"""
justhodl-chokepoint  ·  v1.0  —  INDUSTRY-CRITICALITY / CHOKEPOINT SCORER
================================================================================
Finds the "make-it-or-break-it" companies — the structural chokepoints their
industry CAN'T route around. Not "good company"; IRREPLACEABLE. TSM (everything
in AI fabbing), ASML (the only EUV maker), the EDA duopoly (CDNS/SNPS), the
ratings/index oligopolies (MCO/SPGI/MSCI), the payment rails (V/MA).

The clean signal — market share / "is there a substitute" — isn't in free data.
So criticality is triangulated from computable proxies, CALIBRATED so textbook
chokepoints (ASML/TSM/NVDA/V/MA/SNPS/CDNS/KLAC, avg 64.9) cleanly separate from
commodity/substitutable names (GT/UAL/DOW/X/GNK/CCL, avg 21.9 — min chokepoint
54.6 > max commodity 34.0, no overlap):

  criticality = 0.30*margin_level + 0.22*margin_STABILITY + 0.20*ROIC
              + 0.13*R&D_intensity + 0.15*supply_chain_centrality

The standout proxy is MARGIN STABILITY: a company that holds an 80% gross margin
through every cycle (V=1.0 std, CDNS=1.4) is, by definition, something customers
can't walk away from. Commodities swing wildly (CCL=56.9 std). Stable pricing
power IS the fingerprint of irreplaceability.

THE EDGE (criticality alone is a quality watchlist the market already prices):
  • HIDDEN chokepoints  — high criticality + low profile (small/mid sole-suppliers
                          nobody watches). Where the engine earns its keep.
  • CHEAP chokepoints   — criticality fused with rerating-radar discount /
                          cyclical-bagger trough: an indispensable company on sale.
  • per-INDUSTRY leader — the single most-critical name in each industry.

Honest scope (v1): supply-chain centrality covers only the curated graph's sectors
(semis/AI); financial/other chokepoints lean on margins+stability. Pool = curated
chokepoint seed + existing engine universes. v2 = broad-universe scan for hidden
small-cap sole-suppliers. Cheap-chokepoint picks logged to the harvester (the
gradeable edge); pure criticality is a quality screen, not a timing signal.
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
import json, time, statistics, urllib.request, csv, io
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed
import boto3
from managed_secret import managed_secret  # audit 2026-09-08 INST-06: no literal credentials

VERSION = "5.1.1"
BUCKET = "justhodl-dashboard-live"
OUT_KEY = "data/chokepoint.json"
FMP = managed_secret(('FMP', 'FMP_KEY', 'FMP_API_KEY'), ("/justhodl/fmp/api-key",))
s3 = boto3.client("s3", "us-east-1")

CHOKE_THRESHOLD = 50.0   # calibrated gap: commodity max 34, chokepoint min 54.6

# curated chokepoint seed — genuine cross-industry "make-it-or-break-it" candidates
CURATED_SEED = [
    # EDA / silicon IP / litho / semicap (upstream of all chips)
    "SNPS","CDNS","ASML","KLAC","LRCX","AMAT","ACLS","ONTO","CAMT","ARM","TSM","NVDA","AVGO","MPWR","ENTG","COHR",
    # ratings / index / exchanges / data oligopolies
    "MCO","SPGI","MSCI","FICO","ICE","CME","NDAQ","CBOE","FDS","VRSK","TRU","MORN",
    # payment rails
    "V","MA","FIS","FI","ADYEY",
    # mission-critical med / life-science tools
    "ISRG","IDXX","RMD","WST","MTD","WAT","TMO","DHR","A","RGEN","TECH","BIO",
    # aerospace aftermarket / specialty industrial monopolies
    "TDG","HEI","ROP","AME","FAST","GGG","NDSN","ITW","DOV",
    # industrial gas / specialty materials oligopolies
    "LIN","APD","SHW","ECL","ALB",
    # software platforms with switching-cost moats
    "ADBE","INTU","NOW","CRM","ORCL","PANW","CRWD","WDAY","ANSS","TYL",
]


def _read(key):
    try: return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
    except Exception: return None

def _gj(url, tries=2):
    for _ in range(tries):
        try:
            with urllib.request.urlopen(url, timeout=22) as r: return json.loads(r.read())
        except Exception: time.sleep(1)
    return None

def usd_multiple(row, field):
    """A price multiple of a scored company, or None where its accounts are not in dollars: market value is in dollars,
    so dividing it by won or Taiwan dollars gave SK Hynix a P/E of 0 and TSMC one of 1, the cheapest of their industry."""
    if (row.get("revenue_currency") or "USD") != "USD":
        return None
    return row.get(field)


def clamp(v, lo=0.0, hi=1.0): return max(lo, min(hi, v))


# chokepoint-prone industries (where structural pricing power / sole-supplier dynamics live).
# substring match, lowercase — a commodity industry (autos, airlines, steel) never qualifies.
CHOKE_INDUSTRIES = [
    "software", "semiconductor", "medical", "diagnostic", "instrument", "scientific",
    "specialty chemical", "specialty industrial", "aerospace", "defense", "electronic",
    "communication equipment", "computer hardware", "information technology", "biotechnology",
    "drug manufacturer", "security & protection", "life sciences", "technology hardware",
    "capital markets", "financial data", "exchange", "consumer electronics", "data",
]

def _gj_bytes(url, tries=2):
    for _ in range(tries):
        try:
            with urllib.request.urlopen(url, timeout=60) as r: return r.read()
        except Exception: time.sleep(1)
    return None

def fetch_bulk_universe():
    """{SYMBOL: profile} for the whole market (Stage-1 of the funnel). FMP cuts the file into parts: part 0 alone left
    Schwab at 22,783% of its industry, because the industry's other large names sit in the later parts."""
    out = {}
    for part in range(8):
        raw = _gj_bytes(f"https://financialmodelingprep.com/stable/profile-bulk?part={part}&apikey={FMP}")
        rows = _profile_rows(raw) if raw else {}
        if not rows:
            break
        out.update(rows)
    return out


def _profile_rows(raw):
    out = {}
    try:
        rdr = csv.DictReader(io.StringIO(raw.decode("utf-8", "replace")))
        for row in rdr:
            sym = (row.get("symbol") or "").upper()
            if not sym or "." in sym or "-" in sym: continue   # skip foreign/preferred share classes
            try: mc = float(row.get("marketCap") or 0)
            except Exception: mc = 0
            out[sym] = {
                "market_cap": mc, "sector": row.get("sector"), "industry": row.get("industry"),
                "name": row.get("companyName"),
                "exchange": row.get("exchangeShortName") or row.get("exchange"),
                "active": str(row.get("isActivelyTrading")).lower() in ("true", "1"),
                "is_etf": str(row.get("isEtf")).lower() in ("true", "1"),
                "is_fund": str(row.get("isFund")).lower() in ("true", "1"),
            }
    except Exception:
        pass
    return out


def evaluate(sym, centrality, rerate_lookup, bulk):
    inc = _gj(f"https://financialmodelingprep.com/stable/income-statement?symbol={sym}&period=annual&limit=10&apikey={FMP}")
    if not isinstance(inc, list) or len(inc) < 4: return None
    gms, oms, rds = [], [], []
    for r in inc:
        rev = r.get("revenue") or 0
        if rev <= 0: continue
        gms.append((r.get("grossProfit") or 0) / rev * 100)
        oms.append((r.get("operatingIncome") or 0) / rev * 100)
        rds.append((r.get("researchAndDevelopmentExpenses") or 0) / rev * 100)
    if len(gms) < 4: return None
    gm_level = statistics.mean(gms); gm_stab = statistics.pstdev(gms)
    om_level = statistics.mean(oms); rd_int = statistics.mean(rds)

    # ROIC (fixed: key-metrics, then ratios fallback)
    roic = None
    km = _gj(f"https://financialmodelingprep.com/stable/key-metrics?symbol={sym}&period=annual&limit=1&apikey={FMP}")
    if isinstance(km, list) and km:
        roic = km[0].get("returnOnInvestedCapital")
    if roic is None:
        rt = _gj(f"https://financialmodelingprep.com/stable/ratios?symbol={sym}&period=annual&limit=1&apikey={FMP}")
        if isinstance(rt, list) and rt:
            roic = rt[0].get("returnOnInvestedCapital") or rt[0].get("returnOnCapitalEmployed") or rt[0].get("returnOnEquity")
    if isinstance(roic, (int, float)):
        roic = roic * 100 if abs(roic) < 3 else roic

    # profile from the bulk universe (no per-name profile call); fallback for names not in bulk
    bp = bulk.get(sym) or {}
    mcap = bp.get("market_cap"); sector = bp.get("sector"); industry = bp.get("industry"); name = bp.get("name")
    if not mcap:
        prof = _gj(f"https://financialmodelingprep.com/stable/profile?symbol={sym}&apikey={FMP}")
        if isinstance(prof, list) and prof:
            mcap = prof[0].get("marketCap"); sector = sector or prof[0].get("sector")
            industry = industry or prof[0].get("industry"); name = name or prof[0].get("companyName")
    cap_bucket = None
    if isinstance(mcap, (int, float)):
        cap_bucket = ("nano" if mcap < 3e8 else "micro" if mcap < 2e9 else "small" if mcap < 1e10 else
                      "mid" if mcap < 5e10 else "large" if mcap < 2e11 else "mega")
    ctr = centrality.get(sym, 0)

    # ---- calibrated criticality ----
    s_gm = clamp(gm_level / 70.0)
    s_stab = clamp(1.0 - gm_stab / 15.0)               # the fingerprint: stable pricing power
    s_roic = clamp((roic or 0) / 30.0) if roic is not None else 0.3
    s_rd = clamp(rd_int / 20.0)
    s_ctr = clamp(ctr / 8.0)
    # ops 3805: the curated supply-chain map names ~185 symbols, so ctr is 0 for
    # ~94% of the ledger. Scoring that as a genuine zero silently docks those
    # companies 15 points on the very dimension "how crucial is this company" is
    # asking about. When centrality is UNAVAILABLE (not merely low), redistribute
    # its weight across the factors we can actually measure.
    _has_ctr = ctr > 0
    if _has_ctr:
        crit = round(100 * (0.30 * s_gm + 0.22 * s_stab + 0.20 * s_roic
                            + 0.13 * s_rd + 0.15 * s_ctr), 1)
    else:
        _sc = 1.0 / 0.85          # renormalise the remaining 85% back to 1.0
        crit = round(100 * _sc * (0.30 * s_gm + 0.22 * s_stab + 0.20 * s_roic
                                  + 0.13 * s_rd), 1)
    crit = min(crit, 100.0)
    is_choke = crit >= CHOKE_THRESHOLD

    # cheap overlay (the actionable edge)
    rr = rerate_lookup.get(sym, {})
    disc = rr.get("discount_to_implied_pct")
    cheap = isinstance(disc, (int, float)) and disc >= 25

    reasons = []
    if gm_level >= 50: reasons.append(f"{gm_level:.0f}% gross margin")
    if gm_stab <= 4: reasons.append(f"ultra-stable margins (\u00b1{gm_stab:.1f}pp \u2014 pricing power through cycles)")
    if ctr >= 3: reasons.append(f"supply-chain hub (centrality {ctr})")
    if rd_int >= 15: reasons.append(f"{rd_int:.0f}% R&D barrier")
    if roic and roic >= 20: reasons.append(f"{roic:.0f}% ROIC")
    if cheap: reasons.append(f"trading {disc:.0f}% below fair (cheap chokepoint)")

    # v4.0 valuation multiples for the industry catch-up calculation
    ev_sales = pe_ratio = None
    try:
        _rev_ttm = None
        _rev_ccy = None
        for _r in inc:
            if (_r.get("revenue") or 0) > 0:
                _rev_ttm = _r["revenue"]
                # ops 3785: filers report in local currency. SKHY files in KRW
                # (97tn) and TSM in TWD (3.85tn); summing those with USD gave one
                # KRW filer 95% of the semiconductor denominator.
                _rev_ccy = (_r.get("reportedCurrency") or "").upper() or None
                break
        # ops 3788: revenue growth. A growth RATE is currency-invariant (same
        # units top and bottom), so unlike revenue_share_pct this is publishable
        # for non-USD filers too — the SKHY/KRW failure cannot recur here.
        _rev_series = [x.get("revenue") for x in inc
                       if isinstance(x.get("revenue"), (int, float)) and x.get("revenue") > 0]
        _g_yoy = _g_cagr = None
        if len(_rev_series) >= 2 and _rev_series[1] > 0:
            _g_yoy = round(100.0 * (_rev_series[0] / _rev_series[1] - 1.0), 1)
        if len(_rev_series) >= 4 and _rev_series[3] > 0:
            try:
                _g_cagr = round(100.0 * ((_rev_series[0] / _rev_series[3]) ** (1.0 / 3.0) - 1.0), 1)
            except Exception:
                _g_cagr = None
        _in_usd = (_rev_ccy or "USD") == "USD"
        if mcap and _rev_ttm and _rev_ttm > 0 and _in_usd:
            ev_sales = round(mcap / _rev_ttm, 3)
        _ni = None
        for _r in inc:
            if _r.get("netIncome") is not None:
                _ni = _r["netIncome"]
                break
        if mcap and _ni and _ni > 0 and _in_usd:
            pe_ratio = round(mcap / _ni, 2)
    except Exception:
        pass

    return {
        "ticker": sym, "name": name, "sector": sector, "industry": industry,
        "criticality": crit, "is_chokepoint": is_choke,
        "cap_bucket": cap_bucket, "market_cap": mcap,
        "gm_level": round(gm_level, 1), "gm_stability": round(gm_stab, 1),
        "om_level": round(om_level, 1), "rd_intensity": round(rd_int, 1),
        "roic": round(roic, 1) if isinstance(roic, (int, float)) else None,
        "centrality": ctr, "centrality_mapped": bool(ctr > 0),
        "discount_to_fair_pct": disc, "cheap_chokepoint": bool(is_choke and cheap),
        "ev_sales": ev_sales, "pe": pe_ratio,
        "revenue_ttm": _rev_ttm, "revenue_currency": _rev_ccy,
        "revenue_growth_yoy": _g_yoy, "revenue_growth_3y_cagr": _g_cagr,
        "hidden_chokepoint": bool(is_choke and cap_bucket in ("nano", "micro", "small", "mid")),
        "reasons": reasons,
    }


def _parse_json_array(txt):
    if not txt: return []
    import re
    t = txt.strip()
    if "```" in t:
        m = re.search(r"```(?:json)?\s*(.*?)```", t, re.S)
        if m: t = m.group(1).strip()
    a, b = t.find("["), t.rfind("]")
    if a >= 0 and b > a:
        try: return json.loads(t[a:b + 1])
        except Exception: pass
    # per-object fallback: one malformed entry shouldn't kill the batch
    out = []
    for m in re.finditer(r"\{[^{}]*\}", t):
        try: out.append(json.loads(m.group(0)))
        except Exception: continue
    return out


def verify_irreplaceability(candidates, max_n=56, budget_s=190):
    """LLM judgment: is each a TRUE chokepoint the industry can't route around, or just a
    high-margin business? Margins alone can't tell ADSK (CAD standard) from DUOL (a high-margin
    app). Cached in S3 (only uncached names judged); fault-tolerant (LLM down -> verdicts skipped).
    Small batches + retry + wall-clock budget so it converges in ONE run, not over several days."""
    cache_key = "data/_cache/chokepoint-irreplaceability.json"
    cache = _read(cache_key) or {}
    todo = [c for c in candidates[:max_n] if c["ticker"] not in cache]
    if not todo:
        return cache
    try:
        from llm_router import complete
    except Exception:
        return cache
    SYS = ("You are a hedge-fund analyst judging STRUCTURAL industry criticality. A CHOKEPOINT is a company "
           "its industry genuinely cannot route around: a sole or dominant provider of something essential where "
           "switching away is impossible or prohibitively costly (ASML = only EUV litho; TSMC = leading-edge "
           "foundry; Visa/Mastercard = payment rails; Autodesk = the CAD/AEC standard with deep lock-in; Cadence/"
           "Synopsys = the EDA duopsony chip designers must use). A company is NOT a chokepoint merely because it "
           "has high margins — most software and single-drug biotech businesses have high margins BY DEFAULT yet "
           "face real substitutes (Duolingo, Dropbox, an ordinary SaaS app, a one-drug biotech). Be strict.")

    def judge_batch(batch):
        lst = "\n".join(f"- {c['ticker']} {c.get('name') or ''} ({c.get('industry') or ''})" for c in batch)
        prompt = ("Classify each company. verdict = CHOKEPOINT (its industry cannot route around it), "
                  "NOT (real substitutes exist / ordinary high-margin business), or UNCERTAIN (you do not know it "
                  "well enough). When in doubt use NOT or UNCERTAIN. Return ONLY a JSON array, no prose:\n"
                  '[{"ticker":"X","verdict":"CHOKEPOINT|NOT|UNCERTAIN","reason":"<=8 words"}]\n\nCompanies:\n' + lst)
        try:
            return _parse_json_array(complete(prompt, tier="reason", max_tokens=1200, system=SYS))
        except Exception as e:
            print("[verify] batch error:", str(e)[:70]); return []

    deadline = time.time() + budget_s
    judged = 0
    for i in range(0, len(todo), 8):
        if time.time() > deadline:
            print("[verify] budget reached; %d names left for next run (cached)" % (len(todo) - i)); break
        batch = todo[i:i + 8]
        arr = judge_batch(batch) or judge_batch(batch)   # one retry on empty
        got = set()
        for o in arr:
            tk = str(o.get("ticker", "")).upper()
            v = str(o.get("verdict", "")).upper()
            if tk and v in ("CHOKEPOINT", "NOT", "UNCERTAIN"):
                cache[tk] = {"verdict": v, "reason": str(o.get("reason", ""))[:60],
                             "judged_at": datetime.now(timezone.utc).isoformat()[:10]}
                got.add(tk); judged += 1
    if judged:
        try:
            s3.put_object(Bucket=BUCKET, Key=cache_key, Body=json.dumps(cache).encode(), ContentType="application/json")
        except Exception: pass
    return cache


def lambda_handler(event, context):
    t0 = time.time(); diag = []

    # centrality from the curated supply-chain graph (out-edges = hub-ness)
    centrality = {}
    g = _read("data/supply-chain-graph.json") or {}
    for e in (g.get("edges") or []):
        sup = e.get("supplier") or e.get("source")
        if sup:
            sup = sup.strip().upper()
            centrality[sup] = centrality.get(sup, 0) + 1
    for n in (g.get("nodes") or []):
        # ops 3799: nodes key the symbol as "ticker" and carry degree /
        # n_suppliers / n_customers. They have NEVER carried "centrality" —
        # 0 of 183 — so the previous read was a permanent no-op and only the
        # edge loop above ever contributed. Use the fields that exist.
        s = n.get("ticker") or n.get("symbol") or n.get("id")
        if not s:
            continue
        _inb = n.get("n_suppliers")
        _deg = n.get("degree")
        _cand = None
        if isinstance(_inb, (int, float)) and _inb > 0:
            _cand = float(_inb)
        if isinstance(_deg, (int, float)) and _deg > 0:
            _cand = max(_cand or 0.0, float(_deg) * 0.5)
        if isinstance(n.get("centrality"), (int, float)):
            _cand = max(_cand or 0.0, float(n["centrality"]) * 10)
        if _cand:
            centrality[s.upper()] = max(centrality.get(s.upper(), 0), _cand)
    diag.append("centrality_nodes=%d" % len(centrality))

    rerate = _read("data/ai-rerating-radar.json") or {}
    rerate_lookup = {r["symbol"].upper(): r for r in rerate.get("all_ranked", []) if r.get("symbol")}

    # ---- v1 curated pool: seed + hubs + existing engine universes ----
    v1_pool = set(CURATED_SEED) | set(centrality.keys())
    for r in rerate.get("all_ranked", []):
        if r.get("symbol"): v1_pool.add(r["symbol"].upper())
    mr = _read("data/master-ranker.json") or {}
    for r in (mr.get("top_tickers") or [])[:25]:
        s = r.get("ticker") or r.get("symbol")
        if s: v1_pool.add(s.upper())
    bag = _read("data/bagger-engine.json") or {}
    for r in (bag.get("candidates") or bag.get("all_ranked") or [])[:30]:
        s = r.get("symbol") or r.get("ticker")
        if s: v1_pool.add(s.upper())

    # ---- v2 funnel: one bulk call -> high-margin-prone small/mid discovery candidates ----
    bulk = fetch_bulk_universe()
    diag.append("bulk_universe=%d" % len(bulk))
    # a ticker a fund has taken over (ANSS: ANSYS, now a fund on Anthropic) must not wear the old company's margins
    v1_pool = {s for s in v1_pool if not ((bulk.get(s) or {}).get("is_etf") or (bulk.get(s) or {}).get("is_fund"))}
    funnel = []
    for sym, p in bulk.items():
        if sym in v1_pool: continue
        if p["is_etf"] or p["is_fund"] or not p["active"]: continue
        if (p.get("exchange") or "") not in ("NASDAQ", "NYSE", "AMEX"): continue
        mc = p["market_cap"]
        if not (8e8 <= mc <= 5e10): continue                       # $0.8B-$50B established small/mid
        ind = (p.get("industry") or "").lower()
        if not any(w in ind for w in CHOKE_INDUSTRIES): continue
        funnel.append((sym, mc))
    funnel.sort(key=lambda x: -x[1])                               # established niche leaders first
    funnel_syms = [s for s, _ in funnel[:380]]
    diag.append("funnel_candidates=%d -> deep-dive %d" % (len(funnel), len(funnel_syms)))

    # ── v4.0 POOL WIDENING (self-building ledger) ──────────────────────────
    # The $0.8-50B band + CHOKE_INDUSTRIES whitelist + [:380] cap kept the pool
    # at ~880 names. One FMP call per name means we cannot simply lift the caps
    # inside a 900s invoke. So coverage ACCRETES: every name ever scored is
    # carried in the ledger, and each run refreshes a bounded stale-first slice
    # plus a bounded tranche of never-seen names. Coverage grows daily and the
    # engine reports coverage_pct honestly rather than implying completeness.
    LEDGER_KEY = "chokepoint/fundamentals-ledger.json"
    WIDE_MIN_MCAP = 1.5e8          # $150M — below this the fundamentals are noise
    WIDE_MAX_MCAP = 5e12
    NEW_PER_RUN = 700              # never-seen names admitted per run
    WALL_BUDGET_S = 620            # hard stop well inside the 900s timeout

    _ledger = _read(LEDGER_KEY) or {}
    _led_rows = _ledger.get("rows") or {}
    diag.append("ledger_in=%d" % len(_led_rows))

    # eligible = every active, listed, non-fund name in the widened band,
    # regardless of industry (the whitelist only ever gated DISCOVERY, and a
    # chokepoint can sit in an industry nobody thought to whitelist).
    _eligible = []
    for sym, p in bulk.items():
        if p.get("is_etf") or p.get("is_fund") or not p.get("active"):
            continue
        if (p.get("exchange") or "") not in ("NASDAQ", "NYSE", "AMEX"):
            continue
        _mc = p.get("market_cap") or 0
        if not (WIDE_MIN_MCAP <= _mc <= WIDE_MAX_MCAP):
            continue
        _eligible.append((sym, _mc))
    _eligible.sort(key=lambda x: -x[1])
    _elig_syms = [s for s, _ in _eligible]
    _elig_set = set(_elig_syms)
    diag.append("eligible_universe=%d" % len(_elig_syms))

    _never = [s for s in _elig_syms if s not in _led_rows]
    _tranche = _never[:NEW_PER_RUN]

    pool = list(dict.fromkeys(list(v1_pool) + funnel_syms + _tranche))
    diag.append("pool=%d (v1=%d + funnel=%d + new=%d)" % (
        len(pool), len(v1_pool), len(funnel_syms), len(_tranche)))

    results = []
    with ThreadPoolExecutor(max_workers=18) as ex:
        futs = {ex.submit(evaluate, s, centrality, rerate_lookup, bulk): s for s in pool}
        for f in as_completed(futs):
            try:
                r = f.result()
                if r: results.append(r)
            except Exception: pass
    for r in results:
        r["discovered"] = r["ticker"] not in v1_pool      # found by the broad scan, not the curated seed
    diag.append("evaluated=%d" % len(results))

    # ── v4.0 LEDGER MERGE: this run's results + everything previously scored ──
    _now_iso = datetime.now(timezone.utc).isoformat()
    for r in results:
        r["scored_at"] = _now_iso
        _led_rows[r["ticker"]] = r
    # carry forward prior rows that are still eligible and not re-scored today
    _carried = 0
    _fresh_syms = {r["ticker"] for r in results}
    for _tk, _row in list(_led_rows.items()):
        if _tk in _fresh_syms:
            continue
        if _tk not in _elig_set:              # delisted / fell out of band
            _led_rows.pop(_tk, None)
            continue
        # refresh mcap from today's bulk so shares stay current even when the
        # expensive fundamentals are reused
        _bp = bulk.get(_tk) or {}
        if _bp.get("market_cap"):
            _row["market_cap"] = _bp["market_cap"]
            _row["industry"] = _bp.get("industry") or _row.get("industry")
        results.append(_row)
        _carried += 1
    diag.append("ledger_carried=%d ledger_out=%d" % (_carried, len(_led_rows)))
    try:
        s3.put_object(Bucket=BUCKET, Key=LEDGER_KEY,
                      Body=json.dumps({"updated_at": _now_iso, "n": len(_led_rows),
                                       "rows": _led_rows}, default=str).encode(),
                      ContentType="application/json")
    except Exception as _le:
        diag.append("ledger_write_failed: %s" % str(_le)[:120])

    results.sort(key=lambda r: r["criticality"], reverse=True)
    chokepoints = [r for r in results if r["is_chokepoint"]]
    hidden = [r for r in chokepoints if r["hidden_chokepoint"]]
    cheap = [r for r in chokepoints if r["cheap_chokepoint"]]
    cheap.sort(key=lambda r: (r.get("discount_to_fair_pct") or 0), reverse=True)
    # the v2 payoff: chokepoints the broad scan found that the curated seed/engines missed
    discovered = [r for r in chokepoints if r.get("discovered")]
    discovered.sort(key=lambda r: -r["criticality"])

    # v2.1: LLM irreplaceability filter — separate TRUE chokepoints from "just high-margin"
    verdicts = {}
    try:
        verdicts = verify_irreplaceability(discovered)
    except Exception as e:
        diag.append("verify_failed:%s" % str(e)[:40])
    for r in results:
        v = verdicts.get(r["ticker"])
        if v:
            r["irreplaceability"] = v["verdict"]; r["irreplaceability_reason"] = v.get("reason")
    confirmed = [r for r in discovered if r.get("irreplaceability") == "CHOKEPOINT"]
    rejected_hi_margin = [r for r in discovered if r.get("irreplaceability") == "NOT"]
    diag.append("verified=%d confirmed=%d rejected=%d" % (len(verdicts), len(confirmed), len(rejected_hi_margin)))

    # ---- STRUCTURAL set: the names the decision engines should treat as chokepoints ----
    # verified-structural = curated genuine chokepoint OR LLM-confirmed discovery OR supply-chain hub.
    # (High-criticality-but-unverified discoveries like high-margin SaaS/biotech are excluded.)
    for r in results:
        r["curated"] = r["ticker"] in CURATED_SEED
        r["structural"] = bool(r["is_chokepoint"] and (
            r["curated"] or r.get("irreplaceability") == "CHOKEPOINT" or (r.get("centrality") or 0) >= 3))
    structural = [r for r in chokepoints if r["structural"]]
    structural.sort(key=lambda r: -r["criticality"])
    structural_names = {r["ticker"]: {"criticality": r["criticality"], "curated": r["curated"],
                                      "confirmed": r.get("irreplaceability") == "CHOKEPOINT",
                                      "hub": r.get("centrality", 0)} for r in structural}

    # ---- FUSION: a structural chokepoint AT a cyclical trough (or cheap) = the highest-quality setup ----
    cyc = _read("data/cyclical-bagger.json") or {}
    trough_map = {}
    for v in cyc.values():
        if isinstance(v, list):
            for rr in v:
                if isinstance(rr, dict) and rr.get("twenty_x_shape") and rr.get("stage") in ("EARLY", "CONFIRMING"):
                    tk = (rr.get("ticker") or "").upper()
                    if tk: trough_map[tk] = {"om_trough": rr.get("om_trough"), "om_swing_pp": rr.get("om_swing_pp"),
                                             "stage": rr.get("stage"), "cyc_score": rr.get("cyclical_20x_score")}
    structural_set = {r["ticker"] for r in structural}
    highest_conviction = []
    for r in structural:
        at_trough = r["ticker"] in trough_map
        is_cheap = bool(r.get("cheap_chokepoint"))
        if not (at_trough or is_cheap): continue
        setup_type = "TROUGH+CHEAP" if (at_trough and is_cheap) else ("AT_CYCLICAL_TROUGH" if at_trough else "CHEAP")
        highest_conviction.append({
            "ticker": r["ticker"], "name": r.get("name"), "criticality": r["criticality"],
            "setup_type": setup_type, "confirmed": r.get("irreplaceability") == "CHOKEPOINT",
            "curated": r["curated"], "discount_to_fair_pct": r.get("discount_to_fair_pct"),
            "trough": trough_map.get(r["ticker"]),
            "why": ("A structurally indispensable chokepoint " + (
                "at a cyclical trough AND trading cheap" if setup_type == "TROUGH+CHEAP" else
                "at a cyclical-earnings trough (deep-trough + snapback shape)" if at_trough else
                "trading below fair value")) + " — the rarest, highest-quality setup the system expresses.",
        })
    # trough fusion first (rarer), then cheap
    order = {"TROUGH+CHEAP": 0, "AT_CYCLICAL_TROUGH": 1, "CHEAP": 2}
    highest_conviction.sort(key=lambda x: (order.get(x["setup_type"], 9), -x["criticality"]))
    diag.append("structural=%d trough_names=%d highest_conviction=%d" % (
        len(structural), len(trough_map), len(highest_conviction)))

    # per-industry "make-it-or-break-it" leader
    by_industry = {}
    for r in chokepoints:
        ind = r.get("industry") or r.get("sector") or "Other"
        if ind not in by_industry or r["criticality"] > by_industry[ind]["criticality"]:
            by_industry[ind] = {"ticker": r["ticker"], "name": r["name"], "criticality": r["criticality"],
                                "gm_level": r["gm_level"], "gm_stability": r["gm_stability"]}
    industry_leaders = sorted(by_industry.values(), key=lambda x: -x["criticality"])

    ea = _read("data/engine-alpha.json") or {}
    proven = set(str(x).lower() for x in (ea.get("alpha_proven_signals") or []))
    mode = "PROVEN" if "eng:chokepoint" in proven else "PROVISIONAL"



    # ══════════════════════════════════════════════════════════════════════
    # v3.0 CAPTURE GAP — value-creation (criticality) vs value-capture (mcap)
    # ══════════════════════════════════════════════════════════════════════
    # Khalid's TSMC/ASML thesis, made computable. A company can be the single
    # point of failure for its entire industry and still carry a small slice of
    # that industry's market cap. That gap is the mispricing.
    #
    # Denominator = fetch_bulk_universe() (the WHOLE market, already in memory
    # for the funnel — zero extra API calls). Industry totals therefore include
    # names we never deep-dived, which is correct: the denominator must be the
    # full industry, not just our scored sample.
    capture = {}
    try:
        MIN_PEERS = 5          # industries thinner than this have meaningless shares
        ind_total, ind_members = {}, {}
        for _s, _p in bulk.items():
            if _p.get("is_etf") or _p.get("is_fund") or not _p.get("active"):
                continue
            _ind = (_p.get("industry") or "").strip()
            _mc = _p.get("market_cap") or 0
            if not _ind or _mc <= 0:
                continue
            ind_total[_ind] = ind_total.get(_ind, 0.0) + _mc
            ind_members.setdefault(_ind, []).append((_s, _mc))

        # backlog join (G0-verified key: "by_ticker")
        _bk = _read("data/backlog.json") or {}
        _bk_by = _bk.get("by_ticker") or {}

        def _pctile(vals, v):
            if not vals:
                return None
            n = sum(1 for x in vals if x < v)
            return round(100.0 * n / len(vals), 1)

        # group SCORED rows by industry so percentiles are cross-sectional
        scored_by_ind = {}
        for _r in results:
            _i = (_r.get("industry") or "").strip()
            if _i:
                scored_by_ind.setdefault(_i, []).append(_r)

        cap_rows = []
        for _ind, _rows in scored_by_ind.items():
            _tot = ind_total.get(_ind, 0.0)
            _npeers = len(ind_members.get(_ind, []))
            if _tot <= 0 or _npeers < MIN_PEERS:
                continue
            _crits = [x.get("criticality") or 0 for x in _rows]
            _shares_all = [mc for _, mc in ind_members[_ind]]
            for _r in _rows:
                _mc = _r.get("market_cap") or 0
                if _mc <= 0:
                    continue
                _share = 100.0 * _mc / _tot
                _crit_p = _pctile(_crits, _r.get("criticality") or 0)
                _share_p = _pctile(_shares_all, _mc)
                if _crit_p is None or _share_p is None:
                    continue
                _gap = round(_crit_p - _share_p, 1)

                # backlog leg
                _b = _bk_by.get(_r["ticker"]) or {}
                # producer-verified keys (ops 3767): rpo_yoy / demand_accelerating /
                # deferred_accelerating. 3766 consumed rpo_growth_yoy + accelerating,
                # which the producer never writes -> leg silently dead (0 joins).
                _rpo_g = _b.get("rpo_yoy")
                if _rpo_g is None:
                    _rpo_g = _b.get("rpo_qoq")
                _bk_accel = bool(_b.get("demand_accelerating") or _b.get("deferred_accelerating"))
                _bk_present = bool(_b)

                cap_rows.append({
                    "ticker": _r["ticker"], "name": _r.get("name"),
                    "industry": _ind, "sector": _r.get("sector"),
                    "market_cap": _mc,
                    "industry_mcap_total": round(_tot, 0),
                    "industry_peers": _npeers,
                    "mcap_share_pct": round(_share, 3),
                    "criticality": _r.get("criticality"),
                    "criticality_pctile": _crit_p,
                    "mcap_share_pctile": _share_p,
                    "capture_gap": _gap,
                    "gm_stability": _r.get("gm_stability"),
                    "gm_level": _r.get("gm_level"),
                    "roic": _r.get("roic"),
                    "discount_to_fair_pct": _r.get("discount_to_fair_pct"),
                    "rpo_yoy": _rpo_g,
                    "backlog_deferred_accel": bool(_b.get("deferred_accelerating")),
                    "backlog_accelerating": _bk_accel,
                    "backlog_covered": _bk_present,
                    "cap_bucket": _r.get("cap_bucket"),
                    "is_chokepoint": _r.get("is_chokepoint"),
                    # ops 3771: evaluate() emits these; the hand-written field list
                    # above dropped them, so every catch-up number was silently None.
                    "rd_intensity": _r.get("rd_intensity"),
                    "ev_sales": usd_multiple(_r, "ev_sales"),
                    "pe": usd_multiple(_r, "pe"),
                    "revenue_ttm": _r.get("revenue_ttm"),
                    "revenue_currency": _r.get("revenue_currency"),
                    "revenue_growth_yoy": _r.get("revenue_growth_yoy"),
                    "revenue_growth_3y_cagr": _r.get("revenue_growth_3y_cagr"),
                    "centrality": _r.get("centrality"),
                })

        # ── 5-leg confirmation ladder ──────────────────────────────────────
        # One leg is noise. Institutional practice: require independent
        # confirmation across creation, price, quality, growth and visibility.
        for _c in cap_rows:
            legs, why = 0, []
            if (_c["capture_gap"] or 0) >= 20:
                legs += 1; why.append("capture gap %.0f%%" % _c["capture_gap"])
            if isinstance(_c.get("discount_to_fair_pct"), (int, float)) and _c["discount_to_fair_pct"] >= 15:
                legs += 1; why.append("%.0f%% below fair" % _c["discount_to_fair_pct"])
            if isinstance(_c.get("gm_stability"), (int, float)) and _c["gm_stability"] <= 5:
                legs += 1; why.append("margin stability ±%.1f%%" % _c["gm_stability"])
            if isinstance(_c.get("roic"), (int, float)) and _c["roic"] >= 15:
                legs += 1; why.append("%.0f%% ROIC" % _c["roic"])
            if _c.get("backlog_accelerating"):
                legs += 1; why.append("backlog accelerating")
            _c["legs_available"] = 5 if _c.get("backlog_covered") else 4
            _c["legs"] = legs
            _c["legs_why"] = why
            _c["tier"] = ("STRUCTURALLY_UNDERVALUED" if legs >= 3 and _c["capture_gap"] >= 20
                          else "WATCH" if legs >= 1 else "NONE")

        _tots = ind_total
        _bygi = {}
        cap_rows.sort(key=lambda x: -(x.get("capture_gap") or 0))
        _under = [c for c in cap_rows if c["tier"] == "STRUCTURALLY_UNDERVALUED"]
        _hidden_cap = [c for c in _under if c.get("cap_bucket") in ("nano", "micro", "small", "mid")]

        capture = {
            "marker": "capture_gap_v3",
            "thesis": ("Value CREATION vs value CAPTURE. A company can be the single "
                       "point of failure for its industry and still hold a small slice "
                       "of that industry's market cap. capture_gap = criticality "
                       "percentile minus market-cap-share percentile, within industry. "
                       "Positive = the market underpays for indispensability. Expressed in percent of rank."),
            "method": {
                "denominator": "full market from profile-bulk (all active non-ETF names)",
                "min_peers": MIN_PEERS,
                "ladder": "3 of 5 legs AND capture_gap>=20% => STRUCTURALLY_UNDERVALUED",
                "legs": ["capture_gap>=20%", "discount_to_fair>=15%",
                         "gm_stability<=5%", "roic>=15%", "backlog_accelerating"],
                "honest_limit": ("mcap share is a proxy for value capture, not a "
                                 "measured revenue share; industries with <5 listed "
                                 "peers are excluded rather than guessed."),
            },
            "stats": {
                "scored": len(cap_rows),
                "industries": len(set(c["industry"] for c in cap_rows)),
                "structurally_undervalued": len(_under),
                "hidden": len(_hidden_cap),
                "backlog_joined": sum(1 for c in cap_rows if c.get("rpo_yoy") is not None),
                "backlog_covered": sum(1 for c in cap_rows if c.get("backlog_covered")),
                "backlog_ledger_size": len(_bk_by),
                "backlog_overlap": len(set(_bk_by.keys()) & set(c["ticker"] for c in cap_rows)),
            },
            "structurally_undervalued": _under[:40],
            "hidden_capture_gaps": _hidden_cap[:25],
            "widest_gaps": cap_rows[:60],
            "all_rows": cap_rows,
        }

        # ── v3.1 CROSS-INDUSTRY (GLOBAL) CAPTURE GAP ──────────────────────
        # Khalid's original framing was cross-industry, not intra-industry:
        # "TSMC at $1T when every other company is about a trillion". The
        # within-industry gap answers "is it cheap vs its own peers"; this
        # answers "is the whole industry underweighted in the market". Both
        # ship — they are different questions and disagreeing is informative.
        try:
            _g_crit = [c["criticality"] for c in cap_rows if c.get("criticality") is not None]
            _g_mc = [c["market_cap"] for c in cap_rows if (c.get("market_cap") or 0) > 0]
            for _c in cap_rows:
                _gc = _pctile(_g_crit, _c.get("criticality") or 0)
                _gm = _pctile(_g_mc, _c.get("market_cap") or 0)
                _c["global_criticality_pctile"] = _gc
                _c["global_mcap_pctile"] = _gm
                _c["global_capture_gap"] = (round(_gc - _gm, 1)
                                            if (_gc is not None and _gm is not None) else None)
                # divergence: cheap globally but fair within industry (or vice
                # versa) = the whole industry is being repriced, not the name
                if _c.get("capture_gap") is not None and _c["global_capture_gap"] is not None:
                    _c["gap_divergence"] = round(_c["global_capture_gap"] - _c["capture_gap"], 1)
                else:
                    _c["gap_divergence"] = None
            for _c in cap_rows:
                if _c.get("global_capture_gap") is not None:
                    _bygi.setdefault(_c["industry"], []).append(_c["global_capture_gap"])
            _gsorted = sorted([c for c in cap_rows if c.get("global_capture_gap") is not None],
                              key=lambda x: -x["global_capture_gap"])
            capture["global_marker"] = "global_capture_gap_v31"
            capture["global_method"] = (
                "criticality percentile vs market-cap percentile across the WHOLE scored "
                "cross-section (not within industry). Answers 'is this business "
                "under-capitalised relative to everything listed', which is the "
                "cross-industry version of the question. gap_divergence = global minus "
                "within-industry: large positive means the entire industry is "
                "under-capitalised, not just the name.")
            capture["widest_global_gaps"] = _gsorted[:40]
            def _iqr(vs):
                if len(vs) < 4:
                    return None
                _s = sorted(vs)
                _q1 = _s[len(_s) // 4]
                _q3 = _s[(3 * len(_s)) // 4]
                return round(_q3 - _q1, 1)

            def _conf(n):
                # a median over 3 observations is not a base rate. Tiering makes
                # the reader's trust proportional to the evidence.
                return "HIGH" if n >= 20 else "MEDIUM" if n >= 8 else "LOW"

            _ind_all = []
            for _i, _v in _bygi.items():
                _n = len(_v)
                _med = round(sorted(_v)[_n // 2], 1)
                _ind_all.append({
                    "industry": _i, "n": _n,
                    "median_global_gap": _med,
                    "iqr_global_gap": _iqr(_v),
                    "max_global_gap": round(max(_v), 1),
                    "min_global_gap": round(min(_v), 1),
                    "sample_confidence": _conf(_n),
                    "industry_mcap_total": _tots.get(_i),
                })
            _rank = {"HIGH": 0, "MEDIUM": 1, "LOW": 2}
            # sort by CONFIDENCE first, then magnitude: a 3-name curiosity can
            # never outrank an 81-name reading on the board again.
            capture["industry_underweight"] = sorted(
                [x for x in _ind_all if x["n"] >= 5],
                key=lambda x: (_rank[x["sample_confidence"]], -x["median_global_gap"]))[:25]
            capture["industry_underweight_thin"] = sorted(
                [dict(x, reason="n<5 — median not a base rate, shown for completeness only")
                 for x in _ind_all if x["n"] < 5],
                key=lambda x: -x["median_global_gap"])[:15]
            capture["stats"]["industries_high_conf"] = sum(
                1 for x in _ind_all if x["sample_confidence"] == "HIGH")
            capture["stats"]["global_scored"] = len(_gsorted)
            diag.append("global_capture_gap: %d scored" % len(_gsorted))
        except Exception as _ge:
            capture["global_error"] = str(_ge)[:200]
            diag.append("global_capture_gap FAILED: %s" % str(_ge)[:160])


        # ══ v4.0 [2] ORGANISE BY INDUSTRY  [3] CATCH-UP %  [4] LEADERBOARD ══
        try:
            # valuation multiples per scored name, from the bulk profile we already
            # hold plus the income statement already fetched during evaluate().
            def _med(vs):
                _s = sorted(v for v in vs if v is not None)
                return _s[len(_s) // 2] if _s else None

            # industry medians for EV/Sales and P/E, peers>=5 only
            _iv = {}
            for _c in cap_rows:
                _i = _c["industry"]
                _iv.setdefault(_i, {"evs": [], "pe": []})
                if isinstance(_c.get("ev_sales"), (int, float)) and _c["ev_sales"] > 0:
                    _iv[_i]["evs"].append(_c["ev_sales"])
                if isinstance(_c.get("pe"), (int, float)) and _c["pe"] > 0:
                    _iv[_i]["pe"].append(_c["pe"])

            for _c in cap_rows:
                _i = _c["industry"]
                _bag = _iv.get(_i) or {"evs": [], "pe": []}
                _m_evs = _med(_bag["evs"]) if len(_bag["evs"]) >= 5 else None
                _m_pe = _med(_bag["pe"]) if len(_bag["pe"]) >= 5 else None
                _c["industry_median_ev_sales"] = round(_m_evs, 2) if _m_evs else None
                _c["industry_median_pe"] = round(_m_pe, 2) if _m_pe else None

                # CATCH-UP: what price move reaches the industry median multiple.
                # This is ARITHMETIC, not a target — a name may sit below the
                # median because it deserves to.
                _ce = _cp = None
                if _m_evs and isinstance(_c.get("ev_sales"), (int, float)) and _c["ev_sales"] > 0:
                    _ce = round((_m_evs / _c["ev_sales"] - 1.0) * 100, 1)
                if _m_pe and isinstance(_c.get("pe"), (int, float)) and _c["pe"] > 0:
                    _cp = round((_m_pe / _c["pe"] - 1.0) * 100, 1)
                _c["catchup_pct_evs"] = _ce
                _c["catchup_pct_pe"] = _cp
                # conservative of the two when both exist (cross-check, not average)
                _both = [x for x in (_ce, _cp) if x is not None]
                _c["catchup_pct"] = (min(_both) if len(_both) == 2 else
                                     (_both[0] if _both else None))
                _c["catchup_basis"] = ("EV/S+P/E" if len(_both) == 2 else
                                       "EV/S" if _ce is not None else
                                       "P/E" if _cp is not None else None)
                # cap the headline at a sane band so a 3x outlier can't dominate
                if _c["catchup_pct"] is not None:
                    _c["catchup_capped"] = bool(_c["catchup_pct"] > 300)
                    _c["catchup_pct"] = min(_c["catchup_pct"], 300.0)

            # ── [2] by_industry ────────────────────────────────────────────
            _byind = {}
            for _c in cap_rows:
                _byind.setdefault(_c["industry"], []).append(_c)
            _ind_block = []
            for _i, _mem in _byind.items():
                _mem_sorted = sorted(_mem, key=lambda x: -(x.get("capture_gap") or -999))
                _gaps = [x["capture_gap"] for x in _mem if x.get("capture_gap") is not None]
                _cu = [x["catchup_pct"] for x in _mem if x.get("catchup_pct") is not None]
                _ind_block.append({
                    "industry": _i,
                    "n_scored": len(_mem),
                    "listed_peers": _mem[0].get("industry_peers"),
                    "industry_mcap_total": _mem[0].get("industry_mcap_total"),
                    "median_capture_gap": round(_med(_gaps), 1) if _gaps else None,
                    "median_catchup_pct": round(_med(_cu), 1) if _cu else None,
                    "median_ev_sales": _mem[0].get("industry_median_ev_sales"),
                    "median_pe": _mem[0].get("industry_median_pe"),
                    "n_undervalued": sum(1 for x in _mem
                                         if x.get("tier") == "STRUCTURALLY_UNDERVALUED"),
                    "sample_confidence": ("HIGH" if len(_mem) >= 20 else
                                          "MEDIUM" if len(_mem) >= 8 else "LOW"),
                    "members": [{k: x.get(k) for k in
                                 ("ticker", "name", "market_cap", "mcap_share_pct",
                                  "criticality", "capture_gap", "global_capture_gap",
                                  "catchup_pct", "catchup_basis", "ev_sales", "pe",
                                  "roic", "gm_stability", "legs", "tier", "cap_bucket",
                                  "revenue_share_pct", "dependency_pct",
                                  "criticality_pctile", "criticality_basis",
                                  "revenue_growth_yoy", "growth_tier",
                                  "in_sp500", "gm_level")}
                                for x in _mem_sorted],
                })
            _ind_block.sort(key=lambda x: -(x["median_capture_gap"] if
                                            x["median_capture_gap"] is not None else -999))
            capture["by_industry"] = _ind_block

            # ── [4] cross-industry leaderboard ─────────────────────────────
            # Blended so no single loud axis dominates: a huge catch-up number on
            # a name with weak criticality should not outrank a confirmed one.
            def _score(x):
                _s = 0.0
                if x.get("capture_gap") is not None:
                    _s += max(-40.0, min(80.0, x["capture_gap"])) * 0.35
                if x.get("global_capture_gap") is not None:
                    _s += max(-40.0, min(95.0, x["global_capture_gap"])) * 0.25
                if x.get("catchup_pct") is not None:
                    _s += max(-50.0, min(150.0, x["catchup_pct"])) * 0.15
                _s += (x.get("legs") or 0) * 6.0
                _s += (x.get("criticality") or 0) * 0.12
                return _s

            for _c in cap_rows:
                _c["undervaluation_score"] = round(_score(_c), 1)
            _lead = sorted(cap_rows, key=lambda x: -x["undervaluation_score"])
            capture["top_undervalued_all_industries"] = [
                {k: x.get(k) for k in
                 ("ticker", "name", "industry", "sector", "market_cap", "cap_bucket",
                  "undervaluation_score", "capture_gap", "global_capture_gap",
                  "catchup_pct", "catchup_pct_evs", "catchup_pct_pe", "catchup_basis",
                  "catchup_capped", "criticality", "mcap_share_pct", "roic",
                  "gm_stability", "legs", "legs_why", "tier",
                  "industry_median_ev_sales", "industry_median_pe", "ev_sales", "pe",
                  "revenue_share_pct", "revenue_coverage_pct",
                  "dependency_pct", "criticality_basis",
                  "criticality_pctile", "revenue_growth_yoy",
                  "revenue_growth_3y_cagr", "growth_tier", "growth_basis",
                  "in_sp500", "gm_level")}
                for x in _lead[:50]]

            capture["stats"]["with_catchup"] = sum(
                1 for x in cap_rows if x.get("catchup_pct") is not None)
            capture["stats"]["industries_grouped"] = len(_ind_block)
            capture["catchup_note"] = (
                "catchup_pct = the price move required to reach the INDUSTRY MEDIAN "
                "multiple (EV/Sales and P/E cross-checked; the conservative of the two "
                "is reported). It is mean-reversion arithmetic, NOT a price target and "
                "NOT a forecast — a company can trade below its industry median because "
                "it deserves to. Requires a valid median across >=5 peers; capped at "
                "+300% so one outlier cannot dominate a board.")
            diag.append("v4: catchup=%d industries=%d" % (
                capture["stats"]["with_catchup"], len(_ind_block)))
        except Exception as _v4e:
            capture["v4_error"] = str(_v4e)[:300]
            diag.append("v4 FAILED: %s" % str(_v4e)[:160])

        # ── v4.2 growth tiers + S&P 500 membership ──
        # Tiers are ABSOLUTE, not percentile: "high growth" must mean the same
        # thing on every board rather than "top third of today's sample".
        try:
            _sp = set()
            _cens = _read("data/fundamental-census-matrix.json") or {}
            _ct = _cens.get("tickers")
            if isinstance(_ct, dict):
                _sp = set(_ct.keys())
            elif isinstance(_ct, list):
                _sp = set(x.get("ticker") if isinstance(x, dict) else x for x in _ct)
            for _c in cap_rows:
                _y = _c.get("revenue_growth_yoy")
                _cg = _c.get("revenue_growth_3y_cagr")
                _c["growth_tier"] = (None if _y is None else
                                     "HIGH" if _y >= 20 else
                                     "MEDIUM" if _y >= 5 else "LOW")
                # cross-check: a single YoY can be a base effect; say so when the
                # 3y trend disagrees rather than silently trusting one year.
                if _y is not None and _cg is not None:
                    _c["growth_basis"] = ("YoY+3y agree" if
                                          ((_y >= 20) == (_cg >= 20) and (_y >= 5) == (_cg >= 5))
                                          else "YoY %.0f%% vs 3y CAGR %.0f%% — disagree" % (_y, _cg))
                elif _y is not None:
                    _c["growth_basis"] = "YoY only (needs 4y for CAGR)"
                else:
                    _c["growth_basis"] = None
                # None (not False) when the census is unreachable — absence of
                # evidence is not evidence of absence.
                _c["in_sp500"] = (_c["ticker"] in _sp) if _sp else None
            capture["stats"]["with_growth"] = sum(
                1 for c in cap_rows if c.get("revenue_growth_yoy") is not None)
            capture["stats"]["sp500_members"] = sum(
                1 for c in cap_rows if c.get("in_sp500") is True)
            capture["growth_note"] = (
                "revenue_growth_yoy is latest annual revenue vs the prior year, from the "
                "same income statement used elsewhere — no extra data call. Growth is a "
                "RATIO, so it is currency-invariant and IS published for non-USD filers "
                "even where revenue_share_pct is suppressed. Tiers are absolute "
                "(HIGH>=20%, MEDIUM 5-20%, LOW<5%), not percentile, so they mean the same "
                "thing on every board. growth_basis flags when a single YoY disagrees with "
                "the 3-year CAGR — often a base effect or a one-off, and worth seeing.")
            diag.append("v4.2: growth=%d sp500=%d" % (
                capture["stats"]["with_growth"], capture["stats"]["sp500_members"]))
            # ops 3790: the leaderboard and by_industry members are COPIED dicts
            # built earlier in the function, so fields added to cap_rows after
            # that snapshot never reach them (growth_tier/in_sp500 were 0/50).
            # Refresh those copies now that growth exists.
        except Exception as _ge:
            capture["growth_error"] = str(_ge)[:250]
            diag.append("v4.2 FAILED: %s" % str(_ge)[:150])

        # ── v4.1 "% critical to industry" — three DISTINCT percentages ──
        # criticality is a 0-100 QUALITY composite, not a share. Rendering it
        # with a % sign would imply "71% of the industry depends on TSM", which
        # is not what it measures. So we publish measured shares separately and
        # label each for exactly what it is.
        try:
            _rev_by_ind, _ctr_by_ind = {}, {}
            _ctr_n_by_ind = {}
            _usd_n, _rev_n = {}, {}
            MIN_USD_COVERAGE = 0.60   # below this the denominator omits majors
            for _c in cap_rows:
                _i = _c.get("industry")
                if not _i:
                    continue
                _rv = _c.get("revenue_ttm")
                _cc = (_c.get("revenue_currency") or "").upper()
                if isinstance(_rv, (int, float)) and _rv > 0:
                    _rev_n[_i] = _rev_n.get(_i, 0) + 1
                    # ONLY USD filers enter the denominator. No FX conversion:
                    # this engine has no rates feed and inventing one to rescue
                    # a metric is worse than publishing less.
                    if _cc == "USD":
                        _usd_n[_i] = _usd_n.get(_i, 0) + 1
                        _rev_by_ind[_i] = _rev_by_ind.get(_i, 0.0) + _rv
                _ct = _c.get("centrality")
                if isinstance(_ct, (int, float)) and _ct > 0:
                    _ctr_by_ind[_i] = _ctr_by_ind.get(_i, 0.0) + _ct
                    _ctr_n_by_ind[_i] = _ctr_n_by_ind.get(_i, 0) + 1
            _scored_by_ind = {}
            for _c in cap_rows:
                _scored_by_ind[_c.get("industry")] = _scored_by_ind.get(_c.get("industry"), 0) + 1

            for _c in cap_rows:
                _i = _c.get("industry")
                _rv = _c.get("revenue_ttm")
                _tot = _rev_by_ind.get(_i) or 0.0
                # [1] revenue share — of SCORED peers only (bulk carries no revenue)
                _cc = (_c.get("revenue_currency") or "").upper()
                _un = _usd_n.get(_i, 0); _rn = _rev_n.get(_i, 0)
                _cov = (_un / _rn) if _rn else 0.0
                _c["revenue_usd_coverage_pct"] = round(100.0 * _cov, 1) if _rn else None
                if _cc != "USD":
                    _c["revenue_share_pct"] = None
                    _c["revenue_share_suppressed"] = "filer reports in %s — not summable with USD peers" % (_cc or "unknown")
                elif _cov < MIN_USD_COVERAGE:
                    _c["revenue_share_pct"] = None
                    _c["revenue_share_suppressed"] = ("industry USD coverage %.0f%% < %.0f%% — "
                                                      "denominator would omit major filers" % (
                                                          100 * _cov, 100 * MIN_USD_COVERAGE))
                else:
                    _c["revenue_share_pct"] = (round(100.0 * _rv / _tot, 2)
                                               if (isinstance(_rv, (int, float)) and _rv > 0 and _tot > 0)
                                               else None)
                    _c["revenue_share_suppressed"] = None
                _lp = _c.get("industry_peers") or 0
                _sc = _scored_by_ind.get(_i) or 0
                _c["revenue_coverage_pct"] = (round(100.0 * _sc / _lp, 1)
                                              if _lp else None)
                _c["revenue_share_basis"] = "USD filers among scored peers (n=%d of %s listed)" % (
                    _sc, _lp or "?")
                # [3] dependency share from the curated supply-chain graph;
                # null where the graph does not cover the sector, never guessed
                # ops 3800: the denominator is centrality summed across SCORED
                # names in the industry. When a company is the only mapped name
                # in its industry it takes 100% by construction — AMZN, WMT, AAPL
                # and NEE all printed exactly 100.0%, which reads as "totally
                # depended upon" when it actually means "no mapped peers".
                # Require >=3 mapped peers before publishing a share, and carry
                # the peer count so the reader can judge it.
                _ct = _c.get("centrality")
                _ctot = _ctr_by_ind.get(_i) or 0.0
                _cn = _ctr_n_by_ind.get(_i, 0)
                _c["dependency_mapped_peers"] = _cn
                if (isinstance(_ct, (int, float)) and _ct > 0 and _ctot > 0 and _cn >= 3):
                    _c["dependency_pct"] = round(100.0 * _ct / _ctot, 1)
                    _c["dependency_suppressed"] = None
                else:
                    _c["dependency_pct"] = None
                    _c["dependency_suppressed"] = (
                        "only %d mapped peer(s) in this industry — a share would be "
                        "an artifact of thin coverage, not real dependency" % _cn
                        if (isinstance(_ct, (int, float)) and _ct > 0)
                        else "no mapped supplier links for this company")
                # which percentage actually carries the claim for this name
                if _c.get("dependency_pct") is not None and _c["dependency_pct"] >= 25:
                    _c["criticality_basis"] = "supply-chain dependency"
                elif (_c.get("revenue_share_pct") is not None
                      and not _c.get("revenue_share_suppressed")
                      and _c["revenue_share_pct"] >= 20):
                    _c["criticality_basis"] = "revenue scale"
                elif (_c.get("criticality_pctile") or 0) >= 80:
                    _c["criticality_basis"] = "business quality (margins/ROIC/R&D)"
                else:
                    _c["criticality_basis"] = "mixed"

            capture["percent_critical_note"] = (
                "Three DIFFERENT percentages, deliberately not merged. "
                "criticality (0-100) is a QUALITY composite — margins, margin "
                "stability, ROIC, R&D, supply-chain centrality — NOT a share of "
                "the industry; criticality_pctile is its honest percentage form "
                "('ranks above X% of scored peers'). revenue_share_pct is the "
                "closest measured dependency proxy: this company's TTM revenue "
                "as a share of SCORED peers in its industry (bulk profiles carry "
                "no revenue, so the denominator is scored names, not the full "
                "listed industry — revenue_coverage_pct states how much of the "
                "industry that sample covers). dependency_pct is the share of "
                "curated supply-chain edges in the industry that point at this "
                "company as supplier, and is null wherever the graph does not "
                "cover the sector rather than guessed.")
            capture["stats"]["with_revenue_share"] = sum(
                1 for c in cap_rows if c.get("revenue_share_pct") is not None)
            capture["stats"]["with_dependency"] = sum(
                1 for c in cap_rows if c.get("dependency_pct") is not None)
            capture["dependency_note"] = (
                "dependency_pct is a share of a CURATED supply-chain map, not of a "
                "company's real supplier base. That map currently names %d symbols "
                "across %d edges, so most listed companies have no entry — a blank "
                "means UNMAPPED, never zero dependency. Expanding coverage is a job "
                "for the supply-chain engine, not something this page can infer."
                % (len(g.get("nodes") or []), len(g.get("edges") or [])))
            capture["stats"]["graph_nodes"] = len(g.get("nodes") or [])
            capture["stats"]["graph_edges"] = len(g.get("edges") or [])
            # ── ops 3805: STRUCTURAL IMPORTANCE ─────────────────────────
            # "How crucial is this company to its industry?" answered from data
            # that exists for EVERY name, not from a 185-symbol curated map.
            # Four measurable legs; supply-chain centrality is a BONUS when
            # present, never a penalty when absent.
            try:
                _gm_by, _rd_by = {}, {}
                for _c in cap_rows:
                    _i = _c.get("industry")
                    if _c.get("gm_level") is not None:
                        _gm_by.setdefault(_i, []).append(_c["gm_level"])
                    if _c.get("rd_intensity") is not None:
                        _rd_by.setdefault(_i, []).append(_c["rd_intensity"])

                def _median(v):
                    v = sorted(x for x in v if x is not None)
                    return v[len(v) // 2] if v else None

                _gm_med = {k: _median(v) for k, v in _gm_by.items()}
                _rd_med = {k: _median(v) for k, v in _rd_by.items()}

                # revenue rank within industry (USD filers only, same guard as share)
                _rev_by_i = {}
                for _c in cap_rows:
                    if _c.get("revenue_share_pct") is not None:
                        _rev_by_i.setdefault(_c["industry"], []).append(_c["revenue_share_pct"])

                for _c in cap_rows:
                    _i = _c.get("industry")
                    _legs, _n = 0.0, 0

                    # 1. revenue scale within industry (0-1)
                    _rs = _c.get("revenue_share_pct")
                    _pool = _rev_by_i.get(_i) or []
                    if _rs is not None and len(_pool) >= 3:
                        _below = sum(1 for x in _pool if x < _rs)
                        _rank = _below / float(len(_pool))
                        _c["revenue_rank_in_industry"] = round(100.0 * _rank, 1)
                        _legs += _rank; _n += 1
                    else:
                        _c["revenue_rank_in_industry"] = None

                    # 2. margin premium vs industry median
                    _gm, _gmm = _c.get("gm_level"), _gm_med.get(_i)
                    if _gm is not None and _gmm is not None:
                        _prem = _gm - _gmm
                        _c["margin_premium_vs_industry"] = round(_prem, 1)
                        _legs += max(0.0, min(1.0, (_prem + 10.0) / 40.0)); _n += 1
                    else:
                        _c["margin_premium_vs_industry"] = None

                    # 3. R&D premium vs industry median
                    _rd, _rdm = _c.get("rd_intensity"), _rd_med.get(_i)
                    if _rd is not None and _rdm is not None:
                        _rp = _rd - _rdm
                        _c["rd_premium_vs_industry"] = round(_rp, 1)
                        _legs += max(0.0, min(1.0, (_rp + 5.0) / 20.0)); _n += 1
                    else:
                        _c["rd_premium_vs_industry"] = None

                    # 4. market-cap concentration in industry
                    _ms = _c.get("mcap_share_pct")
                    if _ms is not None:
                        _legs += max(0.0, min(1.0, _ms / 25.0)); _n += 1

                    _base = (_legs / _n) if _n else None
                    if _base is None:
                        _c["structural_importance"] = None
                        _c["structural_basis"] = None
                        continue
                    # supply-chain centrality as a BONUS only
                    _bonus = 0.0
                    if (_c.get("dependency_pct") or 0) > 0:
                        _bonus = min(0.15, (_c["dependency_pct"] / 100.0) * 0.15)
                    _si = round(min(100.0, 100.0 * (_base * 0.85 + _bonus)), 1)
                    _c["structural_importance"] = _si
                    _c["structural_legs_used"] = _n
                    _bits = []
                    if _c.get("revenue_rank_in_industry") is not None and _c["revenue_rank_in_industry"] >= 80:
                        _bits.append("top-%d%% of industry revenue" % (100 - int(_c["revenue_rank_in_industry"])))
                    if _c.get("margin_premium_vs_industry") is not None and _c["margin_premium_vs_industry"] >= 10:
                        _bits.append("margins %.0f%% above peers" % _c["margin_premium_vs_industry"])
                    if _c.get("rd_premium_vs_industry") is not None and _c["rd_premium_vs_industry"] >= 3:
                        _bits.append("R&D %.0f%% above peers" % _c["rd_premium_vs_industry"])
                    if (_c.get("dependency_pct") or 0) >= 20:
                        _bits.append("%.0f%% of mapped supplier links" % _c["dependency_pct"])
                    _c["structural_basis"] = "; ".join(_bits) if _bits else "no standout leg"

                capture["stats"]["with_structural_importance"] = sum(
                    1 for c in cap_rows if c.get("structural_importance") is not None)
                capture["structural_note"] = (
                    "structural_importance (0-100) answers 'how crucial is this company "
                    "to its industry' using data available for EVERY name: revenue rank "
                    "within the industry, gross-margin premium over the industry median, "
                    "R&D premium over the median, and market-cap concentration. "
                    "Supply-chain centrality adds a bonus where the curated map covers "
                    "the company, but its ABSENCE never penalises — the map names only "
                    "~185 symbols and treating that gap as a zero was silently docking "
                    "94% of the ledger on this exact question.")
                diag.append("structural_importance=%d" % capture["stats"]["with_structural_importance"])
            except Exception as _se:
                capture["structural_error"] = str(_se)[:250]
                diag.append("structural FAILED: %s" % str(_se)[:150])


            # ══ ops 3810 · v5.0 MISPRICING VERDICT ═══════════════════════════
            # A wide capture gap says the market pays little for a company that
            # matters. It does NOT say the market is wrong. These legs separate
            # a mispricing from a value trap using feeds that already exist.
            # Every key below was resolved against the live artifact (ops 3809),
            # never guessed — six bugs in this arc came from guessed keys.
            try:
                _rev = _read("data/estimate-revisions.json") or {}
                _dirmap = _rev.get("direction_map") or {}
                _dp = __import__("offexchange_context").decision_view(_read("data/dark-pool.json")) or {}
                # ops 3811: dark_map is ticker -> RAW SHARE COUNT (int), e.g.
                # MLM -> 1532511 — calling .get() on it threw and killed the whole
                # verdict block for all 2,393 rows. The rich per-name records live
                # in the `board` / `top_accumulation` lists of dicts.
                _dmap = {}
                for _lst_name in ("board", "top_accumulation", "top_distribution", "top_picks"):
                    for _row in (_dp.get(_lst_name) or []):
                        if isinstance(_row, dict) and _row.get("ticker"):
                            _dmap.setdefault(_row["ticker"], _row)
                _dvol = _dp.get("dark_map") or {}   # raw off-exchange share counts
                _fs = __import__("short_volume_context").decision_view(_read("data/finra-short.json")) or {}
                _smap = _fs.get("tickers") or {}
                _pe = _read("data/earnings-pead.json") or {}
                _pmap = {r.get("symbol"): r for r in (_pe.get("all_qualifying") or [])
                         if r.get("symbol")}
                _ib = _read("data/industry-boom.json") or {}
                _league = _ib.get("league") or []
                _boom = {x.get("industry"): x for x in _league if x.get("industry")}
                _bs = sorted([x.get("boom_score") for x in _league
                              if isinstance(x.get("boom_score"), (int, float))])
                _b_hi = _bs[int(len(_bs) * 0.75)] if _bs else None
                _b_lo = _bs[int(len(_bs) * 0.25)] if _bs else None
                # ops 3814: momentum of the boom score. The mirror of the trap
                # book is NOT symmetric — "booming" is mostly already priced;
                # the alpha is the TURN: rising hard from a non-top base.
                _dls = sorted([x.get("score_delta_20d") for x in _league
                               if isinstance(x.get("score_delta_20d"), (int, float))])
                _d_hi = _dls[int(len(_dls) * 0.75)] if _dls else None
                def _trend(_bi):
                    _sv = _bi.get("boom_score"); _dv = _bi.get("score_delta_20d")
                    if not isinstance(_sv, (int, float)):
                        return None
                    _rising = isinstance(_dv, (int, float)) and _d_hi is not None and _dv >= _d_hi
                    _falling = isinstance(_dv, (int, float)) and _dv <= -2.0
                    if _b_hi is not None and _sv >= _b_hi:
                        return "FADING" if _falling else "BOOMING"
                    if _rising and (_b_lo is None or _sv > _b_lo):
                        return "TURNING"
                    if _b_lo is not None and _sv <= _b_lo:
                        return "DECAYING"
                    return "NEUTRAL"

                # ── time persistence from the ledger (no new feed) ──
                _today = datetime.now(timezone.utc).date().isoformat()
                _prev = _led_rows if isinstance(_led_rows, dict) else {}

                _n_rev = _n_flow = _n_short = _n_cat = _n_boom = 0
                for _c in cap_rows:
                    _t = _c["ticker"]

                    # 1. IS THE 'E' STALE?  DISQUALIFIER.
                    _dir = _dirmap.get(_t)
                    _dir = _dir if isinstance(_dir, str) else None
                    if _dir:
                        _n_rev += 1
                        _c["estimate_direction"] = _dir
                        _c["estimates_falling"] = (str(_dir).upper() in
                                                   ("DOWN", "FALLING", "NEGATIVE", "CUT"))
                    else:
                        _c["estimate_direction"] = None
                        _c["estimates_falling"] = None

                    # 2. SMART MONEY FLOW (best coverage: 38% of ledger)
                    _d = _dmap.get(_t)
                    _d = _d if isinstance(_d, dict) else {}
                    if _d:
                        _n_flow += 1
                        _c["dark_pool_pct"] = _d.get("dark_pool_pct")
                        _c["dark_accel"] = _d.get("dark_accel")
                        _c["dark_state"] = _d.get("state")
                        _c["smart_accumulation"] = bool(
                            str(_d.get("state") or "").upper().find("ACCUM") >= 0
                            or (isinstance(_d.get("dark_accel"), (int, float))
                                and _d["dark_accel"] > 0))
                    else:
                        _c["dark_state"] = None
                        _c["smart_accumulation"] = None
                        _v = _dvol.get(_t)
                        _c["offex_shares_wk"] = _v if isinstance(_v, (int, float)) else None

                    # 3. CROWDED BEAR / SQUEEZE FUEL
                    _sh = _smap.get(_t)
                    _sh = _sh if isinstance(_sh, dict) else {}
                    if _sh:
                        _n_short += 1
                        _c["short_volume_ratio_pct"] = _sh.get("svr_pct")
                        _c["short_z"] = _sh.get("z_score")
                        _c["days_to_cover"] = _sh.get("days_to_cover")
                        _c["crowded_short"] = bool(
                            isinstance(_sh.get("svr_pct"), (int, float))
                            and _sh["svr_pct"] >= 55)
                    else:
                        _c["crowded_short"] = None

                    # 4. CATALYST WITH A CLOCK
                    _p = _pmap.get(_t)
                    _p = _p if isinstance(_p, dict) else {}
                    if _p:
                        _n_cat += 1
                        _m = _p.get("metrics") or {}
                        _c["pead_tier"] = _p.get("tier")
                        _c["beat_streak"] = _p.get("beat_streak")
                        _c["days_since_earnings"] = _m.get("days_since_earnings")
                        _c["drift_active"] = bool(_m.get("drift_active"))
                        _c["has_catalyst"] = bool(_m.get("drift_active")
                                                  or (_p.get("beat_streak") or 0) >= 3)
                    else:
                        _c["has_catalyst"] = None

                    # 5. IS THE INDUSTRY INFLECTING OR DECAYING?
                    _bi = _boom.get(_c.get("industry"))
                    _bi = _bi if isinstance(_bi, dict) else {}
                    if _bi:
                        _n_boom += 1
                        _c["industry_boom_score"] = _bi.get("boom_score")
                        _c["industry_boom_delta_20d"] = _bi.get("score_delta_20d")
                        _c["industry_trend"] = _trend(_bi)
                        # keep the coarse regime for the existing verdict logic
                        if _b_hi is not None and isinstance(_bi.get("boom_score"), (int, float)):
                            _c["industry_regime"] = ("BOOMING" if _bi["boom_score"] >= _b_hi
                                                     else "DECAYING" if _bi["boom_score"] <= _b_lo
                                                     else "NEUTRAL")
                        else:
                            _c["industry_regime"] = None
                    else:
                        _c["industry_regime"] = None
                        _c["industry_trend"] = None

                    # 6. HOW LONG HAS THIS GAP BEEN OPEN? (trap detector)
                    _pr = _prev.get(_t)
                    _pr = _pr if isinstance(_pr, dict) else {}
                    _open_now = (_c.get("capture_gap") or -999) >= 20
                    _first = _pr.get("gap_first_seen")
                    if _open_now:
                        _c["gap_first_seen"] = _first or _today
                        try:
                            _d0 = datetime.fromisoformat(_c["gap_first_seen"]).date()
                            _c["gap_days_open"] = (datetime.now(timezone.utc).date() - _d0).days
                        except Exception:
                            _c["gap_days_open"] = 0
                    else:
                        _c["gap_first_seen"] = None
                        _c["gap_days_open"] = None

                    # ── VERDICT ──────────────────────────────────────────────
                    _conf, _why = 0, []
                    if _c.get("smart_accumulation"):
                        _conf += 1; _why.append("institutional accumulation off-exchange")
                    if _c.get("has_catalyst"):
                        _conf += 1; _why.append("post-earnings drift active")
                    if _c.get("industry_trend") == "TURNING":
                        _conf += 1; _why.append("industry turning up (boom score rising from a non-top base)")
                    elif _c.get("industry_regime") == "BOOMING":
                        _conf += 1; _why.append("industry booming")
                    if _c.get("estimate_direction") and not _c.get("estimates_falling"):
                        _conf += 1; _why.append("estimates stable or rising")

                    _dis, _dwhy = 0, []
                    if _c.get("estimates_falling"):
                        _dis += 1; _dwhy.append("earnings estimates falling — the E is stale, not the P wrong")
                    if _c.get("industry_regime") == "DECAYING":
                        _dis += 1; _dwhy.append("industry in structural decline")
                    if _c.get("industry_trend") == "FADING":
                        _dis += 1; _dwhy.append("industry boom rolling over (high score, falling fast)")
                    if (_c.get("gap_days_open") or 0) > 120:
                        _dis += 1; _dwhy.append("gap open %d days without closing" % _c["gap_days_open"])

                    _wide = (_c.get("capture_gap") or -999) >= 20
                    _important = (_c.get("structural_importance") or 0) >= 40
                    if not _wide:
                        _v = "NO_GAP"
                    elif _dis > 0 and _conf < 2:
                        _v = "VALUE_TRAP"
                    elif _c.get("crowded_short") and _conf < 2:
                        _v = "CROWDED_SHORT"
                    elif _wide and _important and _conf >= 2 and _dis == 0:
                        _v = "MISPRICED"
                    else:
                        _v = "UNPROVEN"
                    _c["mispricing_verdict"] = _v
                    _c["verdict_confirms"] = _why
                    _c["verdict_disqualifiers"] = _dwhy
                    _c["verdict_evidence_n"] = _conf

                capture["stats"]["verdict_counts"] = {}
                for _c in cap_rows:
                    _k = _c.get("mispricing_verdict")
                    _vc = capture["stats"]["verdict_counts"]
                    _vc[_k] = _vc.get(_k, 0) + 1
                capture["stats"]["joins"] = {
                    "revisions": _n_rev, "dark_pool": _n_flow, "short": _n_short,
                    "pead": _n_cat, "industry_boom": _n_boom}
                capture["mispriced_book"] = sorted(
                    [c for c in cap_rows if c.get("mispricing_verdict") == "MISPRICED"],
                    key=lambda x: -(x.get("undervaluation_score") or 0))[:40]
                capture["regime_tailwind_book"] = sorted(
                    [c for c in cap_rows
                     if c.get("industry_trend") in ("TURNING", "BOOMING")
                     and (c.get("capture_gap") or -999) >= 15
                     and (c.get("structural_importance") or 0) >= 40
                     and c.get("mispricing_verdict") != "VALUE_TRAP"],
                    key=lambda x: (0 if x.get("industry_trend") == "TURNING" else 1,
                                   -(x.get("undervaluation_score") or 0)))[:40]
                # industry-level summary of the turn, for a page table
                _seen_i = {}
                for c in cap_rows:
                    _i = c.get("industry")
                    if _i and c.get("industry_trend") and _i not in _seen_i:
                        _bi2 = _boom.get(_i) or {}
                        _seen_i[_i] = {"industry": _i, "trend": c.get("industry_trend"),
                                       "boom_score": _bi2.get("boom_score"),
                                       "delta_20d": _bi2.get("score_delta_20d"),
                                       "n_scored": 0, "mcap_b": _bi2.get("mcap_b")}
                    if _i in _seen_i:
                        _seen_i[_i]["n_scored"] += 1
                capture["industry_trends"] = sorted(
                    [v for v in _seen_i.values() if v["trend"] in ("TURNING", "BOOMING", "FADING")],
                    key=lambda x: ({"TURNING": 0, "BOOMING": 1, "FADING": 2}.get(x["trend"], 3),
                                   -(x.get("delta_20d") or -999)))[:40]
                capture["stats"]["trend_counts"] = {}
                for c in cap_rows:
                    _t = c.get("industry_trend")
                    if _t:
                        _tc = capture["stats"]["trend_counts"]
                        _tc[_t] = _tc.get(_t, 0) + 1
                capture["regime_note"] = (
                    "The mirror of the value-trap book, and deliberately NOT "
                    "symmetric. A DECAYING industry is a warning worth heeding "
                    "because it is visible yet ignored by a cheapness screen. A "
                    "BOOMING industry is mostly already priced — buying into a "
                    "visible boom is a momentum call the market already made. The "
                    "edge is the TURN: an industry whose boom score is rising hard "
                    "from a mid or low base (TURNING) before the league table shows "
                    "it at the top. FADING flags the opposite hazard a level check "
                    "misses — a high boom score that is rolling over. The tailwind "
                    "book lists structurally important, cheap names sitting in "
                    "TURNING or BOOMING industries, TURNING first.")
                capture["value_trap_book"] = sorted(
                    [c for c in cap_rows if c.get("mispricing_verdict") == "VALUE_TRAP"],
                    key=lambda x: -(x.get("capture_gap") or 0))[:25]
                capture["verdict_note"] = (
                    "A wide capture gap says the market pays little for a company that "
                    "matters to its industry. It does NOT say the market is wrong. "
                    "MISPRICED requires the gap AND structural importance AND at least "
                    "two independent confirmations (institutional accumulation, active "
                    "post-earnings drift, an inflecting industry, stable-or-rising "
                    "estimates) AND no disqualifier. VALUE_TRAP means the gap exists but "
                    "earnings estimates are falling, the industry is decaying, or the gap "
                    "has stayed open over 120 days without closing — the market "
                    "disagreeing for a reason. UNPROVEN is the honest majority: a gap "
                    "with no evidence either way. These are qualifiers, never score "
                    "boosters — folding them into the rank would hide the reasoning.")
                diag.append("v5 verdicts: %s" % json.dumps(capture["stats"]["verdict_counts"]))
            except Exception as _ve:
                capture["verdict_error"] = str(_ve)[:250]
                diag.append("v5 verdict FAILED: %s" % str(_ve)[:150])

            diag.append("pct_critical: rev_share=%d dependency=%d" % (
                capture["stats"]["with_revenue_share"],
                capture["stats"]["with_dependency"]))
            # ops 3794: refresh the copies WHOLESALE rather than from a curated
            # field list. Three separate bugs came from a list that lagged the
            # engine: growth_tier/in_sp500 (3790), then revenue_share_pct,
            # dependency_pct, criticality_basis, revenue_currency and
            # revenue_share_suppressed (this ops). Copying every key the source
            # row carries means a field added later can never be forgotten.
            # Keys already on the copy are OVERWRITTEN from source; keys unique
            # to the copy (rank position, legs_why) are preserved.
            _gmap = {c["ticker"]: c for c in cap_rows}

            def _refresh(_dst, _keep_only=None):
                _srcrow = _gmap.get(_dst.get("ticker"))
                if not _srcrow:
                    return
                for _k, _v in _srcrow.items():
                    if _keep_only is not None and _k not in _keep_only:
                        continue
                    _dst[_k] = _v

            for _r in (capture.get("top_undervalued_all_industries") or []):
                _refresh(_r)
            # members carry a deliberately narrower schema so the payload stays
            # small; refresh only the keys already present on them, plus the
            # percentage/growth fields the page renders.
            # ops 3807: structural_importance and its supporting legs were missing
            # here, so industry drill-downs showed a blank "Crucial" column while
            # the leaderboard showed 50/50. Same allow-list lag that hid growth
            # (3790) and the percentage fields (3794) — this list is the recurring
            # weak point, so the additions below cover the legs too, not just the
            # headline score.
            _mem_extra = {"revenue_share_pct", "revenue_share_suppressed",
                          "dependency_pct", "dependency_suppressed",
                          "dependency_mapped_peers",
                          "criticality_pctile", "criticality_basis",
                          "revenue_growth_yoy", "growth_tier", "in_sp500", "gm_level",
                          "structural_importance", "structural_basis",
                          "structural_legs_used", "revenue_rank_in_industry",
                          "margin_premium_vs_industry", "rd_premium_vs_industry",
                          "centrality_mapped"}
            for _b in (capture.get("by_industry") or []):
                for _m in (_b.get("members") or []):
                    if _m:
                        _refresh(_m, _keep_only=set(_m.keys()) | _mem_extra)

        except Exception as _pe:
            capture["percent_critical_error"] = str(_pe)[:250]
            diag.append("pct_critical FAILED: %s" % str(_pe)[:150])

        diag.append("capture_gap: %d scored / %d ind / %d undervalued" % (
            len(cap_rows), len(set(c["industry"] for c in cap_rows)), len(_under)))
    except Exception as _e:
        capture = {"marker": "capture_gap_v3", "error": str(_e)[:300]}
        diag.append("capture_gap FAILED: %s" % str(_e)[:160])

    out = {
        "engine": "chokepoint", "version": VERSION, "generated_at": datetime.now(timezone.utc).isoformat(),
        "duration_s": round(time.time() - t0, 1), "mode": mode, "scope": "broad_v2",
        "thesis": ("Industry-criticality: the make-it-or-break-it companies their industry can't route around. "
                   "Criticality is a quality attribute the market usually prices; the edge is in HIDDEN chokepoints "
                   "(small sole-suppliers) and CHEAP chokepoints (indispensable on sale)."),
        "scoring": {"formula": "0.30*margin_level + 0.22*margin_STABILITY + 0.20*ROIC + 0.13*R&D + 0.15*centrality",
                    "calibration": {"chokepoints_avg": 64.9, "commodity_avg": 21.9, "clean_gap": "54.6 > 34.0"},
                    "standout_proxy": "margin stability = the fingerprint of irreplaceable pricing power",
                    "threshold": CHOKE_THRESHOLD},
        "stats": {"pool": len(pool), "evaluated": len(results), "chokepoints": len(chokepoints),
                  "hidden": len(hidden), "cheap": len(cheap), "discovered": len(discovered),
                  "verified": len(verdicts), "confirmed": len(confirmed), "structural": len(structural),
                  "highest_conviction": len(highest_conviction),
                  "rejected_high_margin": len(rejected_hi_margin), "industries": len(industry_leaders)},
        "highest_conviction_book": highest_conviction[:25],
        "structural_names": structural_names,
        "confirmed_chokepoint_book": confirmed[:30],
        "discovered_chokepoint_book": discovered[:30],
        "rejected_high_margin_sample": [{"ticker": r["ticker"], "name": r.get("name"),
                                         "criticality": r["criticality"], "reason": r.get("irreplaceability_reason")}
                                        for r in rejected_hi_margin[:15]],
        "cheap_chokepoint_book": cheap[:20],
        "hidden_chokepoint_book": hidden[:25],
        "industry_leaders": industry_leaders[:40],
        "all_chokepoints": chokepoints[:80],
        "capture_gap": capture,
        "methodology": ("TWO-STAGE FUNNEL. Stage 1: one FMP profile-bulk call returns the whole universe; "
                        "filter to actively-trading US small/mid-caps ($0.8-50B) in chokepoint-prone industries "
                        "(commodity industries never qualify). Stage 2: deep-dive survivors + curated seed + engine "
                        "universes for 10y margins (level + STABILITY), ROIC, R&D, supply-chain centrality. "
                        "Calibrated vs known chokepoints AND commodity controls. 'discovered' = found by the broad "
                        "scan, not the curated seed. Cheap-chokepoint picks graded forward; pure criticality is a "
                        "quality screen, not a timing signal. Research, not investment advice."),
        "disclaimer": "Criticality measures business indispensability, not stock cheapness — most chokepoints are expensive. Not investment advice.",
        "next": "v2.1: multi-part bulk pagination + LLM irreplaceability pass on the discovered names.",
        "diagnostics": diag,
        "top_picks": [{"ticker": r["ticker"], "score": r["criticality"], "cheap": True,
                       "discount_pct": r.get("discount_to_fair_pct")} for r in cheap[:12]],
    }
    s3.put_object(Bucket=BUCKET, Key=OUT_KEY, Body=json.dumps(out, default=str).encode(),
                  ContentType="application/json", CacheControl="no-cache, max-age=0")
    print("[chokepoint v2.1] pool=%d eval=%d chokepoints=%d discovered=%d verified=%d CONFIRMED=%d rejected=%d" % (
        len(pool), len(results), len(chokepoints), len(discovered), len(verdicts), len(confirmed), len(rejected_hi_margin)))
    if confirmed:
        print("  CONFIRMED true chokepoints (LLM: industry can't route around):")
        for r in confirmed[:14]:
            print("   %s %s crit=%s  %s" % (r["ticker"], (r.get("name") or "")[:24], r["criticality"], r.get("irreplaceability_reason", "")))
    if rejected_hi_margin:
        print("  REJECTED (high-margin but NOT chokepoints):", [(r["ticker"], r["criticality"]) for r in rejected_hi_margin[:12]])
    if not verdicts:
        print("  (verification did not run — LLM unavailable; criticality still output)")
    print("  STRUCTURAL names exported for decision engines: %d" % len(structural))
    if highest_conviction:
        print("  ⭐ HIGHEST-CONVICTION (structural chokepoint at trough/cheap):")
        for r in highest_conviction[:10]:
            print("   %s %s crit=%s [%s]" % (r["ticker"], (r.get("name") or "")[:22], r["criticality"], r["setup_type"]))
    else:
        print("  ⭐ HIGHEST-CONVICTION: empty — no structural chokepoint is currently at a cyclical trough or cheap (these are rare; the machinery surfaces them when one appears)")
    if hidden: print("  HIDDEN chokepoints:", [(r["ticker"], r["criticality"], r["cap_bucket"]) for r in hidden[:8]])
    return {"statusCode": 200, "body": json.dumps({"mode": mode, "chokepoints": len(chokepoints), "cheap": len(cheap)})}

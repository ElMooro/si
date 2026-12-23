"""justhodl-backlog — structured backlog / RPO / deferred-revenue signal from SEC XBRL.  [v+EPS: diluted-EPS concept fused, eps/eps_qoq/eps_yoy per covered name]

The audit's #1 gap: backlog as a QUANTIFIED signal, not narrative. Pulls free
SEC XBRL company facts and computes the metrics that lead earnings by 1-2 quarters:
  • RPO (RevenueRemainingPerformanceObligation) — SaaS/cloud demand visibility
  • Deferred revenue / contract liabilities (ContractWithCustomerLiability*)
  • RPO growth YoY/QoQ vs revenue growth (RPO > rev growth = accelerating demand)
  • Deferred-revenue acceleration (leads revenue by ~2 quarters)
  • EV/Backlog (cheap + accelerating = early boom setup)

Universe: curated backlog-relevant names (semis, defense, aerospace, SaaS,
cloud, industrials, energy services) where these XBRL tags are populated.

OUTPUT: data/backlog.json — { by_ticker, accelerating[], cheap_vs_backlog[] }
SCHEDULE: daily 11:30 UTC.
"""

try:  # bank-first FMP (aws/shared/fmp_bankfirst): /stable answered from the warehouse banks when fresh, else live
    from fmp_bankfirst import install as _fmp_bankfirst_install
    _fmp_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass
import json, os, time
import urllib.request
import urllib.error
from backlog_measurements import CONTRACT, compile_concept, row_from_concepts, decode
from backlog_store import load_head as load_public_head, publish as publish_public_head
from backlog_sources import Capture
from datetime import datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed
import boto3
from managed_secret import managed_secret  # audit 2026-09-08 INST-06: no literal credentials

REGION = "us-east-1"; BUCKET = "justhodl-dashboard-live"
OUT_KEY = "data/backlog.json"
FMP_KEY = managed_secret(('FMP_KEY', 'FMP_API_KEY'), ("/justhodl/fmp/api-key",))
UA = "JustHodl.AI research raafouis@gmail.com"
s3 = boto3.client("s3", region_name=REGION)

# Backlog-relevant groups are still tagged for context, but coverage is now the
# FULL universe (data/universe.json) — any name exposing RPO/contract-liability
# XBRL tags is captured, across mega/large/mid/small/micro.
SECTOR_GROUP = {
    "Technology": "Software/Semis", "Communication Services": "Cloud/Media",
    "Industrials": "Industrials", "Energy": "Energy", "Health Care": "Healthcare",
    "Consumer Cyclical": "Consumer", "Financial Services": "Financials",
}
# A small curated seed guarantees the marquee backlog names are always covered
# even if they're missing from the universe snapshot.
SEED = ["CRM","NOW","SNOW","DDOG","CRWD","ZS","NET","PANW","WDAY","MDB","OKTA","PLTR","S","FTNT",
        "MSFT","AMZN","GOOGL","META","IBM","ACN","NVDA","AMD","AVGO","KLAC","AMAT","LRCX","MU","ON","MCHP","ADI","MRVL",
        "LMT","NOC","RTX","GD","LHX","HII","LDOS","BAH","KTOS","AVAV","CW","MRCY",
        "BA","GE","HON","TDG","HEI","HWM","TXT","CAT","DE","CMI","PCAR","ETN","EMR","ROK","PH","VRT","PWR","GNRC",
        "SLB","HAL","BKR","FTI","NOV"]

RPO_TAGS = ["RevenueRemainingPerformanceObligation"]
EPS_TAGS = ["EarningsPerShareDiluted", "EarningsPerShareBasic"]
DEF_TAGS = ["ContractWithCustomerLiability", "ContractWithCustomerLiabilityCurrent",
            "DeferredRevenueCurrent", "ContractWithCustomerLiabilityNoncurrent"]


def http_json(url, t=15):
    try:
        req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept-Encoding": "gzip, deflate"})
        with urllib.request.urlopen(req, timeout=t) as r:
            raw = r.read()
            if r.headers.get("Content-Encoding") == "gzip":
                import gzip; raw = gzip.decompress(raw)
            return decode(raw.decode('utf-8'))
    except urllib.error.HTTPError as exc:
        if exc.code == 404 and url.startswith("https://data.sec.gov/api/xbrl/companyconcept/"):
            return {"_source_status": 404}
        return None
    except Exception:
        return None


def read_json(key, default=None):
    try:
        return decode(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
    except Exception as exc:
        if str(getattr(exc, 'response', {}).get('Error', {}).get('Code')) in ('404', 'NoSuchKey'):
            return default
        raise


def load_cik_map(fetch=None):
    url = "https://www.sec.gov/files/company_tickers.json"
    d = fetch(url)[0] if fetch else http_json(url)
    out = {}
    if isinstance(d, dict):
        for v in d.values():
            t = (v.get("ticker") or "").upper()
            if t:
                out[t] = str(v.get("cik_str")).zfill(10)
    return out


def _legacy_concept_series(cik, tag):
    """Return time-ordered USD values for a us-gaap concept."""
    d = http_json(f"https://data.sec.gov/api/xbrl/companyconcept/CIK{cik}/us-gaap/{tag}.json")
    if not d:
        return []
    units = (lambda U: (U.get("USD") or U.get("USD/shares") or (list(U.values())[0] if U else [])))((d.get("units") or {}))
    rows = []
    for u in units:
        v = u.get("val"); end = u.get("end")
        if v is None or not end:
            continue
        rows.append({"end": end, "val": float(v), "fp": u.get("fp"),
                     "form": u.get("form"), "filed": u.get("filed")})
    rows.sort(key=lambda x: x["end"])
    # dedupe by end date keeping last
    seen = {}
    for r in rows:
        seen[r["end"]] = r
    return sorted(seen.values(), key=lambda x: x["end"])


def _legacy_first_series(cik, tags):
    for tag in tags:
        s = concept_series(cik, tag)
        if len(s) >= 2:
            return tag, s
    return None, []


def fetch_fmp(sym, ep, fetch=None):
    sep = "&" if "?" in ep else "?"
    url = f"https://financialmodelingprep.com/stable/{ep}{sep}symbol={sym}&apikey={FMP_KEY}"
    d, attempt = fetch(url) if fetch else (http_json(url), None)
    value = d if isinstance(d, (list, dict)) else None
    return (value, attempt) if fetch else value


def pct(cur, prev):
    if prev and prev != 0:
        return round((cur / prev - 1) * 100, 1)
    return None


def _legacy_analyze(sym, cik_map, meta):
    cik = cik_map.get(sym)
    if not cik:
        return None
    rpo_tag, rpo = first_series(cik, RPO_TAGS)
    def_tag, defr = first_series(cik, DEF_TAGS)
    _et, epss = first_series(cik, EPS_TAGS)
    if not rpo and not defr:
        return None   # no backlog disclosure → skip (this is the natural filter)
    m = meta.get(sym, {})
    rec = {"ticker": sym, "sector": m.get("sector"), "cap_bucket": m.get("cap_bucket"),
           "group": SECTOR_GROUP.get(m.get("sector"), m.get("sector")), "cik": cik}
    if epss:
        ev = epss[-1]["val"]
        rec["eps"] = ev
        if len(epss) >= 2 and epss[-2]["val"] > 0:
            rec["eps_qoq"] = pct(ev, epss[-2]["val"])
        if len(epss) >= 5 and epss[-5]["val"] > 0:
            rec["eps_yoy"] = pct(ev, epss[-5]["val"])
        rec["eps_asof"] = epss[-1].get("end")
    if rpo:
        latest = rpo[-1]["val"]
        rec["rpo"] = latest
        rec["rpo_qoq"] = pct(latest, rpo[-2]["val"]) if len(rpo) >= 2 else None
        rec["rpo_yoy"] = pct(latest, rpo[-5]["val"]) if len(rpo) >= 5 else None
        rec["rpo_tag"] = rpo_tag
        rec["rpo_asof"] = rpo[-1].get("end")      # period the figure covers
        rec["rpo_filed"] = rpo[-1].get("filed")   # when it became public
        rec["rpo_form"] = rpo[-1].get("form")
    if defr:
        rec["deferred_rev"] = defr[-1]["val"]
        rec["deferred_asof"] = defr[-1].get("end")
        rec["deferred_filed"] = defr[-1].get("filed")
        rec["deferred_qoq"] = pct(defr[-1]["val"], defr[-2]["val"]) if len(defr) >= 2 else None
        rec["deferred_yoy"] = pct(defr[-1]["val"], defr[-5]["val"]) if len(defr) >= 5 else None
        if len(defr) >= 3:
            q1 = pct(defr[-1]["val"], defr[-2]["val"]); q0 = pct(defr[-2]["val"], defr[-3]["val"])
            rec["deferred_accelerating"] = (q1 is not None and q0 is not None and q1 > q0)
    # Only enrich (extra FMP calls) names that actually disclose backlog → keeps
    # the run fast even across the full universe.
    try:
        q = fetch_fmp(sym, "income-statement?period=quarter&limit=6")
        if isinstance(q, list) and len(q) >= 5:
            qs = sorted(q, key=lambda r: r.get("date", ""))
            rev_now = qs[-1].get("revenue"); rev_yoy = qs[-5].get("revenue")
            rec["rev_yoy"] = pct(rev_now, rev_yoy) if (rev_now and rev_yoy) else None
        prof = fetch_fmp(sym, "key-metrics-ttm")
        ev = None
        if isinstance(prof, list) and prof:
            ev = prof[0].get("enterpriseValueTTM") or prof[0].get("enterpriseValue")
        if ev and rec.get("rpo"):
            rec["ev_to_rpo"] = round(ev / rec["rpo"], 2)
    except Exception:
        pass
    if rec.get("rpo_yoy") is not None and rec.get("rev_yoy") is not None:
        rec["rpo_minus_rev_growth"] = round(rec["rpo_yoy"] - rec["rev_yoy"], 1)
        rec["demand_accelerating"] = rec["rpo_yoy"] > rec["rev_yoy"] + 5
    return rec


def concept_series(cik, tag, fetch=None):
    url = f"https://data.sec.gov/api/xbrl/companyconcept/CIK{cik}/us-gaap/{tag}.json"
    payload, attempt = fetch(url) if fetch else (http_json(url), None)
    if payload is None:
        raise ValueError("Concept acquisition unavailable; never cache as absent")
    result = compile_concept(payload, cik, tag, datetime.now(timezone.utc).date().isoformat())
    # Preserve the existing request stopping rule without using its preferred
    # unit or input order to select a measurement. This cannot expand fallbacks.
    units = payload.get('units') or {}
    received = units.get('USD') or units.get('USD/shares') or next(iter(units.values()), [])
    ends = set()
    for row in received:
        if row.get('val') is not None and row.get('end'):
            float(row['val'])  # Original malformed numeric response failed here.
            ends.add(row['end'])
    result['legacy_request_stop_count'] = len(ends)
    if attempt is not None: result['source_attempt'] = attempt
    return result


def first_series(cik, tags, fetch=None):
    attempted = []
    for tag in tags:
        result = concept_series(cik, tag, fetch=fetch)
        if result['legacy_request_stop_count'] >= 2:
            result['alternate_concepts'] = attempted
            return tag, result
        attempted.append(result)
    return None, {'latest': None, 'observations': [], 'alternate_concepts': attempted,
                  'status': 'no_reviewed_concept_with_two_observations', 'qoq': None, 'yoy': None}


def analyze(sym, cik_map, meta, fetch=None):
    cik = cik_map.get(sym)
    if not cik: return None
    rpo_tag, rpo = first_series(cik, RPO_TAGS, fetch=fetch)
    deferred_tag, deferred = first_series(cik, DEF_TAGS, fetch=fetch)
    _, eps = first_series(cik, EPS_TAGS, fetch=fetch)
    def observed(concept):
        return bool(concept.get('observations')) or any(observed(c) for c in concept.get('alternate_concepts', []))
    if not observed(rpo) and not observed(deferred): return None
    m = meta.get(sym, {})
    rec = row_from_concepts(sym, cik, {'sector': m.get('sector'), 'cap_bucket': m.get('cap_bucket'),
        'group': SECTOR_GROUP.get(m.get('sector'), m.get('sector'))}, {'rpo': rpo, 'deferred': deferred, 'eps': eps})
    # Keep the two existing enrichments and every received row. Cross-source
    # currencies/periods and provider-normalized durations are not verified.
    enrich = bool(rpo_tag or deferred_tag)
    def enrichment(ep):
        if not enrich: return None, None
        return fetch_fmp(sym, ep, fetch=fetch) if fetch else (fetch_fmp(sym, ep), None)
    income, income_source = enrichment("income-statement?period=quarter&limit=6")
    metrics, metrics_source = enrichment("key-metrics-ttm")
    rec['provider_enrichment'] = {
        'income_statement': income,
        'key_metrics_ttm': metrics,
        'ratios_qualified': False, 'provider_originals_replayed': False}
    if fetch:
        rec['provider_enrichment']['source_attempts'] = {'income_statement': income_source, 'key_metrics_ttm': metrics_source}
    return rec


def qualify_carried(row):
    if not isinstance(row, dict): raise ValueError("Whole prior research row required")
    if row.get('measurement_contract') == CONTRACT: return row
    result = dict(row)
    result['legacy_unverified_original'] = (row['legacy_unverified_original']
        if row.get('quality', {}).get('status') == 'legacy_measurements_unverified'
        and isinstance(row.get('legacy_unverified_original'), dict) else dict(row))
    for field in ('rpo', 'rpo_qoq', 'rpo_yoy', 'deferred_rev', 'deferred_qoq', 'deferred_yoy',
                  'eps', 'eps_qoq', 'eps_yoy', 'rev_yoy', 'ev_to_rpo', 'rpo_minus_rev_growth',
                  'demand_accelerating', 'deferred_accelerating'):
        result[field] = None
    result.update(call=None, calls_eligible=False, forecast_qualified=False, sizing_eligible=False,
                  quality={'status': 'legacy_measurements_unverified', 'provider_originals_replayed': False})
    return result


def _capdist(rows):
    out = {}
    for r in rows:
        cb = r.get("cap_bucket") or "?"
        out[cb] = out.get(cb, 0) + 1
    return out


def lambda_handler(event=None, context=None):
    t0 = time.time()
    capture = Capture(s3, BUCKET, UA, FMP_KEY)
    cik_map = load_cik_map(fetch=capture.acquire)
    # Full universe (all caps) restricted to backlog-relevant SECTORS (where
    # RPO/contract-liability tags actually exist), SEED first, plus a persistent
    # coverage cache so confirmed-empty names are skipped on future runs — this
    # converges to full relevant-universe coverage over daily runs without
    # exceeding SEC's ~10 req/s rate limit in a single invocation.
    BACKLOG_SECTORS = {"Technology", "Communication Services", "Industrials",
                       "Energy", "Health Care", "Healthcare", "Consumer Cyclical"}
    cache = read_json("data/backlog-coverage-cache.json") or {"has_backlog": [], "no_backlog": []}
    has_set = set(cache.get("has_backlog", []))
    no_set = set(cache.get("no_backlog", []))
    uni = read_json("data/universe.json") or {}
    meta = {}
    for s in (uni.get("stocks") or []):
        tk = (s.get("symbol") or "").upper()
        if tk:
            meta[tk] = {"sector": s.get("sector"), "cap_bucket": s.get("cap_bucket")}
    for tk in SEED:
        meta.setdefault(tk, {"sector": None, "cap_bucket": None})
    # candidate order: SEED → known-has-backlog → relevant-sector unknowns
    relevant = [t for t, m in meta.items()
                if (m.get("sector") in BACKLOG_SECTORS or t in SEED) and t in cik_map]
    seed_first = [t for t in SEED if t in cik_map]
    known = [t for t in relevant if t in has_set and t not in seed_first]
    unknown = [t for t in relevant if t not in has_set and t not in no_set and t not in seed_first]
    # cap the per-run workload so we finish inside the timeout; unknowns fill in
    # over successive days.
    candidates = seed_first + known + unknown[:600]
    print(f"[backlog] candidates {len(candidates)} (seed {len(seed_first)}, known {len(known)}, new {min(600,len(unknown))})")
    results = []
    new_has, new_no = set(), set()
    with ThreadPoolExecutor(max_workers=12) as ex:
        futs = {ex.submit(analyze, s, cik_map, meta, fetch=capture.acquire): s for s in candidates}
        for f in as_completed(futs):
            sym = futs[f]
            try:
                r = f.result()
                if r:
                    results.append(r); new_has.add(sym)
                else:
                    pass  # No negative evidence from missing or unavailable concept responses.
            except Exception:
                pass
    provider_sources = capture.finish()
    if not results:
        return {"statusCode": 503, "body": json.dumps({"ok": False, "kept_prior": True,
                "reason": "no_usable_concept_observations"})}
    # update coverage cache — throttle-safe:
    #  • never demote a known-has-backlog name to no_backlog (transient empties)
    #  • if we captured far fewer than the known-has set, the run was likely
    #    SEC-rate-limited — do NOT overwrite the cache (avoid poisoning it).
    expected_known = len(known) + len(seed_first)
    throttled = expected_known > 10 and len(new_has) < 0.3 * expected_known
    if not throttled:
        merged_has = has_set | new_has
        merged_no = (no_set | new_no) - merged_has   # has always wins
        cache = {"has_backlog": sorted(merged_has), "no_backlog": sorted(merged_no)}
    else:
        print(f"[backlog] suspected SEC throttle ({len(new_has)}/{expected_known}) — cache NOT updated")
    # if THIS run was throttled, keep the prior good output instead of clobbering
    if throttled and len(results) < 10:
        prev = read_json(OUT_KEY)
        if prev and prev.get("n_covered", 0) > len(results):
            print("[backlog] throttled run — preserving prior output")
            return {"statusCode": 200, "body": json.dumps({"ok": True, "throttled": True,
                                                             "kept_prior": prev.get("n_covered")})}

    accelerating = sorted([r for r in results if r.get("demand_accelerating") or r.get("deferred_accelerating")],
                          key=lambda r: -(r.get("rpo_minus_rev_growth") or r.get("deferred_yoy") or 0))[:30]
    cheap_vs_backlog = sorted([r for r in results if r.get("ev_to_rpo") is not None],
                              key=lambda r: r.get("ev_to_rpo"))[:25]

    # ── PERSISTENT LEDGER (ops 3710) ────────────────────────────────────────
    # Each run walks a SLICE of the universe and this engine published only that
    # slice, so data/backlog.json churned instead of converging. Two invokes
    # minutes apart returned entirely different books (ZS/PLTR/DDOG/CRWD, then
    # CETX/OLOX/TPET). Merge the slice into a standing ledger so coverage
    # actually accumulates, and prune anything not re-verified in 60 days so it
    # cannot go stale silently.
    _now = datetime.now(timezone.utc).isoformat()
    prior_packet,prior_raw,prior_etag=load_public_head(s3,BUCKET)
    _prev = prior_packet["by_ticker"] if prior_packet is not None else {}
    ledger = {k: qualify_carried(v) for k, v in _prev.items()}
    for _r in results:
        _r["refreshed_at"] = _now
        ledger[_r["ticker"]] = _r
    # Preserve all prior observations; each row retains its own refresh/observation dates.
    print(f"[backlog] ledger {len(_prev)} + slice {len(results)} -> {len(ledger)}")

    out = {
        "engine": "backlog", "version": "1.3.1", "max_age_days_for_growth": 200, "measurement_contract": CONTRACT,
        "call": None, "calls_eligible": False, "forecast_qualified": False, "sizing_eligible": False,
        "quality": {"status": "partial", "provider_originals_replayed": False,
                    "point_in_time_availability_verified": False,
                    "legacy_negative_cache_unverified_count": len(no_set)},
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "duration_s": round(time.time() - t0, 1),
        "provider_sources": provider_sources,
        "n_covered": len(results),
        "cap_distribution": _capdist(results),
        "by_ticker": ledger,
        "accelerating": accelerating,
        "cheap_vs_backlog": cheap_vs_backlog,
        "method": ("SEC concept observations retain unit, start/end, filing date, accession and received values. "
                   "Only exact calendar period pairs supply descriptive growth. Annual EPS is not QoQ; "
                   "mixed durations and conflicting latest facts abstain. Revenue/EV ratios and acceleration "
                   "remain unavailable pending aligned source originals. No predictive lead is established."),
        "sources": {"backlog": "SEC XBRL (data.sec.gov)", "revenue/EV": "FMP"},
        "ledger_size": len(ledger),
        "slice_this_run": len(results),
    }
    archive=publish_public_head(s3,BUCKET,out,prior_raw,prior_etag)
    if not throttled:
        try:
            s3.put_object(Bucket=BUCKET, Key="data/backlog-coverage-cache.json",
                          Body=json.dumps(cache, allow_nan=False).encode(), ContentType="application/json")
        except Exception:
            print('[backlog] research published; coverage cache write failed')
    print(f"[backlog] DONE {round(time.time()-t0,1)}s — {len(results)} covered, "
          f"{len(accelerating)} accelerating")
    return {"statusCode": 200, "body": json.dumps({"ok": True, "covered": len(results),
                                                     "accelerating": len(accelerating),"archive":archive})}

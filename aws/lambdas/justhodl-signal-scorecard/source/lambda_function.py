"""Signal scorecard: verified price lineage with explicit research permissions.

Legacy outcomes are retained in the ledger and counted as unverified, not misses.
Scored returns require matching instrument/currency, source evidence, dated entry
and exit marks, compatible adjustment vintages and an explicit recorded direction.
The full table is scanned; the former 100k truncation is removed.

Raw overlapping observations do not establish independent out-of-sample edge.
Diagnostics remain visible; promotion, alpha authority and sizing stay disabled
until a prospective validation protocol and effective sample have been established.
Wilson-based demotion diagnostics use the upper, not the lower, confidence bound.
"""

try:  # bank-first Polygon (aws/shared/polygon_bankfirst): /v2/aggs daily bars answered from the warehouse when complete, else live
    from polygon_bankfirst import install as _polygon_bankfirst_install
    _polygon_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass

try:  # bank-first FMP (aws/shared/fmp_bankfirst): /stable answered from the warehouse banks when fresh, else live
    from fmp_bankfirst import install as _fmp_bankfirst_install
    _fmp_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass
import hashlib, json, os, time, math
from datetime import datetime, timezone
from urllib import request
import boto3
from boto3.dynamodb.conditions import Attr
from managed_secret import managed_secret  # audit 2026-09-08 INST-06: no literal credentials
from outcome_integrity import assess_outcome, finite
from outcome_price_evidence import PriceEvidenceVerifier, CONTRACT as PRICE_EVIDENCE_CONTRACT
import grade_ledger

S3_BUCKET = "justhodl-dashboard-live"
S3_KEY = "data/signal-scorecard.json"
OUTCOMES_TABLE = "justhodl-outcomes"
SSM_PARAM = "/justhodl/calibration/scorecard"

TELEGRAM_TOKEN = os.environ.get("TELEGRAM_TOKEN", "")
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")

MIN_SAMPLE = 15        # below this many SCORED outcomes -> INSUFFICIENT
DEPRECATE_N = 25       # need this many scored outcomes before we kill a signal
PROMOTE_LB = 0.57      # Wilson LB to earn PROMOTED
DEPRECATE_LB = 0.45    # legacy config name; applied to the UPPER interval bound

# ── Alpha attribution (benchmark-relative edge) ──
# Directional hit-rate rewards beta in a melt-up. The honest edge of an engine
# is the forward EXCESS return of its picks over SPY. We compute it from the
# prices already stored on every outcome row + a SPY daily-history lookup, so
# the entire historical ledger becomes alpha-gradable with no migration.
BENCH = "SPY"
MIN_ALPHA_N = 20       # min scored excess observations to test an engine for alpha
FDR_Q = 0.10           # Benjamini-Hochberg false-discovery rate across engines
COST_RT_PCT = 0.30     # assumed round-trip transaction cost per pick (spread+slippage), %
ALPHA_SSM_PARAM = "/justhodl/calibration/alpha"
ALPHA_S3_KEY = "data/engine-alpha.json"

# predicted_dir buckets — a prediction only scores if it made a directional call
UP_DIRS = {"UP", "OUTPERFORM", "LONG", "BULLISH"}
DOWN_DIRS = {"DOWN", "UNDERPERFORM", "SHORT", "BEARISH"}
DIRECTIONAL = UP_DIRS | DOWN_DIRS

MULTIPLIER = {"PROMOTED": 1.25, "ACTIVE": 1.0, "INSUFFICIENT": 1.0, "DEPRECATED": 0.0}

s3 = boto3.client("s3", region_name="us-east-1")
ddb = boto3.resource("dynamodb", region_name="us-east-1")
ssm = boto3.client("ssm", region_name="us-east-1")


def maybe_telegram(msg):
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        print(f"[tg] no creds: {msg[:80]}")
        return
    try:
        body = json.dumps({"chat_id": TELEGRAM_CHAT_ID, "text": msg,
                            "parse_mode": "HTML", "disable_web_page_preview": True}).encode("utf-8")
        req = request.Request(f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage",
                               data=body, headers={"Content-Type": "application/json"})
        request.urlopen(req, timeout=10).read()
    except Exception as e:
        print(f"[tg] err: {e}")


def wilson_lower(hits, n, z=1.96):
    """Wilson score interval lower bound — confidence-adjusted hit rate."""
    if n == 0:
        return 0.0
    p = hits / n
    denom = 1 + z * z / n
    centre = p + z * z / (2 * n)
    margin = z * math.sqrt((p * (1 - p) + z * z / (4 * n)) / n)
    return max(0.0, (centre - margin) / denom)


def norm_sf(z):
    """One-sided upper-tail of the standard normal (survival function)."""
    return 0.5 * math.erfc(z / math.sqrt(2.0))


def bh_fdr(pairs, q=FDR_Q):
    """Benjamini-Hochberg. pairs = [(key, p_value), ...].
    Returns the set of keys whose null is rejected controlling FDR at q."""
    m = len(pairs)
    if m == 0:
        return set()
    ordered = sorted(pairs, key=lambda kv: kv[1])
    k_max = 0
    for i, (_, p) in enumerate(ordered, start=1):
        if p <= (i / m) * q:
            k_max = i
    return {ordered[i][0] for i in range(k_max)}


def alpha_stats(excess):
    """Distribution of forward excess returns (%, vs SPY) -> edge statistics.
    Returns dict or None if too few observations."""
    n = len(excess)
    if n < MIN_ALPHA_N:
        return None
    mean = sum(excess) / n
    var = sum((x - mean) ** 2 for x in excess) / (n - 1) if n > 1 else 0.0
    sd = math.sqrt(var)
    hit = sum(1 for x in excess if x > 0) / n   # share of picks that beat SPY
    if sd < 1e-9:
        # no spread at all (rounding dust): a t-value or p-value would be a division by zero, not evidence
        return {"alpha_n": n, "alpha_mean_excess_pct": round(mean, 3), "alpha_sd_pct": 0.0, "alpha_t_stat": None,
                "info_ratio": None, "alpha_hit_rate": round(hit, 3), "alpha_p_value": None}
    se = sd / math.sqrt(n)
    t = mean / se
    ir = mean / sd                              # per-observation information ratio
    p_one = norm_sf(t) if t > 0 else (1.0 - norm_sf(-t))  # H1: mean > 0
    return {"alpha_n": n, "alpha_mean_excess_pct": round(mean, 3),
            "alpha_sd_pct": round(sd, 3), "alpha_t_stat": round(t, 2),
            "info_ratio": round(ir, 3), "alpha_hit_rate": round(hit, 3),
            "alpha_p_value": round(p_one, 5)}


def separate_periods(days, span):
    """How many windows of `span` days fit side by side among the days calls were made: calls that share one stretch of
    market are one test, however many there are."""
    n, last = 0, None
    for d in sorted(days):
        o = _day_number(d)
        if o is not None and (last is None or o - last >= max(1, span)):
            n, last = n + 1, o
    return n


def record_periods(windows):
    """Separate periods behind the whole record: those of its longest window with at least half as many checks as its
    fullest one. Short windows of the same calls would count one stretch of market several times."""
    full = max((w["n"] for w in windows.values()), default=0)
    main = [(_span(k), w["n_separate_periods"]) for k, w in windows.items() if w["n"] * 2 >= full]
    return max(main)[1] if main else 0


def _day_number(day):
    try:
        return datetime.fromisoformat(str(day)[:10]).toordinal()
    except ValueError:
        return None


def lately(checked, today):
    """Hit rate of the checks whose closing price falls in the last 30, 60 and 90 days."""
    out = {}
    for d in (30, 60, 90):
        c = [ok for day, ok in checked if today - day <= d]
        out[str(d)] = {"n": len(c), "hit_rate": round(sum(c) / len(c), 4) if c else None}
    return out


def _span(window_key):
    tail = str(window_key).rsplit("_", 1)[-1]
    return int(tail) if tail.isdigit() else 1


def mark_same_records(scorecard, calls):
    """Several names can hold one and the same set of calls (same instrument, day, direction and window). Each such row
    names the others and one of them is the record; the rest are copies of it, not further evidence."""
    groups = {}
    for r in scorecard:
        r["same_record_as"], r["is_copy_of"] = [], None
        c = calls.get(r["signal_type"])
        if c:
            key = hashlib.sha256(json.dumps(sorted(c)).encode()).hexdigest()
            groups.setdefault(key, []).append(r)
    for g in groups.values():
        names = sorted(r["signal_type"] for r in g)
        for r in g:
            r["same_record_as"] = [n for n in names if n != r["signal_type"]]
            r["is_copy_of"] = names[0] if r["signal_type"] != names[0] else None
    return sum(len(g) - 1 for g in groups.values())


def _spy_history():
    """SPY daily closes -> {YYYY-MM-DD: close} over ~420 days. FMP /stable/ then Polygon."""
    import datetime as _dt
    start = (datetime.now(timezone.utc) - _dt.timedelta(days=430)).strftime("%Y-%m-%d")
    out = {}
    fmp = managed_secret(('FMP_KEY', 'FMP_API_KEY'), ("/justhodl/fmp/api-key",))
    try:
        u = (f"https://financialmodelingprep.com/stable/historical-price-eod/full"
             f"?symbol={BENCH}&from={start}&apikey={fmp}")
        d = json.loads(request.urlopen(request.Request(u, headers={"User-Agent": "jh-sc"}), timeout=25).read())
        rows = d if isinstance(d, list) else d.get("historical", [])
        for r in rows:
            dt, c = r.get("date"), r.get("adjClose", r.get("close"))
            if dt and c is not None:
                out[str(dt)[:10]] = float(c)
    except Exception as e:
        print(f"[scorecard] FMP SPY history failed: {e}")
    if len(out) < 30:
        try:
            pk = managed_secret(('POLYGON_KEY', 'POLYGON_API_KEY', 'POLY_KEY'), ("/justhodl/polygon/api-key",))
            today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
            u = (f"https://api.polygon.io/v2/aggs/ticker/{BENCH}/range/1/day/{start}/{today}"
                 f"?adjusted=true&sort=asc&limit=500&apiKey={pk}")
            d = json.loads(request.urlopen(request.Request(u, headers={"User-Agent": "jh-sc"}), timeout=25).read())
            for r in (d.get("results") or []):
                dt = datetime.fromtimestamp(r["t"] / 1000, timezone.utc).strftime("%Y-%m-%d")
                out[dt] = float(r["c"])
        except Exception as e:
            print(f"[scorecard] Polygon SPY history failed: {e}")
    print(f"[scorecard] SPY history points: {len(out)}")
    return out


def _spy_on(hist, iso):
    """SPY close on the date of an ISO timestamp; walk back up to 6 days to the
    nearest prior trading day."""
    if not iso:
        return None
    import datetime as _dt
    try:
        d = datetime.fromisoformat(str(iso).replace("Z", "+00:00")).date()
    except Exception:
        try:
            d = _dt.date.fromisoformat(str(iso)[:10])
        except Exception:
            return None
    for _ in range(7):
        k = d.isoformat()
        if k in hist:
            return hist[k]
        d -= _dt.timedelta(days=1)
    return None


def num(v):
    """Return float(v) or None if v is not a real number."""
    return finite(v)


def predicted_dir(o):
    """Normalised predicted direction; '' when no directional call was made."""
    pd = (o.get("predicted_dir") or o.get("predicted_direction") or "").strip().upper()
    return pd if pd in DIRECTIONAL else ""


def classify(o, pd, assessment=None):
    """Decide how an outcome should be treated. Returns (state, correct).

    state ∈ {legacy, unresolved, scored}; correct is bool only when scored.
    Correctness is DERIVED from ground truth, not read from the stored flag.
    """
    # 1 — legacy: explicitly flagged pre-baseline records, never validly scored
    if o.get("is_legacy") or o.get("legacy_reason"):
        return "legacy", None

    assessment = assessment or assess_outcome(o)
    if not assessment['verified']:
        return "quarantined", None

    oc = o.get("outcome") or {}
    up_pred = pd in UP_DIRS

    # 2 — relative outcome (benchmark-relative signals e.g. screener_top_pick)
    er = assessment['excess_return'] if assessment['relative'] else None
    if er is not None:
        if er == 0.0:
            return "unresolved", None        # no measurable relative move
        correct = (er > 0) if up_pred else (er < 0)
        return "scored", correct

    # 3 — absolute outcome: needs a real realised direction
    rp = assessment['return_pct']
    # Direction comes from the verified marks, never the stored direction flag.
    if rp is not None and rp != 0.0:
        correct = (rp > 0) if up_pred else (rp < 0)
        return "scored", correct

    return "unresolved", None


def grade_for(lb, n_scored):
    if n_scored < MIN_SAMPLE:
        return "—"
    if lb >= 0.60:
        return "A"
    if lb >= 0.53:
        return "B"
    if lb >= 0.47:
        return "C"
    if lb >= 0.40:
        return "D"
    return "F"


def status_for(lb, n_scored, ub=None):
    """Status is decided on the SCORED sample only."""
    if n_scored < MIN_SAMPLE:
        return "INSUFFICIENT"          # cannot grade -> no penalty, no boost
    if lb >= PROMOTE_LB:
        return "PROMOTED"
    if ub is not None and ub < DEPRECATE_LB and n_scored >= DEPRECATE_N:
        return "DEPRECATED"            # entire interval is below the threshold
    return "ACTIVE"


def ledger_outcomes():
    """Every window of the grade ledger (data/signal-grades/ledger.json.gz), rebuilt daily by the outcome checker from
    dated bank closes. Graded rows come back as outcome rows with re-verifiable marks; refused rows carry their reason.
    A missing ledger is an error, never an empty scorecard."""
    doc, rows = grade_ledger.load(s3, S3_BUCKET)
    if not rows:
        raise RuntimeError("grade ledger missing or unreadable; refusing to publish a scorecard")
    LEDGER_META.update({k: doc.get(k) for k in ("generated_at", "calendar_last_session", "signals_scanned", "contract")})
    LEDGER_META["n_rows"] = len(rows)
    if LEDGER_PRELOAD:
        # read every graded instrument's bank series up front, in parallel, instead of one by one inside verification
        syms = set()
        for r in rows:
            if r[grade_ledger.IDX["status"]] == "graded" and r[grade_ledger.IDX["kind"]] != "crypto":
                syms.add(r[grade_ledger.IDX["symbol"]])
                if r[grade_ledger.IDX["bench"]]:
                    syms.add(r[grade_ledger.IDX["bench"]])
        t0 = time.time()
        LEDGER_PRELOAD[0](sorted(s for s in syms if s))
        print(f"[signal-scorecard] preloaded {len(syms)} bank series in {time.time() - t0:.1f}s")
    for r in rows:
        yield grade_ledger.materialize(r)


LEDGER_META = {}
LEDGER_PRELOAD = []


def scan_outcomes():
    """Stream the entire table without materializing it or truncating at 100k."""
    table = ddb.Table(OUTCOMES_TABLE)
    kwargs = {}
    while True:
        resp = table.scan(**kwargs)
        yield from resp.get("Items", [])
        lek = resp.get("LastEvaluatedKey")
        if not lek:
            break
        kwargs["ExclusiveStartKey"] = lek
        # Never silently truncate the ledger (already more than 200k rows).
        # A runtime failure must not publish a partial score.


# ---------------------------------------------------------------------
# ops 4246: SSM Standard-tier parameters cap at 4,096 characters. The
# enforcement map outgrew that, PutParameter began returning
# ValidationException, and because the write was wrapped in a bare
# try/except that only PRINTED, the function kept returning success
# while the map every downstream consumer reads — the calibrator,
# best-setups, master-ranker — silently froze at its last good value.
#
# A stale map that looks fresh is worse than a crash: a crash gets
# noticed. So this helper does three things the old code did not.
#   1. Intelligent-Tiering: AWS promotes the parameter to Advanced only
#      if it actually exceeds 4KB, so there is no standing cost for the
#      parameters that stay small.
#   2. Above the 8KB Advanced ceiling it writes the payload to S3 and
#      stores a POINTER, so growth can never silently truncate truth.
#   3. Failures are RETURNED, not printed, and surface in the published
#      artifact where the contract gate and integrity board can see them.
# ---------------------------------------------------------------------
def _ssm_put_large(ssm_client, s3_client, bucket, name, payload,
                   s3_fallback_key):
    body = json.dumps(payload, default=str)
    size = len(body.encode("utf-8"))
    try:
        if size > 8000:
            s3_client.put_object(Bucket=bucket, Key=s3_fallback_key,
                                 Body=body.encode("utf-8"),
                                 ContentType="application/json")
            ptr = json.dumps({"_pointer": "s3://%s/%s" % (bucket,
                                                          s3_fallback_key),
                              "bytes": size,
                              "updated_at": payload.get("updated_at")})
            ssm_client.put_parameter(Name=name, Type="String",
                                     Overwrite=True,
                                     Tier="Intelligent-Tiering", Value=ptr)
            return {"ok": True, "mode": "s3_pointer", "bytes": size}
        ssm_client.put_parameter(Name=name, Type="String", Overwrite=True,
                                 Tier="Intelligent-Tiering", Value=body)
        return {"ok": True, "mode": "inline", "bytes": size}
    except Exception as e:
        return {"ok": False, "error": str(e)[:160], "bytes": size,
                "param": name}


def lambda_handler(event, context):
    t0 = time.time()
    event = event or {}
    print(f"[signal-scorecard] starting {datetime.now(timezone.utc).isoformat()}")

    price_evidence = PriceEvidenceVerifier(s3, S3_BUCKET)
    LEDGER_PRELOAD[:] = [price_evidence.preload_bank] if hasattr(price_evidence, "preload_bank") else []
    outcomes = ledger_outcomes()
    scanned = 0

    # Benchmark returns come from paired recorded marks, never a history lookup
    # joined to logged_at / processing-time checked_at.

    # group by signal_type, classifying every outcome
    by_sig = {}
    for o in outcomes:
        scanned += 1
        st = o.get("signal_type")
        if not st:
            continue
        g = by_sig.setdefault(st, {"n": 0, "n_neutral": 0, "n_legacy": 0,
                                   "n_unresolved": 0, "n_quarantined": 0, "quarantine_reasons": {}, "n_scored": 0, "hits": 0,
                                   "stored_agree": 0, "rets": [], "excess": [], "windows": {},
                                   "by_regime": {}, "calls": [], "n_up": 0, "n_self": 0, "checked": []})
        g["n"] += 1
        pd = predicted_dir(o)
        if not pd:
            g["n_neutral"] += 1
            continue
        if o.get("grade_status") == "unscoreable":
            # refused by the grader (no bank history, ambiguous split, no direction ...): counted, never a miss
            g["n_quarantined"] += 1
            reason = "ungraded_" + str(o.get("grade_reason"))
            g['quarantine_reasons'][reason] = g['quarantine_reasons'].get(reason, 0) + 1
            continue

        assessment = assess_outcome(o, evidence_verifier=price_evidence)
        state, correct = classify(o, pd, assessment)
        if state == "legacy":
            g["n_legacy"] += 1
            continue
        if state == "unresolved":
            g["n_unresolved"] += 1
            continue
        if state == "quarantined":
            g["n_quarantined"] += 1
            for reason in assessment['reasons']:
                g['quarantine_reasons'][reason] = g['quarantine_reasons'].get(reason, 0) + 1
            continue

        # state == "scored"
        g["n_scored"] += 1
        if correct:
            g["hits"] += 1
        # integrity check vs the stored flag
        stored = o.get("correct")
        if isinstance(stored, bool) or stored in (0, 1):
            if bool(stored) == bool(correct):
                g["stored_agree"] += 1
        oc = o.get("outcome") or {}
        r = assessment['return_pct']
        if r is None:
            r = assessment['excess_return']
        if r is not None:
            g["rets"].append(r)

        # ── benchmark-relative excess (alpha) ──────────────────────────────
        # excess = asset_return - SPY_return over the SAME window, computed from
        # the prices already stored on the outcome row. Signed by the call so a
        # correct short scores positive alpha too.
        sx = None
        ex = assessment['excess_return']
        benchmark_id = ((oc.get('entry_marks') or {}).get('benchmark') or {}).get('instrument_id')
        asset_id = ((oc.get('entry_marks') or {}).get('asset') or {}).get('instrument_id')
        if ex is not None and asset_id == benchmark_id:
            g["n_self"] += 1          # a call on the S&P 500 itself has no excess over it: blank, not zero
        elif ex is not None and benchmark_id == 'equity:US:SPY':
            sx = ex if pd in UP_DIRS else -ex
            g["excess"].append(sx)
        wk = o.get("window_key") or "all"
        day = str(o.get("logged_at") or "")[:10]
        g["calls"].append("%s|%s|%s|%s" % (asset_id, day, wk, "U" if pd in UP_DIRS else "D"))
        g["n_up"] += pd in UP_DIRS
        checked = _day_number(((oc.get("marks") or {}).get("asset") or {}).get("observed_at"))
        if checked is not None:
            g["checked"].append((checked, bool(correct)))
        w = g["windows"].setdefault(wk, {"n": 0, "hits": 0, "days": set()})
        w["n"] += 1
        w["days"].add(day)
        if correct:
            w["hits"] += 1
        # regime-conditioned tally (institutional: edges are not stationary)
        rg = str(o.get("regime_at_log") or "UNKNOWN")
        rgd = g["by_regime"].setdefault(rg, {"n": 0, "hits": 0, "rets": [], "excess": []})
        rgd["n"] += 1
        if correct:
            rgd["hits"] += 1
        if r is not None:
            rgd["rets"].append(r)
        if sx is not None:
            rgd["excess"].append(sx)

    scorecard = []
    today = datetime.now(timezone.utc).toordinal()
    for st, g in by_sig.items():
        n_scored = g["n_scored"]
        hits = g["hits"]
        hit_rate = hits / n_scored if n_scored else 0.0
        lb = wilson_lower(hits, n_scored)
        ub = 1 - wilson_lower(n_scored - hits, n_scored) if n_scored else 1.0
        avg_ret = round(sum(g["rets"]) / len(g["rets"]), 2) if g["rets"] else None
        grade = grade_for(lb, n_scored)
        candidate_status = status_for(lb, n_scored, ub)
        # Overlapping windows are not independent out-of-sample trials.
        # Keep descriptive diagnostics, but do not grant weight changes.
        status = 'ACTIVE' if n_scored >= MIN_SAMPLE else 'INSUFFICIENT'
        agree = round(g["stored_agree"] / n_scored, 3) if n_scored else None
        astats = alpha_stats(g["excess"])
        # net-of-cost: subtract a round-trip transaction cost from every pick's
        # excess so "proven" alpha must survive trading frictions.
        astats_net = alpha_stats([x - COST_RT_PCT for x in g["excess"]])
        windows = {wk: {"n": w["n"],
                        "hit_rate": round(w["hits"] / w["n"], 3) if w["n"] else None,
                        "wilson_lb": round(wilson_lower(w["hits"], w["n"]), 3),
                        "n_separate_periods": separate_periods(w["days"], _span(wk))}
                   for wk, w in g["windows"].items()}
        call_days = sorted(set().union(*(w["days"] for w in g["windows"].values())) - {""}) if g["windows"] else []
        row = {
            "signal_type": st,
            "n_total": g["n"],
            "n_scored": n_scored,
            "n_neutral": g["n_neutral"],
            "n_legacy": g["n_legacy"],
            "n_unresolved": g["n_unresolved"],
            "n_quarantined": g['n_quarantined'],
            "quarantine_reasons": g['quarantine_reasons'],
            "hits": hits,
            "hit_rate": round(hit_rate, 3) if n_scored else None,
            "wilson_lb": round(lb, 3),
            "wilson_ub": round(ub, 3),
            "edge_vs_coinflip_pct": round((lb - 0.5) * 100, 1) if n_scored else None,
            "avg_return_pct": avg_ret,
            "stored_flag_agreement": agree,
            "grade": grade,
            "status": status,
            "descriptive_status": candidate_status,
            "validation_scope": "DESCRIPTIVE_VERIFIED_MARKS",
            "alpha_validation_scope": "NOT_OUT_OF_SAMPLE",
            "sizing_eligible": False,
            "promotion_eligible": False,
            "performance_multiplier": MULTIPLIER[status],
            # alpha (benchmark-relative) — populated when MIN_ALPHA_N met
            "alpha_status": "INSUFFICIENT",
            "alpha_n": (astats or {}).get("alpha_n", len(g["excess"])),
            "alpha_mean_excess_pct": (astats or {}).get("alpha_mean_excess_pct"),
            "alpha_t_stat": (astats or {}).get("alpha_t_stat"),
            "info_ratio": (astats or {}).get("info_ratio"),
            "alpha_hit_rate": (astats or {}).get("alpha_hit_rate"),
            "alpha_p_value": (astats or {}).get("alpha_p_value"),
            # net-of-cost (after a round-trip transaction cost)
            "net_alpha_mean_excess_pct": (astats_net or {}).get("alpha_mean_excess_pct"),
            "net_alpha_t_stat": (astats_net or {}).get("alpha_t_stat"),
            "net_info_ratio": (astats_net or {}).get("info_ratio"),
            # what stands behind the hit rate: when the calls were made and how many side-by-side periods they cover
            "first_call": call_days[0] if call_days else None,
            "last_call": call_days[-1] if call_days else None,
            "n_call_days": len(call_days),
            "n_separate_periods": record_periods(windows),
            "n_up_calls": g["n_up"], "n_down_calls": n_scored - g["n_up"],
            "calls_on_benchmark_itself": g["n_self"],
            "checked_lately": lately(g["checked"], today),
            "by_window": windows,
            "by_regime": {rg: {"n": v["n"],
                               "hit_rate": round(v["hits"] / v["n"], 3) if v["n"] else None,
                               "wilson_lb": round(wilson_lower(v["hits"], v["n"]), 3),
                               "avg_return_pct": round(sum(v["rets"]) / len(v["rets"]), 2) if v["rets"] else None,
                               "alpha_mean_excess_pct": round(sum(v["excess"]) / len(v["excess"]), 2) if len(v["excess"]) >= 5 else None}
                          for rg, v in sorted(g["by_regime"].items(), key=lambda kv: -kv[1]["n"])[:6]
                          if v["n"] >= 3},
        }
        scorecard.append(row)

    n_copies = mark_same_records(scorecard, {st: g["calls"] for st, g in by_sig.items()})

    # ── Multiple-testing control: Benjamini-Hochberg FDR across all engines ──
    # Testing ~100+ engines at once, some clear any single threshold by chance.
    # We control the false-discovery rate on the NET-of-cost alpha t-stats, so a
    # "proven" engine must beat SPY after transaction costs AND survive multiple
    # testing. Two one-sided families: proven positive and proven negative alpha.
    alpha_rows = [r for r in scorecard
                  if r["net_alpha_t_stat"] is not None and r["alpha_n"] >= MIN_ALPHA_N]
    proven_pos = bh_fdr([(r["signal_type"], norm_sf(r["net_alpha_t_stat"])) for r in alpha_rows], FDR_Q)
    proven_neg = bh_fdr([(r["signal_type"], norm_sf(-r["net_alpha_t_stat"])) for r in alpha_rows], FDR_Q)
    for r in scorecard:
        if r["net_alpha_t_stat"] is None or r["alpha_n"] < MIN_ALPHA_N:
            r["alpha_status"] = "INSUFFICIENT"
        elif r["signal_type"] in proven_pos:
            r["alpha_status"] = "ALPHA_PROVEN"        # FDR-sig net edge over SPY
        elif r["signal_type"] in proven_neg:
            r["alpha_status"] = "ALPHA_NEGATIVE"      # FDR-sig net value destruction
        else:
            r["alpha_status"] = "NO_ALPHA"            # tested, indistinguishable from beta
        r['alpha_descriptive_status'] = r['alpha_status']
        r['alpha_status'] = 'INSUFFICIENT'
        r['alpha_eligibility_reason'] = 'Independent effective sample and prospective validation protocol not established'

    alpha_proven = [r["signal_type"] for r in scorecard if r["alpha_status"] == "ALPHA_PROVEN"]
    alpha_negative = [r["signal_type"] for r in scorecard if r["alpha_status"] == "ALPHA_NEGATIVE"]
    # alpha_status is held at INSUFFICIENT for every engine (no out-of-sample proof yet), so the engines that were in the
    # test are counted by their descriptive result; counting by alpha_status always gave 0
    alpha_tested = len(alpha_rows)

    # rank: proven alpha first (by net t-stat), then directional status, then Wilson LB
    order = {"PROMOTED": 0, "ACTIVE": 1, "INSUFFICIENT": 2, "DEPRECATED": 3}
    a_order = {"ALPHA_PROVEN": 0, "NO_ALPHA": 1, "INSUFFICIENT": 1, "ALPHA_NEGATIVE": 2}
    scorecard.sort(key=lambda r: (a_order.get(r["alpha_status"], 1),
                                  -(r["net_alpha_t_stat"] or -99),
                                  order[r["status"]], -r["wilson_lb"]))

    promoted = [r["signal_type"] for r in scorecard if r["status"] == "PROMOTED"]
    deprecated = [r["signal_type"] for r in scorecard if r["status"] == "DEPRECATED"]
    insufficient = [r["signal_type"] for r in scorecard if r["status"] == "INSUFFICIENT"]
    graded = [r for r in scorecard if r["n_scored"] >= MIN_SAMPLE]
    portfolio_lb = (round(sum(r["wilson_lb"] for r in graded) / len(graded), 3)
                    if graded else None)

    # data-quality flags: signals losing most of their outcomes to legacy/unresolved
    dq_flags = []
    for r in scorecard:
        lost = r["n_legacy"] + r["n_unresolved"] + r['n_quarantined']
        if r["n_total"] >= 20 and lost / r["n_total"] >= 0.5:
            dq_flags.append({"signal_type": r["signal_type"], "n_total": r["n_total"],
                             "n_legacy": r["n_legacy"], "n_unresolved": r["n_unresolved"],
                             "n_quarantined": r['n_quarantined'], "quarantine_reasons": r['quarantine_reasons'],
                             "n_scored": r["n_scored"],
                             "note": ("mostly legacy — pre-baseline backfill"
                                      if r["n_legacy"] >= r["n_unresolved"]
                                      else "outcome-checker cannot resolve a realised move")})

    out = {
        "schema_version": "2.4",
        "method": "verified_mark_lineage_descriptive_scorecard",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "elapsed_s": round(time.time() - t0, 1),
        "n_outcomes_scanned": scanned,
        "outcome_source": {"ledger": grade_ledger.LEDGER_KEY, **LEDGER_META},
        "n_outcomes_scored": sum(r["n_scored"] for r in scorecard),
        "n_outcomes_neutral": sum(r["n_neutral"] for r in scorecard),
        "n_outcomes_legacy": sum(r["n_legacy"] for r in scorecard),
        "n_outcomes_unresolved": sum(r["n_unresolved"] for r in scorecard),
        "n_outcomes_quarantined": sum(r['n_quarantined'] for r in scorecard),
        "integrity": {"contract": "outcome-lineage.v1", "scan_complete": True,
                      "price_evidence_contract": PRICE_EVIDENCE_CONTRACT,
                      "price_archive_verification_required": True, "price_evidence_checks": price_evidence.stats,
                      "legacy_ledger_preserved": True, "price_returns_capped": False,
                      "sizing_eligible": False, "promotion_eligible": False,
                      "reason": "Only identified, dated, comparable entry/exit marks are scored; independent out-of-sample validation is not yet established"},
        "n_signals_tracked": len(scorecard),
        "n_signals_graded": len(graded),
        "n_same_record_copies": n_copies,
        "n_promoted": len(promoted),
        "n_deprecated": len(deprecated),
        "n_insufficient": len(insufficient),
        "avg_graded_wilson_lb": portfolio_lb,
        "promoted_signals": promoted,
        "deprecated_signals": deprecated,
        "alpha": {
            "benchmark": BENCH,
            "method": "forward excess vs SPY per pick window, NET of round-trip cost; Benjamini-Hochberg FDR across engines",
            "fdr_q": FDR_Q,
            "min_alpha_n": MIN_ALPHA_N,
            "round_trip_cost_pct": COST_RT_PCT,
            "n_engines_tested": alpha_tested,
            "n_descriptive_ahead": sum(1 for r in scorecard if r["alpha_descriptive_status"] == "ALPHA_PROVEN"),
            "n_descriptive_behind": sum(1 for r in scorecard if r["alpha_descriptive_status"] == "ALPHA_NEGATIVE"),
            "proven_requires": "an out-of-sample test, which no engine has had yet; ahead and behind describe the past record",
            "n_alpha_proven": len(alpha_proven),
            "n_alpha_negative": len(alpha_negative),
            "alpha_proven_signals": alpha_proven,
            "alpha_negative_signals": alpha_negative,
            "leaderboard": sorted(
                [{"signal_type": r["signal_type"], "alpha_status": r["alpha_status"],
                  "gross_excess_pct": r["alpha_mean_excess_pct"], "net_excess_pct": r["net_alpha_mean_excess_pct"],
                  "net_t_stat": r["net_alpha_t_stat"], "net_info_ratio": r["net_info_ratio"],
                  "alpha_hit_rate": r["alpha_hit_rate"], "n": r["alpha_n"]}
                 for r in scorecard if r["net_alpha_t_stat"] is not None and r["alpha_n"] >= MIN_ALPHA_N],
                key=lambda x: -(x["net_t_stat"] or -99))[:25],
        },
        "data_quality_flags": dq_flags,
        "scorecard": scorecard,
        "thresholds": {"min_sample": MIN_SAMPLE, "deprecate_n": DEPRECATE_N,
                       "promote_lb": PROMOTE_LB, "deprecate_lb": DEPRECATE_LB, "deprecate_bound_used": "upper"},
        "interpretation": (
            "Only identified, dated and comparable entry/exit marks with explicit recorded directions "
            "are scored. Quarantined records remain in the original ledger and are counted separately, "
            "not as misses or zero returns. No return is capped to conceal a data defect. "
            "The sign is recomputed from marks. Wilson intervals and alpha tests describe observed "
            "outcomes; overlapping horizons are not independent trials. All performance multipliers "
            "remain neutral and sizing/promotion remain disabled pending prospective out-of-sample "
            "validation with effective sample sizes, benchmark and cost definitions."
        ),
    }

    s3.put_object(Bucket=S3_BUCKET, Key=S3_KEY,
                   Body=json.dumps(out, default=str).encode("utf-8"),
                   ContentType="application/json", CacheControl="public, max-age=3600")


    # publish the enforcement map to SSM for downstream consumers
    ssm_results = []
    multipliers = {r["signal_type"]: r["performance_multiplier"] for r in scorecard}
    _r = _ssm_put_large(ssm, s3, S3_BUCKET, SSM_PARAM,
                        {"updated_at": out["generated_at"],
                         "multipliers": multipliers,
                         "deprecated": deprecated},
                        "data/_state/signal-enforcement-map.json")
    ssm_results.append(dict(_r, param=SSM_PARAM))
    if _r["ok"]:
        print(f"[signal-scorecard] SSM {SSM_PARAM} updated "
              f"({len(multipliers)} signals, {_r['bytes']}B, {_r['mode']})")
    else:
        print(f"[signal-scorecard] SSM WRITE FAILED {SSM_PARAM}: {_r['error']}")

    # publish the per-engine ALPHA map (benchmark-relative truth) for the
    # calibrator / best-setups / master-ranker to consume.
    alpha_map = {r["signal_type"]: {"alpha_status": r["alpha_status"],
                                    "t_stat": r["alpha_t_stat"],
                                    "mean_excess_pct": r["alpha_mean_excess_pct"],
                                    "net_t_stat": r["net_alpha_t_stat"],
                                    "net_mean_excess_pct": r["net_alpha_mean_excess_pct"],
                                    "info_ratio": r["info_ratio"],
                                    "alpha_n": r["alpha_n"]}
                 for r in scorecard if r["alpha_t_stat"] is not None}
    alpha_doc = {"generated_at": out["generated_at"], "benchmark": BENCH, "fdr_q": FDR_Q,
                 "n_alpha_proven": len(alpha_proven), "n_alpha_negative": len(alpha_negative),
                 "alpha_proven_signals": alpha_proven, "alpha_negative_signals": alpha_negative,
                 "engines": alpha_map}
    try:
        s3.put_object(Bucket=S3_BUCKET, Key=ALPHA_S3_KEY,
                      Body=json.dumps(alpha_doc, default=str).encode("utf-8"),
                      ContentType="application/json", CacheControl="public, max-age=3600")
        _r2 = _ssm_put_large(ssm, s3, S3_BUCKET, ALPHA_SSM_PARAM,
                             {"updated_at": out["generated_at"],
                              "alpha_proven": alpha_proven,
                              "alpha_negative": alpha_negative},
                             "data/_state/signal-alpha-map.json")
        ssm_results.append(dict(_r2, param=ALPHA_SSM_PARAM))
        if not _r2["ok"]:
            print(f"[signal-scorecard] ALPHA SSM FAILED: {_r2['error']}")
        print(f"[signal-scorecard] alpha map -> {ALPHA_S3_KEY} ({len(alpha_proven)} proven, {len(alpha_negative)} negative)")
    except Exception as e:
        print(f"[signal-scorecard] alpha map write failed: {e}")

    # Make the SSM outcome part of the ARTIFACT, not just the log stream.
    # This is what turns a silent freeze into something the contract gate
    # and the integrity board can both see.
    out["ssm_writes"] = ssm_results
    out["ssm_ok"] = all(x.get("ok") for x in ssm_results)
    try:
        s3.put_object(Bucket=S3_BUCKET, Key=S3_KEY,
                      Body=json.dumps(out, default=str).encode("utf-8"),
                      ContentType="application/json",
                      CacheControl="public, max-age=3600")
    except Exception as e:
        print(f"[signal-scorecard] artifact republish failed: {e}")

    # alert on newly deprecated / promoted vs last run
    prior = {}
    try:
        prev = json.loads(s3.get_object(Bucket=S3_BUCKET, Key=S3_KEY + ".prev")["Body"].read())
        prior = {r["signal_type"]: r["status"] for r in prev.get("scorecard", [])}
    except Exception:
        pass
    newly_dep = [s for s in deprecated if prior.get(s) and prior.get(s) != "DEPRECATED"]
    newly_pro = [s for s in promoted if prior.get(s) and prior.get(s) != "PROMOTED"]
    if (newly_dep or newly_pro) and not event.get('suppress_alerts'):
        lines = []
        if newly_dep:
            lines.append("DEPRECATED (no proven edge): " + ", ".join(newly_dep))
        if newly_pro:
            lines.append("PROMOTED (proven edge): " + ", ".join(newly_pro))
        maybe_telegram("[signal-scorecard] <b>Signal status changes</b>\n" + "\n".join(lines))
        
        # Emit one event per newly-changed signal so downstream engines
        # (engine-signal-map, miss-calibrator) can refresh immediately.
        # Fire-and-forget — never blocks scorecard run.
        try:
            from system_events import (
                publish_many, EVT_SIGNAL_DEPRECATED, EVT_SIGNAL_PROMOTED,
            )
            events_to_pub = []
            for s in newly_dep:
                # Find this signal's stats for richer event payload
                row = next((r for r in scorecard if r.get("signal_type") == s), {})
                events_to_pub.append((EVT_SIGNAL_DEPRECATED, {
                    "signal_type":   s,
                    "wilson_lb":     row.get("wilson_lb"),
                    "n_scored":      row.get("n_scored"),
                    "previous_status": prior.get(s),
                    "reason":        "scorecard moved below deprecate threshold",
                }))
            for s in newly_pro:
                row = next((r for r in scorecard if r.get("signal_type") == s), {})
                events_to_pub.append((EVT_SIGNAL_PROMOTED, {
                    "signal_type":   s,
                    "wilson_lb":     row.get("wilson_lb"),
                    "n_scored":      row.get("n_scored"),
                    "previous_status": prior.get(s),
                    "reason":        "scorecard reached promote threshold",
                }))
            # EventBridge limit: 10 per batch
            for i in range(0, len(events_to_pub), 10):
                publish_many(events_to_pub[i:i+10])
        except Exception as e:
            print(f"[signal-scorecard] event publish failed: {e}")
    try:
        s3.put_object(Bucket=S3_BUCKET, Key=S3_KEY + ".prev",
                       Body=json.dumps(out, default=str).encode("utf-8"),
                       ContentType="application/json")
    except Exception:
        pass

    print(f"[signal-scorecard] done {out['elapsed_s']}s tracked={len(scorecard)} "
          f"graded={len(graded)} promoted={len(promoted)} deprecated={len(deprecated)} "
          f"insufficient={len(insufficient)} dq_flags={len(dq_flags)}")
    return {"statusCode": 200, "body": json.dumps({
        "ok": True, "n_signals_tracked": len(scorecard), "n_signals_graded": len(graded),
        "n_promoted": len(promoted), "n_deprecated": len(deprecated),
        "n_insufficient": len(insufficient), "avg_graded_wilson_lb": portfolio_lb,
        "n_outcomes_scored": out["n_outcomes_scored"],
        "n_outcomes_legacy": out["n_outcomes_legacy"],
        "n_outcomes_unresolved": out["n_outcomes_unresolved"]})}

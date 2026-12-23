"""justhodl-backtest-engine

Computes a "Calibrated Alpha Replay" from the historical signal ledger.

Methodology:
  For every scored outcome (correct ∈ {True, False}, non-legacy) we compute:

      contribution = weight × dir_sign × actual_return

    where:
      weight       = current calibration weight for this signal_type from SSM
      dir_sign     = +1 for UP/OUTPERFORM/LOAD, -1 for DOWN/UNDERPERFORM, 0 for NEUTRAL
      actual_return = excess_return_pct (for relative signals) or return_pct (directional)

  Aggregate by:
    • signal_type → top/bottom contributors with cumulative alpha
    • outcome.checked_at date (when "trade closed") → daily P&L
    • cumulative time-ordered sum → strategy NAV starting at $100,000

  This is not a full daily-rebalance simulation — those require modeling overlapping
  positions and weren't possible with the current data model. This is a pragmatic
  "what-if" estimator that answers: "If we'd weighted every realized trade by its
  current calibration weight, what would the system's cumulative alpha look like?"

  The number to compare against is SPY's return over the same time window.

Schedule: rate(6 hours) — recomputes after each calibrator run.
Reads:
  - DynamoDB justhodl-outcomes (filter: correct ∈ {True,False} & is_legacy != true)
  - SSM /justhodl/calibration/weights
Writes:
  - backtest/results.json   (full results)
  - backtest/summary.json   (slim KPIs only)
"""

try:  # bank-first Polygon (aws/shared/polygon_bankfirst): /v2/aggs daily bars answered from the warehouse when complete, else live
    from polygon_bankfirst import install as _polygon_bankfirst_install
    _polygon_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass
import json
import math
import os
import time
import urllib.request
from collections import Counter, defaultdict
from datetime import datetime, timezone, timedelta
from decimal import Decimal

import boto3
from boto3.dynamodb.conditions import Attr
from _sentry_lite import track_errors
from managed_secret import managed_secret  # audit 2026-09-08 INST-06: no literal credentials


REGION = "us-east-1"
BUCKET = "justhodl-dashboard-live"
INITIAL_NAV = 100_000.0

# Position sizing: each scored outcome represents a hypothetical 0.5%-of-NAV trade,
# modulated by the signal's calibration weight. So a w=1.5 signal earning +10%
# contributes 0.075% to NAV. Conservative size accommodates the heavy daily
# signal counts (screener_top_pick alone fires ~10 trades/day at peak), and
# bounds gross daily exposure to a realistic ~10-20% of NAV.
POSITION_SIZE = 0.005

# v1.2 REALISTIC CONSTRAINTS — bring the unrealistically-clean v1.1 sharpe of
# ~10 down toward the honest out-of-sample range of 2-5.
SLIPPAGE_BPS_PER_LEG = 5     # 5 bps each side (entry+exit) = 10 bps round-trip per trade
CONCENTRATION_CAP = 0.40     # 40% NAV max in any single signal_type per day
GROSS_EXPOSURE_CAP = 1.00    # 100% NAV max total gross exposure per day
# (No leverage cost needed — gross is hard-capped at 100%.)

# Window preference for dedup — when the same signal_id has multiple scored
# outcomes (e.g., day_30, day_60, day_90), use the SHORTEST as the canonical one.
# Shorter windows let the strategy turn capital faster and align better with
# realistic trading horizons.
WINDOW_PREFERENCE = ["day_30", "day_60", "day_90", "day_14", "day_7", "day_3", "day_1"]

# v2.0 HONEST BACKTEST CONSTANTS
# ───────────────────────────────────────────────────────────────────────
# v1.1 and v1.2 produce Sharpe ~10 because of three structural flaws:
#   (a) Daily P&L series only includes days where trades fired — calendar
#       zero-trade days are dropped, so std(daily) is artificially small.
#   (b) Each trade's full-window return is booked on its logged_at date,
#       compressing weeks of P&L into one day. Real positions accrue P&L
#       over their holding period.
#   (c) No risk-free rate subtracted — Sharpe should be (r - rf) / vol.
#
# v2.0 fixes all three:
#   - Build a complete business-day calendar (Mon-Fri) from first_date to
#     last_date and start every day at 0.
#   - Distribute each realistic trade's contribution evenly over its holding
#     window (in business days). A 30-day +6% trade contributes ~+0.19% on
#     each of 21 business days starting at logged_at.
#   - Annualize geometrically and subtract the risk-free rate.
#   - Block bootstrap (1000 samples × 5-day blocks) gives a Sharpe CI so the
#     headline number is reported with [p5, p95] uncertainty.
#
# This is the number an LP or institutional reader would actually trust.
RF_ANNUAL = 0.05                 # 5% T-bill ~= current Fed funds vicinity
WINDOW_BIZ_DAYS = {
    "day_1": 1, "day_3": 3, "day_7": 5, "day_14": 10,
    "day_30": 21, "day_60": 42, "day_90": 63, "day_180": 126,
}
DEFAULT_WINDOW_BIZ_DAYS = 21     # fallback when window_key missing
N_BOOTSTRAP = 1000
BOOTSTRAP_BLOCK_LEN = 5          # 1 trading week
BOOTSTRAP_SEED = 42

# Polygon for SPY benchmark
POLYGON_KEY = managed_secret(('POLYGON_KEY', 'POLYGON_API_KEY', 'POLY_KEY'), ("/justhodl/polygon/api-key",))
POLYGON_BASE = "https://api.polygon.io"


def fetch_spy_window(start_date, end_date):
    """Fetch SPY daily closing prices via Polygon for the [start, end] window.
    Returns dict {date_iso: close_price}.
    """
    if not start_date or not end_date:
        return {}
    url = (f"{POLYGON_BASE}/v2/aggs/ticker/SPY/range/1/day/{start_date}/{end_date}"
           f"?adjusted=true&sort=asc&limit=5000&apiKey={POLYGON_KEY}")
    try:
        with urllib.request.urlopen(url, timeout=15) as resp:
            data = json.loads(resp.read())
        prices = {}
        for r in data.get("results") or []:
            d = datetime.fromtimestamp(r["t"] / 1000, tz=timezone.utc).strftime("%Y-%m-%d")
            prices[d] = r["c"]
        print(f"[backtest] fetched {len(prices)} SPY closes from {start_date} to {end_date}")
        return prices
    except Exception as e:
        print(f"[backtest] SPY fetch failed: {e}")
        return {}

S3 = boto3.client("s3", region_name=REGION)
SSM = boto3.client("ssm", region_name=REGION)
DDB = boto3.resource("dynamodb", region_name=REGION)


def to_float(v):
    try:
        value=float(v)
        return value if math.isfinite(value) else None
    except (ValueError, TypeError, OverflowError):
        return None


WEIGHTS_FROM = {}


def _calibrator_doc():
    """The calibrator's own report. An SSM parameter holds 8 KB at most; the flat weights and those of the 7, 14 and 30
    day windows outgrew it in September 2026, so their SSM copies have been frozen since. The report has them all."""
    try:
        doc = json.loads(S3.get_object(Bucket=BUCKET, Key="calibration/latest.json")["Body"].read())
        return doc if isinstance(doc.get("weights"), dict) and doc["weights"] else {}
    except Exception as e:
        print(f"[weights] calibration/latest.json unreadable: {str(e)[:120]}")
        return {}


def get_weights():
    doc = _calibrator_doc()
    if doc:
        WEIGHTS_FROM["flat"] = {"key": "calibration/latest.json", "generated_at": doc.get("generated_at")}
        return {k: to_float(v) for k, v in doc["weights"].items() if to_float(v) is not None}
    WEIGHTS_FROM["flat"] = {"key": "ssm", "generated_at": None}
    try:
        v = SSM.get_parameter(Name="/justhodl/calibration/weights")["Parameter"]["Value"]
        d = json.loads(v)
        return {k: to_float(v) for k, v in d.items() if to_float(v) is not None}
    except Exception as e:
        print(f"[ssm] weights: {e}")
        return {}


def get_horizon_weights():
    """Fetch all per-horizon weights from /justhodl/calibration/weights/{window}.

    Returns: dict[window] -> dict[signal_type] -> weight
    """
    out = {}
    for stype, windows in (_calibrator_doc().get("window_weights") or {}).items():
        for window, v in (windows or {}).items():
            if to_float(v) is not None:
                out.setdefault(window, {})[stype] = to_float(v)
    if out:
        WEIGHTS_FROM["per_horizon"] = {"key": "calibration/latest.json"}
        return out
    WEIGHTS_FROM["per_horizon"] = {"key": "ssm"}
    try:
        # GetParametersByPath pulls everything under the prefix in one call.
        paginator = SSM.get_paginator("get_parameters_by_path")
        for page in paginator.paginate(Path="/justhodl/calibration/weights/", Recursive=False):
            for p in page.get("Parameters", []):
                # Param name like /justhodl/calibration/weights/day_7
                window = p["Name"].split("/")[-1]
                try:
                    out[window] = {k: to_float(v) for k, v in json.loads(p["Value"]).items()
                                   if to_float(v) is not None}
                except Exception as e:
                    print(f"[ssm] parse {p['Name']}: {e}")
    except Exception as e:
        print(f"[ssm] horizon weights: {e}")
    return out


def resolve_weight(stype, window, flat_weights, horizon_weights):
    """Pick the best weight for a (signal_type, window) trade.

    Priority:
      1. Per-horizon weight if available (from per-horizon SSM)
      2. Flat aggregate weight as fallback
      3. None if neither — caller skips
    Returns: (weight, source) where source is 'horizon:{window}' or 'flat'
    """
    if window and window in horizon_weights:
        h = horizon_weights[window].get(stype)
        if h is not None:
            return h, f"horizon:{window}"
    flat = flat_weights.get(stype)
    if flat is not None:
        return flat, "flat"
    return None, None


# ─── v2.1 WALK-FORWARD HELPERS ──────────────────────────────────────────
# Eliminates in-sample weight-fitting bias by resolving each trade's weight
# from the calibration snapshot in effect at the trade's logged_at date,
# instead of using the current SSM weights. Snapshots live at
# s3://justhodl-dashboard-live/calibration/history/{ISO_WEEK}.json with
# schema {week_start, week_end, weights:{}, accuracy:{}}.

def _utc_timestamp(value):
    try:
        text = str(value)
        if len(text) == 10:
            text += "T00:00:00+00:00"
        ts = datetime.fromisoformat(text.replace("Z", "+00:00"))
        return ts.astimezone(timezone.utc) if ts.tzinfo is not None else None
    except (ValueError, TypeError):
        return None


def load_weight_history():
    """Read immutable versions by listing, independent of concurrently updated indexes.

    Legacy weekly objects are permitted only as explicitly labelled legacy evidence;
    timestamps without availability provenance are excluded, never backdated to Monday.
    """
    info = {"n_snapshots": 0, "fetch_errors": [], "point_in_time_rule": "UTC available_at <= UTC decision timestamp"}
    keys=[]
    try:
        for page in S3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="calibration/versions/"):
            keys.extend(o["Key"] for o in page.get("Contents", []) if o["Key"].endswith(".json"))
    except Exception as e:
        info["error"] = "immutable history enumeration failed: " + str(e)[:120]
        return [], info
    # Pre-migration weekly snapshots are honest availability lower bounds, but mutable.
    # They cannot satisfy immutable performance provenance. They stay diagnostic only.
    info["legacy_weekly_snapshots_used"] = False
    out=[]
    for key in sorted(set(keys)):
        try:
            snap=json.loads(S3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
            available=_utc_timestamp(snap.get("available_at"))
            weights={k:to_float(v) for k,v in (snap.get("weights") or {}).items() if to_float(v) is not None}
            if available is None or not snap.get("snapshot_id") or not weights:
                raise ValueError("missing valid availability, snapshot_id or weights")
            if available > datetime.now(timezone.utc) + timedelta(minutes=5):
                raise ValueError("future availability timestamp")
            out.append({"snapshot_id":snap["snapshot_id"],"available_at":available.isoformat(),
                        "week_start":snap.get("week_start"),"week_end":snap.get("week_end"),"iso_week":snap.get("iso_week"),
                        "weights":weights,"accuracy":snap.get("accuracy") or {},"source_key":key})
        except Exception as e:
            info["fetch_errors"].append({"key":key,"err":str(e)[:120]})
    out.sort(key=lambda r:(_utc_timestamp(r["available_at"]),r["snapshot_id"]))
    info["n_snapshots"]=len(out)
    if out:
        info.update(earliest_available_at=out[0]["available_at"],latest_available_at=out[-1]["available_at"],
                    earliest_week_start=out[0]["week_start"],latest_week_end=out[-1]["week_end"])
    return out,info


def resolve_weight_walkforward(stype, trade_ts_iso, history):
    decision=_utc_timestamp(trade_ts_iso)
    if decision is None or not history:
        return None, "no_history" if not history else "invalid_decision_timestamp"
    eligible=[s for s in history if _utc_timestamp(s.get("available_at")) is not None
              and _utc_timestamp(s["available_at"]) <= decision]
    if not eligible:
        return None,"trade_predates_all_snapshots"
    chosen=max(eligible,key=lambda s:(_utc_timestamp(s["available_at"]),s.get("snapshot_id", "")))
    weight=chosen["weights"].get(stype)
    if weight is None:
        return None,"signal_not_in_snapshot:"+str(chosen.get("snapshot_id"))
    return weight,"walkforward:%s@%s" % (chosen.get("snapshot_id"),chosen.get("available_at"))


def _legacy_unbound_vintage_at_decision(doc, decision_iso):
    """D13: select an unrevised value only after its known availability instant.

    ALFRED known_on dates provide no release hour. Conservatively wait until the
    following UTC day; never use that date's midnight for an intraday decision.
    """
    decision=_utc_timestamp(decision_iso)
    if decision is None:
        return None
    candidates=[]
    for row in (doc or {}).get("vintages", []):
        raw=row.get("available_at") or row.get("known_on")
        available=_utc_timestamp(raw)
        if available is not None and len(str(raw)) == 10:
            available += timedelta(days=1)
        observed=_utc_timestamp(row.get("date"))
        value=to_float(row.get("value"))
        if available is not None and observed is not None and value is not None and available <= decision and observed <= decision:
            candidates.append((observed,available,{"date":row["date"],"value":value,"known_on":row.get("known_on"),
                           "available_at":available.isoformat(),"availability_rule":"date-only known_on usable next UTC day" if len(str(raw))==10 else "provider availability timestamp"}))
    return max(candidates,key=lambda r:(r[0],r[1]))[2] if candidates else None

def vintage_at_decision(doc, decision_iso):
    """Availability evidence from a complete original-bound provider archive."""
    from fred_vintage_model import select_asof
    try:
        result=select_asof(doc,decision_iso)
        if result['status']!='archived_value':return None
        return {**result['selected'],'archive_day':result['archive_day'],
                'availability_rule':'Conservative archive-date delay to next day 12:00 UTC; not a measured release instant',
                'historical_feature_replay_ready':False}
    except (ValueError,KeyError,TypeError,AttributeError):return None



def historical_input_readiness(decision_iso):
    """Publish genuine donor availability without pretending it made old decisions."""
    sources={}
    for series in ("UNRATE", "DGS10", "WALCL", "RRPONTSYD"):
        key="data/vintage/%s.json" % series
        try:
            doc=json.loads(S3.get_object(Bucket=BUCKET,Key=key)["Body"].read())
            value=vintage_at_decision(doc,decision_iso)
            sources[series]={"source_key":key,"status":"AVAILABLE" if value else "BLOCKED", "selected":value,"provider_updated_at":doc.get("updated")}
        except Exception as e:
            sources[series]={"source_key":key,"status":"BLOCKED","reason":"vintage unavailable: "+str(e)[:100]}
    return {"decision_at":decision_iso,"sources":sources,"use":"availability evidence only; current attribution does not reconstruct historical macro features",
            "historical_feature_replay_ready":False,"reason":"complete feature definitions and decision-time snapshots are required"}


def load_research_capital_ledger(decision_iso):
    """Load only checksum-addressed immutable research versions; never infer trades."""
    import hashlib
    import re
    from research_capital_ledger import replay_research_ledger, blocked
    manifest_key="backtest/ledger/latest.json"
    try:
        manifest_raw=S3.get_object(Bucket=BUCKET,Key=manifest_key)["Body"].read(65537)
        if len(manifest_raw)>65536:
            raise ValueError("ledger manifest exceeds 64KiB")
        manifest=json.loads(manifest_raw)
        checksum=manifest.get("sha256")
        if not isinstance(checksum,str) or not re.fullmatch(r"[0-9a-f]{64}",checksum):
            raise ValueError("manifest SHA-256 required")
        key="backtest/ledger/versions/"+checksum+".json"
        if manifest.get("source_key") != key:
            raise ValueError("ledger must be stored under its exact content-addressed version key")
        response=S3.get_object(Bucket=BUCKET,Key=key)
        if response.get("ContentLength",0)>25*1024*1024:
            raise ValueError("immutable ledger exceeds 25MiB")
        raw=response["Body"].read(25*1024*1024+1)
        if len(raw)>25*1024*1024 or hashlib.sha256(raw).hexdigest()!=checksum:
            raise ValueError("immutable ledger checksum/size validation failed")
        result=replay_research_ledger(json.loads(raw),now=_utc_timestamp(decision_iso))
        result["input_contract"]={"source_key":key,"sha256":checksum,"hash_verified":True}
        return result
    except Exception as exc:
        result=blocked("Historical research ledger unavailable or invalid: "+str(exc)[:180])
        result["input_contract"]={"manifest_key":manifest_key,"hash_verified":False}
        return result


def gate_performance_results(results_doc, decision_iso):
    """No attribution curve may be sold to consumers as an investable NAV."""
    reason="Missing immutable fills, cash ledger, daily instrument marks, corporate actions, borrow/financing and decision-time capital constraints"
    for name in ("summary", "realistic_summary", "honest_summary", "walkforward_summary"):
        section=results_doc.get(name)
        if not isinstance(section,dict):
            section={}
            results_doc[name]=section
        if isinstance(section,dict):
            section.update(curve_semantics="signal_attribution", tradable_portfolio_nav=False,
                           headline_eligible=False, publication_status="BLOCKED", publication_reason=reason)
    results_doc["publication"]={"status":"BLOCKED","headline_eligible":False,"reason":reason,
        "required_inputs":["immutable decision and fill ledger","session-aligned daily marks and corporate actions",
                           "cash, financing, borrow and fees","historical gross/net/concentration/capacity constraints"]}
    results_doc["portfolio_performance"]=load_research_capital_ledger(decision_iso)
    results_doc["publication"]["ledger_adapter_status"]=results_doc["portfolio_performance"]["status"]
    if results_doc["portfolio_performance"]["status"] == "READY":
        results_doc["publication"]["reason"]="Daily research ledger reconciled; independent model review and provenance certification required before publication"
    results_doc["historical_inputs"]=historical_input_readiness(decision_iso)
    return results_doc


def dir_sign(predicted_dir):
    """Map predicted direction to a numeric sign."""
    if not predicted_dir:
        return 0
    p = predicted_dir.upper()
    if p in ("UP", "OUTPERFORM", "LOAD", "LONG", "LEVER"):
        return 1
    if p in ("DOWN", "UNDERPERFORM", "EXIT", "TRIM"):
        return -1
    return 0  # NEUTRAL, HOLD, WAIT, HEDGE, UNKNOWN


def scan_scored_outcomes():
    """Pull every outcome where correct ∈ {True, False} & is_legacy != true.
    These are the only outcomes the calibrator counts."""
    tbl = __import__("graded_signals").wrap(DDB.Table("justhodl-outcomes"))
    items = []
    last_key = None
    pages = 0
    while True:
        kw = {
            "Limit": 1000,
            "FilterExpression": (
                (Attr("correct").eq(True) | Attr("correct").eq(False))
                & Attr("is_legacy").ne(True)
            ),
        }
        if last_key:
            kw["ExclusiveStartKey"] = last_key
        resp = tbl.scan(**kw)
        items.extend(resp.get("Items", []))
        last_key = resp.get("LastEvaluatedKey")
        pages += 1
        if not last_key or pages > 30:
            break
    return items, pages


@track_errors
def lambda_handler(event=None, context=None):
    started = time.time()
    now = datetime.now(timezone.utc)
    print(f"[backtest] starting at {now.isoformat()}")

    # 1. Load weights
    weights = get_weights()
    horizon_weights = get_horizon_weights()
    horizon_signal_count = sum(len(v) for v in horizon_weights.values())
    print(f"[backtest] loaded {len(weights)} flat weights + {len(horizon_weights)} horizons "
          f"({horizon_signal_count} (signal,horizon) pairs)")

    # 2. Pull all scored outcomes
    outcomes, pages = scan_scored_outcomes()
    print(f"[backtest] pulled {len(outcomes)} scored outcomes ({pages} pages)")

    # 2a. Dedup by signal_id — same signal often has 2-3 outcomes (day_30/60/90).
    # Pick the shortest available window so we measure faster-turning strategies
    # and avoid triple-counting overlapping positions.
    by_sig = {}
    for o in outcomes:
        sid = o.get("signal_id")
        if not sid:
            continue
        existing = by_sig.get(sid)
        if existing is None:
            by_sig[sid] = o
            continue
        # Compare windows
        cur_window = o.get("window_key")
        prev_window = existing.get("window_key")
        try:
            cur_pref = WINDOW_PREFERENCE.index(cur_window) if cur_window in WINDOW_PREFERENCE else 99
            prev_pref = WINDOW_PREFERENCE.index(prev_window) if prev_window in WINDOW_PREFERENCE else 99
            if cur_pref < prev_pref:
                by_sig[sid] = o
        except Exception:
            pass

    deduped = list(by_sig.values())
    print(f"[backtest] after dedup by signal_id: {len(deduped)} unique trades (was {len(outcomes)})")
    outcomes = deduped

    # 3. Compute contributions
    results = []
    skipped_no_weight = 0
    skipped_no_return = 0
    n_horizon_weighted = 0
    n_flat_weighted = 0
    horizon_breakdown = defaultdict(int)  # window -> n trades scored at that horizon
    for o in outcomes:
        stype = o.get("signal_type")
        if not stype:
            continue
        window = o.get("window_key")
        # Horizon-aware: prefer per-horizon weight matching this trade's window.
        # Falls back to flat weight when (signal, horizon) has insufficient data.
        w, source = resolve_weight(stype, window, weights, horizon_weights)
        if w is None:
            skipped_no_weight += 1
            continue
        if source and source.startswith("horizon:"):
            n_horizon_weighted += 1
            horizon_breakdown[window] += 1
        else:
            n_flat_weighted += 1

        inner = o.get("outcome") or {}
        # Prefer excess_return for relative signals; fall back to return_pct for directional
        ret = to_float(inner.get("excess_return"))
        if ret is None:
            ret = to_float(inner.get("return_pct"))
        if ret is None:
            skipped_no_return += 1
            continue

        pred = o.get("predicted_dir")
        sign = dir_sign(pred)
        if sign == 0:
            # NEUTRAL — score as "correct if return small". Use bool(correct) directly.
            correct = bool(o.get("correct"))
            # Treat NEUTRAL as: positive contribution if correct, negative if wrong
            # Magnitude proxy: absolute return × position size
            contribution = POSITION_SIZE * w * (abs(ret) if correct else -abs(ret))
        else:
            # Each outcome = a 2%-of-NAV hypothetical trade, modulated by calibration weight.
            # contribution is in PERCENTAGE POINTS of NAV (e.g., 0.30 = +0.30% of NAV)
            contribution = POSITION_SIZE * w * sign * ret

        checked_at = o.get("checked_at") or inner.get("checked_at") or ""
        logged_at = o.get("logged_at") or ""
        results.append({
            "outcome_id":   o.get("outcome_id"),
            "signal_type":  stype,
            "predicted_dir": pred,
            "window_key":   window,
            "weight":       w,
            "weight_source": source,  # 'horizon:day_7' / 'horizon:day_30' / 'flat'
            "actual_return": ret,
            "correct":      bool(o.get("correct")),
            "contribution": contribution,
            "checked_at":   checked_at,
            "logged_at":    logged_at,
        })

    print(f"[backtest] kept {len(results)} contributions  "
          f"(skipped {skipped_no_weight} no_weight + {skipped_no_return} no_return)")
    print(f"[backtest] weight sources: {n_horizon_weighted} horizon-aware, {n_flat_weighted} flat fallback")
    if horizon_breakdown:
        print(f"[backtest] horizon breakdown: {dict(horizon_breakdown)}")

    # 4. Sort by checked_at — chronological order matters for NAV
    results.sort(key=lambda x: x["checked_at"] or "")

    # 5. Aggregate by signal_type
    by_signal = defaultdict(lambda: {"n": 0, "n_correct": 0, "sum_contribution": 0.0,
                                     "sum_return": 0.0, "sum_weight": 0.0,
                                     "windows_used": defaultdict(int)})
    for r in results:
        bucket = by_signal[r["signal_type"]]
        bucket["n"] += 1
        bucket["n_correct"] += 1 if r["correct"] else 0
        bucket["sum_contribution"] += r["contribution"]
        bucket["sum_return"] += r["actual_return"]
        bucket["sum_weight"] += r["weight"]
        # Track which horizons were used per signal (informational)
        wsrc = r.get("weight_source") or ""
        if wsrc.startswith("horizon:"):
            bucket["windows_used"][wsrc.split(":")[1]] += 1
        else:
            bucket["windows_used"]["flat"] += 1

    signal_summary = []
    for sig, b in by_signal.items():
        n = b["n"]
        signal_summary.append({
            "signal_type": sig,
            "weight": round(b["sum_weight"] / max(n, 1), 4),  # avg weight across trades
            "n_outcomes": n,
            "win_rate": round(b["n_correct"] / max(n, 1), 4),
            "avg_return_pct": round(b["sum_return"] / max(n, 1), 4),
            "total_contribution": round(b["sum_contribution"], 4),
            "avg_contribution": round(b["sum_contribution"] / max(n, 1), 4),
            "windows_used": dict(b["windows_used"]),  # which horizons were applied
        })
    signal_summary.sort(key=lambda x: -x["total_contribution"])

    # 6. Aggregate by date — daily contribution sum.
    # Use logged_at (trade-open date) instead of checked_at (when the outcome was scored)
    # so trades distribute across their actual firing dates instead of clustering on backfill dates.
    by_date = defaultdict(float)
    by_date_n = defaultdict(int)
    for r in results:
        d = (r["logged_at"] or r["checked_at"] or "")[:10]
        if d:
            by_date[d] += r["contribution"]
            by_date_n[d] += 1
    daily = []
    for d in sorted(by_date.keys()):
        daily.append({"date": d, "contribution": round(by_date[d], 4), "n_outcomes": by_date_n[d]})

    # 6b. v1.2 REALISTIC AGGREGATION (parallel to v1.1)
    # ─────────────────────────────────────────────────
    # Apply real-world frictions to each trade:
    #   1) Slippage: subtract 10bps round-trip per trade (5bps × 2 legs)
    #   2) Per-signal concentration cap: max 40% of NAV per signal_type per day
    #   3) Gross exposure cap: max 100% of NAV total deployed per day
    #
    # Each trade's "size" (gross %-NAV) is POSITION_SIZE × |weight|. So a w=1.5 trade
    # has size 0.75% of NAV. With 200 trades on a heavy day, gross naively = 150% NAV.
    # Caps scale all trades that day proportionally so reality is enforced.
    realistic_results = []
    by_day_trades = defaultdict(list)  # date -> list of trade indices
    for i, r in enumerate(results):
        d = (r["logged_at"] or r["checked_at"] or "")[:10]
        if d:
            by_day_trades[d].append(i)

    n_concentration_capped_days = 0
    n_gross_capped_days = 0
    total_slippage_cost = 0.0

    realistic_daily = defaultdict(float)
    realistic_daily_n = defaultdict(int)

    for d in sorted(by_day_trades.keys()):
        trade_idxs = by_day_trades[d]
        # Step 1: per-trade slippage (always charged)
        # Each trade's size in pct-NAV = POSITION_SIZE × weight (always positive for sizing)
        sizes = []
        slippage_costs = []
        for i in trade_idxs:
            r = results[i]
            size = POSITION_SIZE * abs(r["weight"])  # gross size, always positive
            slip = size * (SLIPPAGE_BPS_PER_LEG * 2) / 10000  # 10bps round-trip on size
            sizes.append(size)
            slippage_costs.append(slip)
            total_slippage_cost += slip

        # Step 2: per-signal concentration cap (per day)
        sig_gross = defaultdict(float)
        for j, i in enumerate(trade_idxs):
            sig_gross[results[i]["signal_type"]] += sizes[j]
        sig_scale = {}
        any_concentration_capped = False
        for stype, total_size in sig_gross.items():
            if total_size > CONCENTRATION_CAP:
                sig_scale[stype] = CONCENTRATION_CAP / total_size
                any_concentration_capped = True
            else:
                sig_scale[stype] = 1.0
        if any_concentration_capped:
            n_concentration_capped_days += 1

        # Apply concentration scaling
        scaled_sizes = []
        for j, i in enumerate(trade_idxs):
            scale = sig_scale[results[i]["signal_type"]]
            scaled_sizes.append(sizes[j] * scale)

        # Step 3: total gross cap (per day)
        total_gross = sum(scaled_sizes)
        gross_scale = 1.0
        if total_gross > GROSS_EXPOSURE_CAP:
            gross_scale = GROSS_EXPOSURE_CAP / total_gross
            n_gross_capped_days += 1

        # Compose final per-trade realistic contribution
        for j, i in enumerate(trade_idxs):
            r = results[i]
            sig_s = sig_scale[r["signal_type"]]
            # Original gross contribution scales by: sig_concentration_scale × gross_scale
            scaled_contribution = r["contribution"] * sig_s * gross_scale
            # Slippage scales the same way (you only pay slippage on what you actually trade)
            scaled_slip = slippage_costs[j] * sig_s * gross_scale
            net = scaled_contribution - scaled_slip * 100  # slip is fractional, contribution is in %, so multiply by 100

            realistic_daily[d] += net
            realistic_daily_n[d] += 1
            realistic_results.append({
                "outcome_id": r["outcome_id"],
                "signal_type": r["signal_type"],
                "weight": r["weight"],
                "window_key": r.get("window_key"),  # v2.0: needed for time-distribution
                "gross_size_pct": round(sizes[j] * 100, 4),
                "scaled_size_pct": round(scaled_sizes[j] * gross_scale * 100, 4),
                "concentration_scale": round(sig_s, 4),
                "gross_scale": round(gross_scale, 4),
                "raw_contribution": round(r["contribution"], 4),
                "slippage_cost_pct": round(scaled_slip * 100, 4),
                "realistic_contribution": round(net, 4),
                "logged_at": r["logged_at"],
            })

    realistic_daily_list = []
    for d in sorted(realistic_daily.keys()):
        realistic_daily_list.append({
            "date": d,
            "contribution": round(realistic_daily[d], 4),
            "n_outcomes": realistic_daily_n[d],
        })

    # Realistic NAV curve
    realistic_nav_curve = []
    rnav = INITIAL_NAV
    rcum = 0.0
    for d in realistic_daily_list:
        rnav = rnav * (1 + d["contribution"] / 100.0)
        rcum += d["contribution"]
        realistic_nav_curve.append({
            "date": d["date"],
            "nav": round(rnav, 2),
            "daily_pct": round(d["contribution"], 4),
            "cum_pct": round(rcum, 4),
        })

    print(f"[backtest-v1.2] realistic: {len(realistic_results)} trades, "
          f"slippage_total={total_slippage_cost*100:.4f}%, "
          f"concentration_capped_days={n_concentration_capped_days}, "
          f"gross_capped_days={n_gross_capped_days}")

    # 7. Build NAV curve — start at $100k, add daily contribution as a % of NAV
    # Treat each contribution as a basis-point hit on NAV: NAV_t+1 = NAV_t * (1 + contribution_t/100)
    # since contributions are in percentage points
    nav_curve = []
    nav = INITIAL_NAV
    cum_contribution = 0.0
    for d in daily:
        ret_pct = d["contribution"] / 100.0  # contribution is in pct already
        nav = nav * (1 + ret_pct)
        cum_contribution += d["contribution"]
        nav_curve.append({
            "date": d["date"],
            "nav": round(nav, 2),
            "daily_pct": round(d["contribution"], 4),
            "cum_pct": round(cum_contribution, 4),
        })

    # 7a. Date range first
    dates = [r["logged_at"][:10] for r in results if r["logged_at"]]
    if not dates:
        dates = [r["checked_at"][:10] for r in results if r["checked_at"]]
    first_date = min(dates) if dates else None
    last_date = max(dates) if dates else None
    # Extend SPY fetch by 7 days on each side to ensure we cover trading days
    if first_date and last_date:
        try:
            sd = (datetime.fromisoformat(first_date) - timedelta(days=7)).strftime("%Y-%m-%d")
            ed = (datetime.fromisoformat(last_date) + timedelta(days=7)).strftime("%Y-%m-%d")
        except Exception:
            sd, ed = first_date, last_date
    else:
        sd, ed = first_date, last_date

    # 7b. Fetch SPY benchmark and align to nav_curve dates
    spy_prices = fetch_spy_window(sd, ed)
    spy_first_close = None
    spy_dates_sorted = sorted(spy_prices.keys())
    if spy_dates_sorted:
        spy_first_close = spy_prices[spy_dates_sorted[0]]

    # For each strategy nav_curve entry, find the closest SPY close (≤ same date or fallback prev)
    def closest_spy_close_at_or_before(d):
        # Walk backward through sorted list
        candidates = [k for k in spy_dates_sorted if k <= d]
        return spy_prices[candidates[-1]] if candidates else None

    if spy_first_close:
        for n in nav_curve:
            spy_close = closest_spy_close_at_or_before(n["date"])
            if spy_close:
                n["spy_nav"] = round(INITIAL_NAV * (spy_close / spy_first_close), 2)
                n["spy_pct"] = round((spy_close / spy_first_close - 1) * 100, 4)
            else:
                n["spy_nav"] = INITIAL_NAV
                n["spy_pct"] = 0.0

    # 8. Compute summary stats
    n_total = len(results)
    n_correct = sum(1 for r in results if r["correct"])
    total_contribution = sum(r["contribution"] for r in results)
    final_nav = nav_curve[-1]["nav"] if nav_curve else INITIAL_NAV
    nav_return_pct = (final_nav - INITIAL_NAV) / INITIAL_NAV * 100

    # SPY benchmark
    spy_final_nav = nav_curve[-1].get("spy_nav") if nav_curve else None
    spy_return_pct = nav_curve[-1].get("spy_pct") if nav_curve else None
    alpha_pct = (nav_return_pct - spy_return_pct) if spy_return_pct is not None else None

    # n_days
    n_days = (datetime.fromisoformat(last_date) - datetime.fromisoformat(first_date)).days + 1 if first_date and last_date else 0

    # Drawdown
    peak = INITIAL_NAV
    max_dd = 0.0
    for n in nav_curve:
        if n["nav"] > peak:
            peak = n["nav"]
        dd = (peak - n["nav"]) / peak * 100
        if dd > max_dd:
            max_dd = dd

    # Sharpe-ish: mean daily contribution / std × sqrt(252)
    daily_contribs = [d["contribution"] for d in daily]
    if len(daily_contribs) >= 5:
        mean_d = sum(daily_contribs) / len(daily_contribs)
        var = sum((x - mean_d) ** 2 for x in daily_contribs) / len(daily_contribs)
        std = var ** 0.5
        sharpe = (mean_d / std * (252 ** 0.5)) if std > 0 else None
    else:
        sharpe = None

    # 8b. v1.2 REALISTIC stats (post-friction)
    realistic_final_nav = realistic_nav_curve[-1]["nav"] if realistic_nav_curve else INITIAL_NAV
    realistic_return_pct = (realistic_final_nav - INITIAL_NAV) / INITIAL_NAV * 100
    realistic_alpha_pct = (realistic_return_pct - spy_return_pct) if spy_return_pct is not None else None
    # Drawdown
    rpeak = INITIAL_NAV
    realistic_max_dd = 0.0
    for n in realistic_nav_curve:
        if n["nav"] > rpeak:
            rpeak = n["nav"]
        dd = (rpeak - n["nav"]) / rpeak * 100
        if dd > realistic_max_dd:
            realistic_max_dd = dd
    # Sharpe
    rd_contribs = [d["contribution"] for d in realistic_daily_list]
    if len(rd_contribs) >= 5:
        rmean = sum(rd_contribs) / len(rd_contribs)
        rvar = sum((x - rmean) ** 2 for x in rd_contribs) / len(rd_contribs)
        rstd = rvar ** 0.5
        realistic_sharpe = (rmean / rstd * (252 ** 0.5)) if rstd > 0 else None
    else:
        realistic_sharpe = None
    # Total slippage in pct of NAV (charged across all trades, fully scaled)
    realistic_total_slippage_pct = round(
        sum(r["slippage_cost_pct"] for r in realistic_results), 4
    )

    # Attach SPY benchmark to realistic_nav_curve too
    if spy_first_close:
        for n in realistic_nav_curve:
            spy_close = closest_spy_close_at_or_before(n["date"])
            if spy_close:
                n["spy_nav"] = round(INITIAL_NAV * (spy_close / spy_first_close), 2)
                n["spy_pct"] = round((spy_close / spy_first_close - 1) * 100, 4)

    # 8c. v2.0 HONEST BACKTEST
    # ─────────────────────────────────────────────────────────────────
    # Lump-sum P&L on each trade's firing day — matching v1.2's daily
    # aggregation — but with two structural fixes:
    #   (1) Build a complete business-day calendar (Mon-Fri) from
    #       first_date to last_date and start every day at 0. v1.2's
    #       daily series only includes days where trades fired, which
    #       artificially shrinks the vol denominator.
    #   (2) Subtract risk-free rate (5%) from annualized return so
    #       Sharpe = (ann_return - rf) / ann_vol — the actual definition.
    # Then 1000-sample block bootstrap (5-day blocks) gives a Sharpe CI.
    #
    # This makes ZERO assumption about within-window daily marks (which
    # we don't have). It treats each trade as a single discrete P&L event
    # on logged_at, exactly as v1.2 does, then computes Sharpe on a
    # standard daily-return time-series with correct calendar coverage.
    #
    # Limitation acknowledged in method_description: this still uses
    # in-sample calibration weights (look-ahead bias). Walk-forward
    # calibration is v2.1 — requires loading historical weight snapshots
    # from justhodl-calibration-snapshotter.
    honest_summary = None
    honest_daily_curve = []
    try:
        if first_date and last_date:
            # 1. Build full business-day calendar
            sd_dt = datetime.fromisoformat(first_date).date()
            ed_dt = datetime.fromisoformat(last_date).date()
            biz_dates = []
            cur = sd_dt
            while cur <= ed_dt:
                if cur.weekday() < 5:  # Mon-Fri
                    biz_dates.append(cur.isoformat())
                cur += timedelta(days=1)
            biz_idx = {d: i for i, d in enumerate(biz_dates)}
            n_biz = len(biz_dates)

            # 2. Lump each realistic trade's net contribution onto its
            #    firing day (or roll forward to next biz day if weekend).
            honest_daily_pct = [0.0] * n_biz
            n_distributed = 0
            n_skipped = 0
            for tr in realistic_results:
                logged = (tr.get("logged_at") or "")[:10]
                if not logged:
                    n_skipped += 1
                    continue
                if logged not in biz_idx:
                    try:
                        d = datetime.fromisoformat(logged).date()
                        for _ in range(7):
                            if d.isoformat() in biz_idx:
                                logged = d.isoformat()
                                break
                            d += timedelta(days=1)
                    except Exception:
                        pass
                start_i = biz_idx.get(logged)
                if start_i is None:
                    n_skipped += 1
                    continue
                honest_daily_pct[start_i] += float(tr.get("realistic_contribution", 0) or 0)
                n_distributed += 1

            # 3. Build honest_daily_curve (NAV path on the honest series)
            hnav = INITIAL_NAV
            hcum = 0.0
            for i, d in enumerate(biz_dates):
                hnav = hnav * (1.0 + honest_daily_pct[i] / 100.0)
                hcum += honest_daily_pct[i]
                entry = {
                    "date": d,
                    "nav": round(hnav, 2),
                    "daily_pct": round(honest_daily_pct[i], 5),
                    "cum_pct": round(hcum, 4),
                }
                if spy_first_close:
                    spy_close = closest_spy_close_at_or_before(d)
                    if spy_close:
                        entry["spy_nav"] = round(INITIAL_NAV * (spy_close / spy_first_close), 2)
                        entry["spy_pct"] = round((spy_close / spy_first_close - 1) * 100, 4)
                honest_daily_curve.append(entry)

            # 4. Compute Sharpe with arithmetic annualization (standard
            #    hedge fund convention — stable for short windows, unlike
            #    geometric annualization which blows up when n_years << 1).
            n_obs = len(honest_daily_pct)
            mean_d = sum(honest_daily_pct) / n_obs if n_obs else 0.0
            var_d = sum((x - mean_d) ** 2 for x in honest_daily_pct) / n_obs if n_obs else 0.0
            std_d = var_d ** 0.5  # in percentage points / day
            final_nav_h = hnav
            n_years = n_obs / 252.0 if n_obs else 0.0

            # Arithmetic annualization (industry standard for daily-returns Sharpe)
            ann_return_arith_pct = mean_d * 252.0           # in pct/year
            ann_vol_arith_pct = std_d * (252.0 ** 0.5)      # in pct/year
            honest_sharpe = (
                (ann_return_arith_pct - RF_ANNUAL * 100.0) / ann_vol_arith_pct
                if ann_vol_arith_pct > 0 else None
            )

            # Data sufficiency gate — Sharpe estimates from <0.5y are noise.
            # Below this threshold, ann stats are reported as None and the
            # page surfaces a clear warning.
            DATA_SUFFICIENT_MIN_YEARS = 0.5
            data_sufficient = n_years >= DATA_SUFFICIENT_MIN_YEARS
            sufficiency_note = (
                None if data_sufficient else
                (f"Insufficient data: {n_obs} business days ({round(n_years,3)}y). "
                 f"Annualized Sharpe is unreliable for windows under {DATA_SUFFICIENT_MIN_YEARS}y. "
                 f"Use the unannualized period stats below. The window is constrained because the "
                 f"calibrator filters pre-2026-04-24 legacy outcomes via 30d TTL — "
                 f"window will widen as new outcomes accumulate.")
            )

            # 5. Block bootstrap for Sharpe confidence interval (arithmetic ann)
            import random
            rng = random.Random(BOOTSTRAP_SEED)
            sharpe_samples = []
            if n_obs >= BOOTSTRAP_BLOCK_LEN * 2:
                for _ in range(N_BOOTSTRAP):
                    sample = []
                    while len(sample) < n_obs:
                        start = rng.randint(0, max(0, n_obs - BOOTSTRAP_BLOCK_LEN))
                        sample.extend(honest_daily_pct[start:start + BOOTSTRAP_BLOCK_LEN])
                    sample = sample[:n_obs]
                    s_mean = sum(sample) / n_obs
                    s_var = sum((x - s_mean) ** 2 for x in sample) / n_obs
                    s_std = s_var ** 0.5
                    s_ann_ret = s_mean * 252.0                  # pct/yr (arithmetic)
                    s_ann_vol = s_std * (252.0 ** 0.5)          # pct/yr
                    if s_ann_vol > 0:
                        sharpe_samples.append((s_ann_ret - RF_ANNUAL * 100.0) / s_ann_vol)
                sharpe_samples.sort()
            if sharpe_samples:
                p5 = sharpe_samples[max(0, int(0.05 * len(sharpe_samples)))]
                p50 = sharpe_samples[len(sharpe_samples) // 2]
                p95 = sharpe_samples[min(len(sharpe_samples) - 1, int(0.95 * len(sharpe_samples)))]
            else:
                p5 = p50 = p95 = None

            # 6. Drawdown on honest curve
            hpeak = INITIAL_NAV
            honest_max_dd = 0.0
            for entry in honest_daily_curve:
                if entry["nav"] > hpeak:
                    hpeak = entry["nav"]
                dd = (hpeak - entry["nav"]) / hpeak * 100
                if dd > honest_max_dd:
                    honest_max_dd = dd

            # 7. Win rate at the daily-bar level
            n_pos_days = sum(1 for x in honest_daily_pct if x > 0)
            n_neg_days = sum(1 for x in honest_daily_pct if x < 0)
            n_flat_days = n_obs - n_pos_days - n_neg_days

            honest_summary = {
                "method": "lump_sum_on_firing_day_full_calendar_arithmetic_ann_with_rf_and_bootstrap",
                "rf_annual": RF_ANNUAL,
                "n_business_days": n_obs,
                "n_years": round(n_years, 3),
                "n_trades_distributed": n_distributed,
                "n_trades_skipped": n_skipped,
                "data_sufficient": data_sufficient,
                "data_sufficiency_min_years": DATA_SUFFICIENT_MIN_YEARS,
                "data_sufficiency_note": sufficiency_note,
                "initial_nav": INITIAL_NAV,
                "final_nav": round(final_nav_h, 2),
                # PERIOD stats (unannualized) — always reliable regardless of window
                "period_total_return_pct": round((final_nav_h / INITIAL_NAV - 1) * 100, 4),
                "period_max_drawdown_pct": round(honest_max_dd, 4),
                "period_n_business_days": n_obs,
                "period_alpha_vs_spy_pct": round((final_nav_h / INITIAL_NAV - 1) * 100 - (spy_return_pct or 0), 4)
                                            if spy_return_pct is not None else None,
                # ANNUALIZED stats — gated by data_sufficient. Reported as raw numbers
                # for transparency but consumers should display them only if sufficient.
                "total_return_pct": round((final_nav_h / INITIAL_NAV - 1) * 100, 4),  # period total (kept for back-compat)
                "annualized_return_pct": round(ann_return_arith_pct, 4),
                "annualized_vol_pct": round(ann_vol_arith_pct, 4),
                "max_drawdown_pct": round(honest_max_dd, 4),
                "sharpe_point": round(honest_sharpe, 4) if honest_sharpe is not None else None,
                "sharpe_p5": round(p5, 4) if p5 is not None else None,
                "sharpe_median": round(p50, 4) if p50 is not None else None,
                "sharpe_p95": round(p95, 4) if p95 is not None else None,
                "n_bootstrap_samples": len(sharpe_samples),
                "n_pos_days": n_pos_days,
                "n_neg_days": n_neg_days,
                "n_flat_days": n_flat_days,
                "daily_hit_rate": round(n_pos_days / max(n_obs, 1), 4),
                "alpha_vs_spy_pct": round((final_nav_h / INITIAL_NAV - 1) * 100 - (spy_return_pct or 0), 4)
                                    if spy_return_pct is not None else None,
                "known_limitations": [
                    "Window currently <0.5y because calibrator filters pre-2026-04-24 legacy outcomes via 30d TTL — annualized Sharpe gated by data_sufficient",
                    "In-sample calibration weights (look-ahead bias) — fixed in v2.1 with walk-forward",
                    "No daily mark-to-market — trades are lumped on firing day, real positions accrue P&L over holding period",
                    "Survivorship bias — outcomes only include scored trades (delisted positions excluded)",
                ],
            }
            print(f"[backtest-v2.0.1-honest] sharpe={honest_sharpe} "
                  f"[p5={p5}, p95={p95}], n_biz_days={n_obs}, n_years={n_years:.3f}, "
                  f"sufficient={data_sufficient}, "
                  f"trades={n_distributed}/{n_distributed + n_skipped}, "
                  f"ann_ret_arith={ann_return_arith_pct:.2f}%, ann_vol={ann_vol_arith_pct:.2f}%, "
                  f"period_total={(final_nav_h/INITIAL_NAV-1)*100:.2f}%")
    except Exception as e:
        import traceback
        print(f"[backtest-v2.0] ERROR: {e}\n{traceback.format_exc()}")
        honest_summary = {"error": str(e)}
        honest_daily_curve = []

    # 8d. v2.1 WALK-FORWARD CALIBRATION
    # ─────────────────────────────────────────────────────────────────
    # Resolves each trade's weight from the calibration snapshot that
    # was in effect at the trade's logged_at date — eliminates the
    # in-sample look-ahead bias that v1.x and v2.0.1 still carry.
    #
    # When the snapshotter has limited history (e.g., 2 weeks since
    # bootstrap), trades pre-dating the earliest snapshot can't be
    # walk-forward-resolved and are tracked in n_trades_predates.
    # Coverage stat tells the reader how trustworthy the v2.1 number is.
    walkforward_summary = None
    walkforward_daily_curve = []
    try:
        weight_history, wh_info = load_weight_history()
        print(f"[backtest-v2.1] weight_history: {wh_info}")

        if not weight_history:
            walkforward_summary = {
                "method": "walk_forward_calibration",
                "available": False,
                "reason": (wh_info.get("error")
                           or "no calibration snapshots available — "
                              "calibration-snapshotter runs Sundays 12:00 UTC, "
                              "first snapshot needed before walk-forward can run"),
                "snapshots_info": wh_info,
            }
        else:
            # Re-iterate outcomes with walk-forward weight resolution
            wf_results = []
            n_wf_resolved = 0
            n_wf_predates = 0
            n_wf_no_snapshot_for_signal = 0
            n_wf_no_return = 0

            for o in outcomes:  # already deduped in section 2a
                stype = o.get("signal_type")
                if not stype:
                    continue
                window = o.get("window_key")
                logged_at = (o.get("logged_at") or "")          # FULL timestamp: the decision time (INST-09)

                w, src = resolve_weight_walkforward(stype, logged_at, weight_history)
                if w is None:
                    if src == "trade_predates_all_snapshots":
                        n_wf_predates += 1
                    else:
                        n_wf_no_snapshot_for_signal += 1
                    continue

                inner = o.get("outcome") or {}
                ret = to_float(inner.get("excess_return"))
                if ret is None:
                    ret = to_float(inner.get("return_pct"))
                if ret is None:
                    n_wf_no_return += 1
                    continue

                pred = o.get("predicted_dir")
                sign = dir_sign(pred)
                if sign == 0:
                    correct = bool(o.get("correct"))
                    contribution = POSITION_SIZE * w * (abs(ret) if correct else -abs(ret))
                else:
                    contribution = POSITION_SIZE * w * sign * ret

                # Apply v1.2 frictions (slippage only — concentration/gross
                # caps would require re-running the day-aggregation. Slippage
                # is the dominant friction for individual contribution.)
                size_pct = POSITION_SIZE * abs(w)
                slip = size_pct * (SLIPPAGE_BPS_PER_LEG * 2) / 10000  # 10bps round-trip
                net_contribution = contribution - slip * 100  # net contribution in pct of NAV

                wf_results.append({
                    "outcome_id": o.get("outcome_id"),
                    "signal_type": stype,
                    "weight": w,
                    "weight_source": src,
                    "actual_return": ret,
                    "correct": bool(o.get("correct")),
                    "raw_contribution": round(contribution, 4),
                    "slippage_cost_pct": round(slip * 100, 4),
                    "realistic_contribution": round(net_contribution, 4),
                    "logged_at": logged_at,
                    "window_key": window,
                })
                n_wf_resolved += 1

            # Sort by logged_at
            wf_results.sort(key=lambda x: x.get("logged_at") or "")

            # Build full business-day daily curve (lump-sum on firing day)
            if first_date and last_date and wf_results:
                sd_dt = datetime.fromisoformat(first_date).date()
                ed_dt = datetime.fromisoformat(last_date).date()
                biz_dates = []
                cur = sd_dt
                while cur <= ed_dt:
                    if cur.weekday() < 5:
                        biz_dates.append(cur.isoformat())
                    cur += timedelta(days=1)
                biz_idx = {d: i for i, d in enumerate(biz_dates)}
                n_biz = len(biz_dates)
                wf_daily_pct = [0.0] * n_biz
                wf_n_distributed = 0
                wf_n_skipped = 0
                for tr in wf_results:
                    logged = (tr.get("logged_at") or "")[:10]
                    if logged not in biz_idx:
                        # roll forward from weekend
                        try:
                            d = datetime.fromisoformat(logged).date()
                            for _ in range(7):
                                if d.isoformat() in biz_idx:
                                    logged = d.isoformat()
                                    break
                                d += timedelta(days=1)
                        except Exception:
                            pass
                    start_i = biz_idx.get(logged)
                    if start_i is None:
                        wf_n_skipped += 1
                        continue
                    wf_daily_pct[start_i] += float(tr.get("realistic_contribution", 0) or 0)
                    wf_n_distributed += 1

                # NAV curve
                wf_nav = INITIAL_NAV
                wf_cum = 0.0
                for i, d in enumerate(biz_dates):
                    wf_nav = wf_nav * (1.0 + wf_daily_pct[i] / 100.0)
                    wf_cum += wf_daily_pct[i]
                    walkforward_daily_curve.append({
                        "date": d,
                        "nav": round(wf_nav, 2),
                        "daily_pct": round(wf_daily_pct[i], 5),
                        "cum_pct": round(wf_cum, 4),
                    })

                # Stats
                wf_n_obs = n_biz
                wf_mean = sum(wf_daily_pct) / wf_n_obs if wf_n_obs else 0.0
                wf_var = sum((x - wf_mean) ** 2 for x in wf_daily_pct) / wf_n_obs if wf_n_obs else 0.0
                wf_std = wf_var ** 0.5
                wf_n_years = wf_n_obs / 252.0
                wf_ann_ret_pct = wf_mean * 252.0
                wf_ann_vol_pct = wf_std * (252.0 ** 0.5)
                wf_sharpe = ((wf_ann_ret_pct - RF_ANNUAL * 100.0) / wf_ann_vol_pct
                             if wf_ann_vol_pct > 0 else None)

                # Drawdown
                wf_peak = INITIAL_NAV
                wf_max_dd = 0.0
                for entry in walkforward_daily_curve:
                    if entry["nav"] > wf_peak:
                        wf_peak = entry["nav"]
                    dd = (wf_peak - entry["nav"]) / wf_peak * 100
                    if dd > wf_max_dd:
                        wf_max_dd = dd

                wf_n_pos = sum(1 for x in wf_daily_pct if x > 0)
                wf_n_neg = sum(1 for x in wf_daily_pct if x < 0)

                # Coverage: what fraction of total trades made it into walk-forward?
                total_trades = len(outcomes)
                coverage = n_wf_resolved / max(total_trades, 1)

                walkforward_summary = {
                    "method": "walk_forward_calibration",
                    "available": True,
                    "n_snapshots": wh_info.get("n_snapshots"),
                    "snapshots_earliest": wh_info.get("earliest_week_start"),
                    "snapshots_latest": wh_info.get("latest_week_end"),
                    # Coverage stats — how trustworthy is this number?
                    "n_trades_total": total_trades,
                    "n_trades_walkforward_resolved": n_wf_resolved,
                    "n_trades_predates_snapshots": n_wf_predates,
                    "n_trades_signal_missing_in_snapshot": n_wf_no_snapshot_for_signal,
                    "coverage_pct": round(coverage * 100, 2),
                    # audit 2026-09-08 INST-10: this series books each trade's COMPLETED horizon return on its
                    # entry day, ignores overlapping exposure, gross/concentration caps, costs and the intraperiod
                    # path. It is a SIGNAL-ATTRIBUTION curve, not a daily-marked, capital-constrained portfolio NAV,
                    # and it is never promoted to a headline performance claim (a daily-marked ledger is Release C3).
                    "curve_semantics": "signal_attribution",
                    "curve_semantics_note": "each trade's completed horizon return is credited on its signal date; no daily marks, no overlap/gross/concentration constraints, no costs, borrow or financing; interim drawdowns inside a horizon are invisible here",
                    "tradable_portfolio_nav": False,
                    "headline_eligible": False,
                    "point_in_time_rule": wh_info.get("point_in_time_rule"),
                    # Whether the coverage/window are large enough for the ATTRIBUTION number to be meaningful
                    "data_sufficient": (wf_n_years >= 0.5 and coverage >= 0.5),
                    "data_sufficiency_note": (
                        f"walk-forward coverage {round(coverage*100,1)}%, "
                        f"window {wf_n_obs} biz days ({round(wf_n_years,3)}y). "
                        f"{'attribution statistics meaningful' if (wf_n_years >= 0.5 and coverage >= 0.5) else 'NOT YET MEANINGFUL — wait for more snapshots and/or longer window'}. "
                        f"Never a headline NAV: see curve_semantics."
                    ),
                    # Period stats (always reliable)
                    "n_business_days": wf_n_obs,
                    "n_years": round(wf_n_years, 3),
                    "initial_nav": INITIAL_NAV,
                    "final_nav": round(wf_nav, 2),
                    "period_total_return_pct": round((wf_nav / INITIAL_NAV - 1) * 100, 4),
                    "period_max_drawdown_pct": round(wf_max_dd, 4),
                    "period_alpha_vs_spy_pct": round(((wf_nav / INITIAL_NAV - 1) * 100) - (spy_return_pct or 0), 4)
                                                if spy_return_pct is not None else None,
                    "n_pos_days": wf_n_pos,
                    "n_neg_days": wf_n_neg,
                    "daily_hit_rate": round(wf_n_pos / max(wf_n_obs, 1), 4),
                    # Annualized stats — gated by data_sufficient
                    "annualized_return_pct": round(wf_ann_ret_pct, 4),
                    "annualized_vol_pct": round(wf_ann_vol_pct, 4),
                    "sharpe_point": round(wf_sharpe, 4) if wf_sharpe is not None else None,
                    "sharpe_semantics": "Sharpe of the signal-attribution series, not of a tradable book",
                    "rf_annual": RF_ANNUAL,
                    "fetch_errors": wh_info.get("fetch_errors") or [],
                }
                print(f"[backtest-v2.1-walkforward] coverage={round(coverage*100,1)}%, "
                      f"sharpe={wf_sharpe}, "
                      f"trades_resolved={n_wf_resolved}/{total_trades} "
                      f"(predates={n_wf_predates}, no_signal={n_wf_no_snapshot_for_signal})")
            else:
                walkforward_summary = {
                    "method": "walk_forward_calibration",
                    "available": False,
                    "reason": "no trades resolved — likely all trades pre-date earliest snapshot",
                    "snapshots_info": wh_info,
                    "n_trades_predates_snapshots": n_wf_predates,
                    "n_trades_signal_missing_in_snapshot": n_wf_no_snapshot_for_signal,
                }
    except Exception as e:
        import traceback
        print(f"[backtest-v2.1] ERROR: {e}\n{traceback.format_exc()}")
        walkforward_summary = {"error": str(e), "method": "walk_forward_calibration"}
        walkforward_daily_curve = []

    # 9. Build full results
    results_doc = {
        "v": "2.1",
        "audit_version": "2026-09-09.1",
        "generated_at": now.isoformat(),
        "method": "v2_1_walkforward_calibration_with_v2_0_1_honest_baseline",
        "method_description": "Signal attribution only. Completed horizon returns are assigned to decision dates; these series are not daily portfolio NAV or investable performance. Immutable calibration versions are joined in UTC. All performance publication is blocked pending a complete marked ledger.",
        "constants": {
            "POSITION_SIZE": POSITION_SIZE,
            "SLIPPAGE_BPS_PER_LEG": SLIPPAGE_BPS_PER_LEG,
            "CONCENTRATION_CAP": CONCENTRATION_CAP,
            "GROSS_EXPOSURE_CAP": GROSS_EXPOSURE_CAP,
            "RF_ANNUAL": RF_ANNUAL,
            "N_BOOTSTRAP": N_BOOTSTRAP,
            "BOOTSTRAP_BLOCK_LEN": BOOTSTRAP_BLOCK_LEN,
        },
        "summary": {
            "n_outcomes": n_total,
            "n_correct": n_correct,
            "win_rate": round(n_correct / max(n_total, 1), 4),
            "n_signals": len(by_signal),
            "first_date": first_date,
            "last_date": last_date,
            "n_days": n_days,
            "total_contribution_pct": round(total_contribution, 4),
            "initial_nav": INITIAL_NAV,
            "final_nav": round(final_nav, 2),
            "total_return_pct": round(nav_return_pct, 4),
            "max_drawdown_pct": round(max_dd, 4),
            "sharpe_proxy": round(sharpe, 4) if sharpe is not None else None,
            "spy_final_nav": round(spy_final_nav, 2) if spy_final_nav is not None else None,
            "spy_return_pct": round(spy_return_pct, 4) if spy_return_pct is not None else None,
            "alpha_vs_spy_pct": round(alpha_pct, 4) if alpha_pct is not None else None,
            "skipped_no_weight": skipped_no_weight,
            "weights_from": dict(WEIGHTS_FROM),
            "skipped_no_return": skipped_no_return,
            # Horizon attribution (v1.1)
            "n_horizon_weighted": n_horizon_weighted,
            "n_flat_weighted": n_flat_weighted,
            "horizon_breakdown": dict(horizon_breakdown),
        },
        "realistic_summary": {
            "n_trades": len(realistic_results),
            "initial_nav": INITIAL_NAV,
            "final_nav": round(realistic_final_nav, 2),
            "total_return_pct": round(realistic_return_pct, 4),
            "max_drawdown_pct": round(realistic_max_dd, 4),
            "sharpe_proxy": round(realistic_sharpe, 4) if realistic_sharpe is not None else None,
            "alpha_vs_spy_pct": round(realistic_alpha_pct, 4) if realistic_alpha_pct is not None else None,
            "total_slippage_cost_pct": realistic_total_slippage_pct,
            "n_concentration_capped_days": n_concentration_capped_days,
            "n_gross_capped_days": n_gross_capped_days,
            "n_total_days": len(realistic_daily_list),
            "friction_drag_pct": round(nav_return_pct - realistic_return_pct, 4),
        },
        "honest_summary": honest_summary,
        "walkforward_summary": walkforward_summary,
        "by_signal": signal_summary,
        "daily": daily,
        "nav_curve": nav_curve,
        "realistic_daily": realistic_daily_list,
        "realistic_nav_curve": realistic_nav_curve,
        "honest_daily_curve": honest_daily_curve,
        "walkforward_daily_curve": walkforward_daily_curve,
    }

    gate_performance_results(results_doc, now.isoformat())

    # Slim summary for fast page loads
    summary_doc = {
        "v": "2.1",
        "audit_version": "2026-09-09.1",
        "generated_at": now.isoformat(),
        "summary": results_doc["summary"],
        "realistic_summary": results_doc["realistic_summary"],
        "honest_summary": results_doc["honest_summary"],
        "walkforward_summary": results_doc["walkforward_summary"],
        "constants": results_doc["constants"],
        "publication": results_doc["publication"],
        "portfolio_performance": results_doc["portfolio_performance"],
        "historical_inputs": results_doc["historical_inputs"],
        "top_5_contributors": signal_summary[:5],
        "bottom_5_contributors": signal_summary[-5:] if len(signal_summary) >= 5 else signal_summary,
    }

    duration = round(time.time() - started, 2)
    results_doc["duration_s"] = duration
    summary_doc["duration_s"] = duration

    # 10. Write to S3
    full_body = json.dumps(results_doc, default=str).encode("utf-8")
    summary_body = json.dumps(summary_doc, default=str).encode("utf-8")
    if isinstance(event, dict) and event.get("mode") == "validate_only":
        return {"ok": True, "validation_only": True, "schema_version": "audit-accounting-1.0",
                "status": results_doc["publication"]["status"], "artifact_size_bytes": len(full_body)}
    S3.put_object(Bucket=BUCKET, Key="backtest/results.json", Body=full_body,
                  ContentType="application/json", CacheControl="public, max-age=600")
    S3.put_object(Bucket=BUCKET, Key="backtest/summary.json", Body=summary_body,
                  ContentType="application/json", CacheControl="public, max-age=600")

    print(f"[backtest] wrote backtest/results.json ({len(full_body):,}b) and summary.json ({len(summary_body):,}b)")
    print(f"[backtest] {n_total} outcomes, {n_correct} correct ({n_correct/max(n_total,1)*100:.1f}%)")
    print(f"[backtest] strategy: ${final_nav:.0f}  return={nav_return_pct:+.2f}%   SPY: ${spy_final_nav}  return={spy_return_pct}%   alpha={alpha_pct}")
    print(f"[backtest] window={first_date} → {last_date} ({n_days} days)  max_dd={max_dd:.2f}%  sharpe={sharpe}")

    return {
        "statusCode": 200,
        "body": json.dumps({
            "n_outcomes": n_total,
            "total_return_pct": round(nav_return_pct, 4),
            "final_nav": round(final_nav, 2),
            "spy_return_pct": round(spy_return_pct, 4) if spy_return_pct is not None else None,
            "alpha_vs_spy_pct": round(alpha_pct, 4) if alpha_pct is not None else None,
            "max_dd_pct": round(max_dd, 4),
            "sharpe": round(sharpe, 4) if sharpe is not None else None,
            "n_signals": len(by_signal),
            "n_horizon_weighted": n_horizon_weighted,
            "n_flat_weighted": n_flat_weighted,
            "horizon_breakdown": dict(horizon_breakdown),
            # v1.2 realistic stats
            "realistic_return_pct": round(realistic_return_pct, 4),
            "realistic_sharpe": round(realistic_sharpe, 4) if realistic_sharpe is not None else None,
            "realistic_alpha_pct": round(realistic_alpha_pct, 4) if realistic_alpha_pct is not None else None,
            "realistic_max_dd_pct": round(realistic_max_dd, 4),
            "friction_drag_pct": round(nav_return_pct - realistic_return_pct, 4),
            "n_concentration_capped_days": n_concentration_capped_days,
            "n_gross_capped_days": n_gross_capped_days,
            "headline_eligible": False, "curve_semantics": "signal_attribution",
            # Historical attribution diagnostics only
            "honest_sharpe_point": (honest_summary or {}).get("sharpe_point"),
            "honest_sharpe_p5": (honest_summary or {}).get("sharpe_p5"),
            "honest_sharpe_median": (honest_summary or {}).get("sharpe_median"),
            "honest_sharpe_p95": (honest_summary or {}).get("sharpe_p95"),
            "honest_annualized_return_pct": (honest_summary or {}).get("annualized_return_pct"),
            "honest_annualized_vol_pct": (honest_summary or {}).get("annualized_vol_pct"),
            "honest_max_drawdown_pct": (honest_summary or {}).get("max_drawdown_pct"),
            "honest_n_business_days": (honest_summary or {}).get("n_business_days"),
            "duration_s": duration,
        }),
    }

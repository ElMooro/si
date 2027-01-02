"""
auction_crisis_v2.py — legacy heuristic and descriptive observation module.

Adds 7 NEW analytical layers on top of the existing 6-indicator engine:
  1. TENOR DECOMPOSITION
       Per-bucket stress scores so users see WHERE stress concentrates
       (bills_lt_90d, bills_gte_90d, coupons_lt_3y, coupons_gt_3y, tips, frn)

  2. FORWARD AUCTION CALENDAR
       Pull next 30 days of upcoming auctions from Treasury Direct,
       compute a forward stress score for each based on tenor's current
       state + cross-tenor patterns + size vs trailing avg

  3. HISTORICAL ANALOG MATCHING
       Preserve every legacy reference and narrative as unverified input.
       No similarity or ranking is available without comparable original
       security observations, feature definitions and dated outcome series.

  4. CROSS-SIGNALS FROM FRED
       Dated context from five reported FRED series; no independent
       corroboration, funding-crisis or investor-motive inference:
         - Same-date SOFR - IORB
         - Broad trade-weighted dollar index and dated target comparison
         - 10Y - 2Y curve slope
         - Reported forward inflation compensation

  5. COMPOSITE HISTORY
       30-day rolling time series of the composite score so the page
       can chart trajectory and identify regime-change points

  6. TAIL RISK CONCERN SCORES
       Uncalibrated model produces 3 concern scores (legacy names retained):
         - Soft-demand concern (deprecated failed-auction alias retained)
         - Regime-threshold concern from legacy momentum/proximity
         - Supply concern from dated rates and dollar context

  7. ACTIONABLE TRIGGERS
       Specific named thresholds that would flip the regime, with current
       distance-to-trigger and historical precedent ("last hit on…")

This module includes FRED/Treasury HTTP acquisition and legacy caches.
The orchestrator in lambda_function.py retains source evidence and merges
descriptive measurements and unvalidated heuristics into the output JSON.
"""
import json
import hashlib
import time
from auction_issuance import apply_overlay
from auction_weighting import weighted_summary
from auction_scoring import numeric
import auction_benchmarks
import auction_forward
import auction_concerns
import auction_reference_catalog
import auction_cross_observations
import auction_fred_originals
from copy import deepcopy
import auction_calendar
import math
import os
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Tuple
from managed_secret import managed_secret  # audit 2026-09-08 INST-06: no literal credentials


FRED_KEY = managed_secret(('FRED_API_KEY', 'FRED_KEY'), ("/justhodl/fred/api-key",))


# ═════════════════════════════════════════════════════════════════════
# 1. TENOR DECOMPOSITION
# ═════════════════════════════════════════════════════════════════════

# Display order + human-readable labels
TENOR_LABELS = {
    "bills_lt_90d":   "T-Bills < 90d",
    "bills_gte_90d":  "T-Bills 13w-52w",
    "coupons_lt_3y":  "Notes 2y-3y",
    "coupons_gt_3y":  "Notes/Bonds 5y-30y",
    "tips":           "TIPS (Inflation-Linked)",
    "frn":            "Floating Rate Notes",
}

TENOR_RISK_PROFILE = {
    # When THIS tenor is stressed, what does it imply?
    "bills_lt_90d":   "Flight-to-safety pattern. Money parking. Usually first signal.",
    "bills_gte_90d":  "Term funding stress. Less acute but more persistent.",
    "coupons_lt_3y":  "Front-end dislocation. Often coincides with Fed expectations shift.",
    "coupons_gt_3y":  "Long-duration absorption stress. Dealer balance-sheet limit signal.",
    "tips":           "Inflation-expectations dislocation. Real-rate stress.",
    "frn":            "Banking-sector funding alternative. Marginal signal.",
}


def compute_tenor_decomposition(scored_auctions: List[dict],
                                  window_days: int = 14) -> Dict[str, dict]:
    """Aggregate stress scores per tenor bucket over the rolling window.

    Returns dict keyed by tenor with:
      - n_auctions     : count in window
      - composite      : size-weighted average composite score
      - max_composite  : worst single auction
      - latest_date    : most recent auction in this bucket
      - dominant_signal: name of indicator that fired most often
      - label          : human-readable label
      - risk_profile   : narrative about this tenor's stress meaning
      - rank           : 1 = most stressed, N = least
    """
    today = datetime.now(timezone.utc).date()
    cutoff = today - timedelta(days=window_days)

    out: Dict[str, dict] = {}
    for tenor in TENOR_LABELS:
        bucket = [a for a in scored_auctions
                    if a.get("tenor_bucket") == tenor
                    and a.get("auction_date")
                    and cutoff <= _parse_date(a["auction_date"]) <= today]
        if not bucket:
            out[tenor] = {
                "n_auctions":      0,
                "composite":       None,
                "max_composite":   None,
                "latest_date":     None,
                "dominant_signal": None,
                "label":           TENOR_LABELS[tenor],
                "risk_profile":    TENOR_RISK_PROFILE[tenor],
            }
            continue

        weighting = weighted_summary(bucket)
        weighted = weighting['composite']

        known_scores = [numeric(a.get("composite_score")) for a in bucket]
        max_comp = max(known_scores) if all(value is not None for value in known_scores) else None

        signal_fires: Dict[str, int] = {}
        for a in bucket:
            for sig, sc in (a.get("indicator_scores") or {}).items():
                if numeric(sc) is not None and sc >= 50:
                    signal_fires[sig] = signal_fires.get(sig, 0) + 1
        dom_sig = max(signal_fires, key=signal_fires.get) if signal_fires else None

        out[tenor] = {
            "n_auctions":      len(bucket),
            "composite":       round(weighted, 1) if weighted is not None else None,
            "weighting_quality": weighting,
            "max_composite":   round(max_comp, 1) if max_comp is not None else None,
            "latest_date":     max(a.get("auction_date") for a in bucket if a.get("auction_date")),
            "dominant_signal": dom_sig,
            "label":           TENOR_LABELS[tenor],
            "risk_profile":    TENOR_RISK_PROFILE[tenor],
        }

    # Rank tenors by composite (descending — most stressed = rank 1)
    ranked = sorted(
        [(k, v["composite"]) for k, v in out.items() if v.get("composite") is not None],
        key=lambda x: x[1] or -1, reverse=True,
    )
    for i, (k, _) in enumerate(ranked):
        out[k]["rank"] = i + 1

    return out


# ═════════════════════════════════════════════════════════════════════
# 2. FORWARD AUCTION CALENDAR
# ═════════════════════════════════════════════════════════════════════

TREASURY_UPCOMING_URL = "https://www.treasurydirect.gov/TA_WS/securities/upcoming?format=json"


def fetch_upcoming_auctions(days_ahead: int = 30, source_out=None) -> List[dict]:
    """One bounded native request; failure raises, complete empty is an array.

    The optional journal receives the whole response only after validation.
    No additional request, cache fallback or partial-body publication is used.
    """
    started = datetime.now(timezone.utc).isoformat()
    req = urllib.request.Request(TREASURY_UPCOMING_URL, headers={
        "User-Agent": "justhodl-auction-crisis-detector/2.0", "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=20) as response:
        raw = response.read(auction_calendar.MAX_BYTES+1)
        status = response.status
        final_url = response.geturl()
        declared_length = getattr(response, 'headers', {}).get('Content-Length')
        if declared_length is not None:
            if not isinstance(declared_length, str) or not declared_length.strip().isascii() or not declared_length.strip().isdigit() or len(declared_length.strip()) > 10:
                raise ValueError('Invalid calendar Content-Length')
            declared_length = int(declared_length.strip())
    acquired = datetime.now(timezone.utc).isoformat()
    frame = {'request_url':TREASURY_UPCOMING_URL, 'response_url':final_url,
             'http_status':status, 'started_at':started, 'acquired_at':acquired,
             'content_length':declared_length, 'raw':raw}
    output = auction_calendar.build(frame, auction_calendar.clock(acquired).date().isoformat(), days_ahead, acquired)
    if source_out is not None:
        source_out.append(frame)
    return output['selected_auctions']


def predict_auction_stress(upcoming: dict, tenor_decomp: Dict[str, dict],
                            recent_history: List[dict]) -> dict:
    """Complete-input legacy heuristic; no forecast confidence or missing imputation."""
    return auction_forward.calculate(upcoming, tenor_decomp, recent_history,
                                      datetime.now(timezone.utc).date())


def build_forward_calendar(upcoming: List[dict], tenor_decomp: Dict[str, dict],
                            recent_history: List[dict]) -> List[dict]:
    """Attach a dated, explicitly unvalidated heuristic, retaining every calendar row."""
    out = []
    for u in upcoming:
        forecast = predict_auction_stress(u, tenor_decomp, recent_history)
        out.append({**u, "forecast": forecast})
    return out


# ═════════════════════════════════════════════════════════════════════
# 3. HISTORICAL ANALOG MATCHING
# ═════════════════════════════════════════════════════════════════════

# Each anchor includes WHAT HAPPENED NEXT — used for forward implication
ANALOG_OUTCOMES = {
    "2008-09-17": {
        "context":   "Day after Lehman bankruptcy. Money markets seized.",
        "what_next": "AIG bailout next day. TARP voted down 9/29. S&P -45% over next 6 months. 2y yield collapsed -100bp in 2 weeks.",
        "duration":  "Crisis acute for 8-10 weeks. Full resolution into Q1 2009.",
    },
    "2008-09-18": {
        "context":   "Same week — Reserve Primary Fund broke the buck. Bill auction tail extreme.",
        "what_next": "Same arc — Lehman aftermath. Indirect bidders collapsed to 29%.",
        "duration":  "Multi-quarter crisis. Federal funds rate to zero by Dec.",
    },
    "2008-09-23": {
        "context":   "Bill auction with AAH=6.92 — extreme low-end clustering.",
        "what_next": "Continued through Oct 8. TIPS auction also stressed.",
        "duration":  "Bill stress lasted ~4 months.",
    },
    "2008-10-08": {
        "context":   "TIPS auction at the height of Q4 2008 crisis. Real yields elevated.",
        "what_next": "S&P bottom in March 2009. 5y TIPS yields normalized over Q1-Q2 2009.",
        "duration":  "Real yield distortion persisted into 2010.",
    },
    "2020-03-11": {
        "context":   "Day WHO declared pandemic. Pre-Fed bazooka. Risk-off cascade beginning.",
        "what_next": "Mar 15 Fed cut to zero + QE. Mar 23 unlimited QE announced. S&P +75% by Sep 2020.",
        "duration":  "Acute panic 3-4 weeks. Full risk-on regime by August.",
    },
    "2020-03-19": {
        "context":   "Peak COVID panic. AAH=53.83, indirect collapse to 46%. Funding stress acute.",
        "what_next": "Mar 23 unlimited QE + Main Street Lending. Lowest stock price 3 days later.",
        "duration":  "Acute for 3 weeks, then explosive recovery.",
    },
    "2020-03-26": {
        "context":   "First post-bazooka auction. BTC=4.74 = MASSIVE demand for safe assets at zero.",
        "what_next": "Demand for Treasuries continued through April. Equity recovery began.",
        "duration":  "Stampede pattern lasted ~6 weeks.",
    },
    "2021-10-21": {
        "context":   "Late-cycle complacency. Crypto top imminent (Nov 8). BTC=3.52 (modestly elevated).",
        "what_next": "Crypto peak Nov 8. S&P peak Jan 2022. -25% drawdown into Oct 2022.",
        "duration":  "Inflation regime + tightening cycle began Jan 2022.",
    },
    "2024-04-10": {
        "context":   "Normal market. Sticky inflation backdrop. Healthy auction.",
        "what_next": "Continued normalization. Rate-cut hopes deferred to Sep.",
        "duration":  "Multi-quarter normal regime.",
    },
    "2024-10-09": {
        "context":   "Historical comparison: 99.31% of bids at the high yield were allotted. AAH is proration, not a yield tail or dealer share.",
        "what_next": "Continued normalization. Fed cut 50bp in Sep had been absorbed.",
        "duration":  "Normal regime persisted.",
    },
}


def build_indicator_vector(scored_auctions: List[dict], window_days: int = 14) -> List[float]:
    """Build a 6-dimensional vector representing current crisis posture.

    Dimensions (each 0-100, normalized):
      [0] zero_rate_floor — bills stress
      [1] btc_extreme    — demand anomaly
      [2] tail_stress    — AAH dispersion
      [3] pd_absorption  — dealer takedown
      [4] indirect_collapse — indirect participation
      [5] issuance_anomaly — supply

    Returns vector of 6 floats.
    """
    today = datetime.now(timezone.utc).date()
    cutoff = today - timedelta(days=window_days)
    recent = [a for a in scored_auctions
                if a.get("auction_date") and cutoff <= _parse_date(a["auction_date"]) <= today]

    if not recent:
        return [None] * 6

    signal_keys = ["zero_rate_floor", "btc_extreme", "tail_stress",
                    "pd_absorption", "indirect_collapse"]
    vector = []
    for key in signal_keys:
        # Inapplicable or missing is not a measured zero. Unscorable rows
        # cannot disappear into an apparently complete historical comparison.
        values = [numeric((a.get("indicator_scores") or {}).get(key)) for a in recent
                  if key in (a.get("indicator_scores") or {})]
        invalid_population = any((a.get('score_quality') or {}).get('status') in
                                 ('missing_inputs', 'unsupported_instrument') for a in recent)
        vector.append(max(values) if values and all(v is not None for v in values) and not invalid_population else None)

    vector.append(None)  # issuance is supplied by the caller, never imputed

    return vector


def anchor_vector(anchor: dict) -> List[float]:
    """Preserved legacy mapping; not used by the native reference catalog.

    This mapping is incompatible with the actual instrument-specific primitive.
    Its implicit zeroes and mixed quote bases do not define comparable evidence.
    """
    btc = anchor.get("btc")
    low_rate = anchor.get("low_rate")
    aah = anchor.get("aah")
    pd_share = anchor.get("pd_share_pct")
    indirect = anchor.get("indirect_share_pct")

    # Map to indicator scores using same logic as live engine
    # 1. zero_rate_floor (low_rate, only for bills — bills had low_rate=0 in 2008)
    zrf = 100.0 if (low_rate is not None and low_rate < 0.01) else 0.0

    # 2. btc_extreme — extreme high OR extreme low
    if btc is not None:
        if btc >= 4.5:   bte = 100.0
        elif btc >= 3.5: bte = 70.0
        elif btc <= 1.8: bte = 100.0
        elif btc <= 2.0: bte = 70.0
        else:            bte = 0.0
    else:
        bte = 0.0

    # 3. tail_stress (AAH extremes either direction)
    if aah is not None:
        if aah < 15 or aah > 95: ts = 75.0
        elif aah < 25 or aah > 90: ts = 50.0
        else:                     ts = 0.0
    else:
        ts = 0.0

    # 4. pd_absorption (high dealer share)
    if pd_share is not None:
        if pd_share > 50:   pdas = 100.0
        elif pd_share > 35: pdas = 70.0
        elif pd_share > 25: pdas = 35.0
        else:               pdas = 0.0
    else:
        pdas = 0.0

    # 5. indirect_collapse (low indirect bid)
    if indirect is not None:
        if indirect < 30:   ic = 100.0
        elif indirect < 50: ic = 65.0
        elif indirect < 60: ic = 30.0
        else:               ic = 0.0
    else:
        ic = 0.0

    # 6. issuance_anomaly — not in historical anchors directly; default 0
    return [zrf, bte, ts, pdas, ic, 0.0]


def cosine_similarity(a: List[float], b: List[float]) -> float:
    """Compute cosine similarity between two equal-length vectors.
    Returns 0 if either vector is zero."""
    if not a or not b or len(a) != len(b):
        return 0.0
    dot = sum(x * y for x, y in zip(a, b))
    na = math.sqrt(sum(x * x for x in a))
    nb = math.sqrt(sum(y * y for y in b))
    if na == 0 or nb == 0:
        return 0.0
    return dot / (na * nb)


def find_historical_analogs(scored_auctions: List[dict],
                              crisis_reference: List[dict],
                              issuance_score: float = None,
                              top_n: int = 3) -> List[dict]:
    """Retain every legacy entry; unverified anchors cannot supply a ranking."""
    current_vec = build_indicator_vector(scored_auctions, window_days=14)
    current_vec[5] = numeric(issuance_score)
    out = auction_reference_catalog.build(crisis_reference, ANALOG_OUTCOMES,
                                         current_vec, datetime.now(timezone.utc).date())
    out['legacy_requested_top_n'] = top_n  # compatibility only; never grants a ranking
    return out


# ═════════════════════════════════════════════════════════════════════
# 4. CROSS-SIGNALS FROM FRED
# ═════════════════════════════════════════════════════════════════════

def _fred_get_latest(series_id: str, limit: int = 5) -> Optional[float]:
    """Get the latest non-null value for a FRED series."""
    url = (
        "https://api.stlouisfed.org/fred/series/observations"
        f"?series_id={series_id}&api_key={FRED_KEY}&file_type=json"
        f"&limit={limit}&sort_order=desc"
    )
    try:
        with urllib.request.urlopen(url, timeout=10) as r:
            data = json.loads(r.read())
        for obs in data.get("observations", []):
            v = obs.get("value")
            if v not in (".", "", None):
                return float(v)
    except Exception as e:
        print(f"[fred-x] {series_id} error: {e}")
    return None


def _fred_get_history(series_id: str, days: int = 90) -> List[Tuple[str, float]]:
    """Same existing ninety-observation request; retain exclusions and dates."""
    frame = _fred_cross_source(series_id, days)
    measured = auction_fred_originals.observations(frame, series_id, _fred_today())
    return list(measured['selected_history'].items())


_fred_records = {}
_fred_occurrences = {}
_fred_calculation_date = None


def reset_fred_sources():
    """Invocation boundary, independent of the transport's acquisition-aware cache."""
    global _fred_calculation_date
    _fred_records.clear()
    _fred_occurrences.clear()
    _fred_calculation_date = datetime.now(timezone.utc).date()


def _fred_today():
    return _fred_calculation_date or datetime.now(timezone.utc).date()


def fetch_fed_funds_rate():
    frame = _fred_cross_source('DFF', 5)
    return auction_fred_originals.policy_rate(frame, _fred_today())['value']


def retained_fred_inputs(fed_rate, cross_signals):
    if any(count != 1 for count in _fred_occurrences.values()):
        raise ValueError('Repeated effective requests need occurrence-level review')
    histories = {sid: {} for sid in auction_fred_originals.BENCHMARKS}
    key = (_fred_today().isoformat(), 90)
    if key in _yield_cache: histories = deepcopy(_yield_cache[key])
    return deepcopy(_fred_records), _fred_today().isoformat(), {
        'fed_funds_rate': fed_rate, 'cross_signals': deepcopy(cross_signals), 'benchmark_histories': histories}


def _fred_cross_source(series_id, limit):
    """Same existing request; keep every parsed row and do not strip its date.

    The auction-local shim preserves bounded transport acquisition metadata.
    Adapter read time remains distinct from acquisition. The handler separately
    retains and replays the accepted bytes; first-release timing is unverified.
    """
    if auction_fred_originals.LIMITS.get(series_id) != limit or type(limit) is not int:
        raise ValueError('Reviewed auction FRED request required')
    frame = {'series_id':series_id, 'requested_limit':limit, 'read_status':'unavailable',
             'response':None, 'adapter_read_at':None, 'http_acquisition_time_verified':False}
    url = (
        "https://api.stlouisfed.org/fred/series/observations"
        f"?series_id={series_id}&api_key={FRED_KEY}&file_type=json"
        f"&limit={limit}&sort_order=desc"
    )
    try:
        with urllib.request.urlopen(url, timeout=10) as response:
            raw = response.read(2*1024*1024+1)
            if response.status != 200 or len(raw) > 2*1024*1024:
                raise ValueError('Incomplete or oversized adapter response')
            transport = getattr(response, 'jh_fred_transport', None)
        read_at = datetime.fromtimestamp(time.time(), timezone.utc).isoformat()
        if transport is not None:
            auction_fred_originals.verify_transport(raw, transport, series_id, limit, read_at)
            frame['adapter_transport'] = dict(transport)
        value = auction_calendar.strict_json(raw)
        json.dumps(value, allow_nan=False)
        frame.update(read_status='received', response=value,
                     adapter_read_at=read_at)
    except Exception as exc:
        # Fixed diagnostic avoids serializing credential-bearing request URLs.
        frame['error'] = 'adapter_response_unavailable_or_invalid'
        if str(exc) in {'fred_refresh_failed_expired_cache_withheld','fred_request_attempts_exhausted',
                        'fred_nonretryable_request_failure','fred_non_success_or_partial_response',
                        'fred_incomplete_declared_body','fred_body_size_invalid','fred_response_identity_changed',
                        'fred_invalid_json_body','fred_observation_array_missing','fred_acquisition_clock_reversed',
                        'fred_invalid_content_length','fred_unsupported_content_encoding'}:
            frame['transport_error'] = str(exc)
    _fred_records[series_id] = {'frame': deepcopy(frame), 'raw': raw if frame['read_status'] == 'received' else None}
    _fred_occurrences[series_id] = _fred_occurrences.get(series_id, 0) + 1
    return frame


def compute_cross_signals() -> dict:
    """Dated arithmetic for the same five FRED requests; no corroboration claim."""
    frames = {sid:_fred_cross_source(sid, limit) for sid,limit in auction_cross_observations.LIMITS.items()}
    return auction_cross_observations.build(frames, _fred_today())


# ═════════════════════════════════════════════════════════════════════
# 5. COMPOSITE HISTORY (30-day trend)
# ═════════════════════════════════════════════════════════════════════

def build_composite_history(scored_auctions: List[dict], days: int = 30, issuance_ledger=None) -> List[dict]:
    """Roll the same algorithm forward day-by-day to build a 30-day timeline
    of the composite score.

    For each day D, compute:
      - subset of auctions in [D-14, D]
      - size-weighted composite over that window
      - regime classification

    This shows trajectory and identifies the date of regime changes.
    """
    today = datetime.now(timezone.utc).date()
    series = []

    for offset in range(days, -1, -1):
        d = today - timedelta(days=offset)
        cutoff = d - timedelta(days=14)
        window = [a for a in scored_auctions
                    if a.get("auction_date")
                    and cutoff <= _parse_date(a["auction_date"]) <= d]
        if not window:
            series.append({"date": d.isoformat(), "composite": None,
                            "regime": None, "n_auctions": 0})
            continue
        weighting = weighted_summary(window)
        weighted = weighting['composite']
        if weighted is None:
            regime = None
        elif weighted >= 75:
            regime = "ACUTE_STRESS"
        elif weighted >= 50:
            regime = "ELEVATED"
        elif weighted >= 25:
            regime = "WATCH"
        else:
            regime = "CALM"
        series.append({
            "date":       d.isoformat(),
            "composite":  round(weighted, 1) if weighted is not None else None,
            "weighting_quality": weighting,
            "regime":     regime,
            "n_auctions": len(window),
        })

    # Preserve the legacy base series for concern arithmetic; expose the complete
    # current/history score under a distinct field instead of changing its meaning.
    if issuance_ledger is not None:
        for point in series:
            comparison = issuance_ledger.calculate(point['date'])
            calculation = apply_overlay((point.get('weighting_quality') or {}).get('composite'), comparison)
            value = calculation['composite']
            point.update(with_issuance_composite=value, issuance=comparison, composite_calculation=calculation,
                         with_issuance_regime=None if value is None else 'ACUTE_STRESS' if value >= 75 else 'ELEVATED' if value >= 50 else 'WATCH' if value >= 25 else 'CALM')

    # Detect regime change points
    change_points = []
    for i in range(1, len(series)):
        if series[i]["regime"] and series[i-1]["regime"] and series[i]["regime"] != series[i-1]["regime"]:
            change_points.append({
                "date":     series[i]["date"],
                "from":     series[i-1]["regime"],
                "to":       series[i]["regime"],
            })

    return {
        "series":         series,
        "change_points":  change_points,
        "with_issuance_change_points": [{"date": b['date'], "from": a['with_issuance_regime'], "to": b['with_issuance_regime']}
            for a, b in zip(series, series[1:]) if a.get('with_issuance_regime') and b.get('with_issuance_regime') and a['with_issuance_regime'] != b['with_issuance_regime']],
        "series_basis": "base auction composite; with_issuance_composite adds the dated complete supply comparison",
        "issuance_contract": "auction-issuance-inputs.v1" if issuance_ledger is not None else None,
        "current":        series[-1] if series else None,
        "min_composite":  min((s["composite"] for s in series if s["composite"] is not None), default=None),
        "max_composite":  max((s["composite"] for s in series if s["composite"] is not None), default=None),
    }


# ═════════════════════════════════════════════════════════════════════
# 6. TAIL RISK CONCERN SCORES
# ═════════════════════════════════════════════════════════════════════

def compute_tail_risk(scored_auctions: List[dict],
                       composite_history: dict,
                       tenor_decomp: Dict[str, dict],
                       analog_match: dict,
                       cross_signals: dict) -> dict:
    """Dated complete-input legacy concern arithmetic; no model qualification."""
    return auction_concerns.calculate(scored_auctions, composite_history, tenor_decomp,
                                      analog_match, cross_signals, datetime.now(timezone.utc).date())


# ═════════════════════════════════════════════════════════════════════
# 7. ACTIONABLE TRIGGERS
# ═════════════════════════════════════════════════════════════════════

def build_triggers(scored_auctions: List[dict],
                    indicator_aggregate: dict,
                    composite_history: dict) -> List[dict]:
    """Produce a list of named triggers that would flip the regime,
    with current values and distance-to-trigger."""

    point = composite_history.get("current") or {}
    current = numeric(point.get("with_issuance_composite") if "with_issuance_composite" in point else point.get("composite"))
    if current is None or not 0 <= current <= 100:
        return []

    triggers = []

    # 1. Composite ≥ 25 (CALM → WATCH)
    if current < 25:
        triggers.append({
            "name":      "Crosses into WATCH",
            "condition": "Composite score ≥ 25",
            "current":   round(current, 1),
            "threshold": 25,
            "distance":  round(25 - current, 1),
            "action":    "Inspect the dated observations behind this uncalibrated threshold; no position adjustment is supported.",
            "urgency":   "monitoring",
        })

    # 2. Composite ≥ 50 (WATCH → ELEVATED)
    if current < 50:
        triggers.append({
            "name":      "Crosses into ELEVATED",
            "condition": "Composite score ≥ 50",
            "current":   round(current, 1),
            "threshold": 50,
            "distance":  round(50 - current, 1),
            "action":    "Review bidder participation, instrument comparability and data completeness. This threshold has no validated portfolio consequence.",
            "urgency":   "tactical" if current >= 30 else "monitoring",
        })

    # 3. Composite ≥ 75 (ELEVATED → ACUTE)
    if current < 75:
        triggers.append({
            "name":      "Crosses into ACUTE_STRESS",
            "condition": "Composite score ≥ 75",
            "current":   round(current, 1),
            "threshold": 75,
            "distance":  round(75 - current, 1),
            "action":    "Review the source observations and independent evidence. A high heuristic score is not a verified crisis or execution signal.",
            "urgency":   "strategic",
        })

    # 4. Specific indicator triggers
    for sig_name, threshold, action in [
        ("pd_absorption",     70, "Check the complete accepted-bidder denominator and dealer share. Dealer participation alone does not predict auction failure."),
        ("indirect_collapse", 70, "Indirect bidder participation declined; this category includes domestic and foreign investors."),
        ("btc_extreme",       70, "Bid-to-cover differs from a fixed historical reference. This observation alone does not confirm a stress regime."),
        ("zero_rate_floor",   70, "Compare the bill discount-rate observation with the dated policy-rate context. This threshold alone does not establish a liquidity crisis."),
    ]:
        agg = indicator_aggregate.get(sig_name, {})
        n_fired = agg.get("n_at_or_above_70")
        max_score = numeric(agg.get("max_score"))
        if agg.get("status") != "complete" or max_score is None or type(n_fired) is not int or n_fired < 0:
            continue
        triggers.append({
            "name":      f"{sig_name.replace('_', ' ').title()} fires next auction",
            "condition": f"{sig_name} score ≥ {threshold} on any new auction",
            "current":   round(max_score, 1),
            "threshold": threshold,
            "distance":  round(max(0, threshold - max_score), 1),
            "auctions_already_fired_14d": n_fired,
            "action":    action,
            "urgency":   "tactical" if n_fired > 0 else "monitoring",
        })

    return triggers


# ═════════════════════════════════════════════════════════════════════
# Helpers
# ═════════════════════════════════════════════════════════════════════

def _parse_date(s: str):
    """Parse YYYY-MM-DD prefix of a date string. Returns date object."""
    return datetime.strptime(s[:10], "%Y-%m-%d").date()


def _parse_float(v):
    if v in (None, "", "null"):
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _classify_tenor_bucket_simple(security_type: str, security_term: str) -> str:
    """Simplified version of classify_tenor_bucket for upcoming records."""
    sec_type = (security_type or "").upper()
    sec_term = (security_term or "").upper()
    if "TIPS" in sec_type or "TIPS" in sec_term:
        return "tips"
    if "FRN" in sec_type or "FRN" in sec_term:
        return "frn"
    if "BILL" in sec_type:
        # parse tenor: "28-Day", "13-Week", etc.
        parts = sec_term.replace("-", " ").split()
        try:
            n = int(parts[0])
            days = (n if "DAY" in sec_term else
                    n * 7 if "WEEK" in sec_term else
                    n * 30 if "MONTH" in sec_term else
                    n * 365 if "YEAR" in sec_term else n)
            return "bills_lt_90d" if days < 90 else "bills_gte_90d"
        except (ValueError, IndexError):
            return "bills_lt_90d"
    # Notes / Bonds
    parts = sec_term.replace("-", " ").split()
    try:
        n = int(parts[0])
        if "YEAR" in sec_term and n < 3:
            return "coupons_lt_3y"
    except (ValueError, IndexError):
        pass
    return "coupons_gt_3y"


# ═════════════════════════════════════════════════════════════════════
# 8. PRE-AUCTION CONCESSION + POST-ISSUE PERFORMANCE TRACKING
# ═════════════════════════════════════════════════════════════════════
# This is THE institutional metric professional bond traders use to
# position around Treasury auctions. The market sells off into the
# auction = "concession" being built; this absorbs supply at a higher
# yield. Strong concession + healthy auction = clean clearing. Weak
# concession + heavy demand = no premium for taking down supply
# (auctions price tight, no buy-side opportunity).
#
# Post-issue: did the bid hold or dump? Strong post-issue rally =
# auction priced cheap; weak post-issue selloff = mispriced auction.
#
# Both metrics use FRED daily constant-maturity Treasury yields, mapped
# to each auction's effective tenor.

# Mapping from term-days to the most relevant FRED CMT series
TENOR_TO_FRED = [
    # (max_days, series_id)
    (31,      "DGS1MO"),
    (95,      "DGS3MO"),
    (190,     "DGS6MO"),
    (370,     "DGS1"),
    (730,     "DGS2"),
    (1095,    "DGS3"),
    (1825,    "DGS5"),
    (2555,    "DGS7"),
    (3650,    "DGS10"),
    (7300,    "DGS20"),
    (11000,   "DGS30"),
]

# Cache to avoid re-fetching the same series within a single Lambda run
_yield_cache: Dict[Tuple[str, int], Dict[str, Dict[str, float]]] = {}


def _parse_term_days(security_term: str) -> Optional[int]:
    """Complete approximate term; compound years/months retain every unit."""
    return auction_benchmarks.term_days(security_term)


def _tenor_to_fred_series(security_type: str, security_term: str) -> Optional[str]:
    """Return the most appropriate FRED CMT series for a security's term."""
    days = _parse_term_days(security_term)
    if days is None:
        return None
    for max_d, series in TENOR_TO_FRED:
        if days <= max_d:
            return series
    return TENOR_TO_FRED[-1][1]


def reset_yield_cache():
    """Called at native invocation entry; warm Lambda memory is not a new fetch."""
    _yield_cache.clear()


def fetch_cmt_yield_history(days: int = 90) -> Dict[str, Dict[str, float]]:
    """Reuse only the same date and observation-limit request within this invocation."""
    key = (_fred_today().isoformat(), days)
    if key not in _yield_cache:
        _yield_cache[key] = {series: {d: v for d, v in _fred_get_history(series, days=days) if d}
                             for _, series in TENOR_TO_FRED}
    return _yield_cache[key]


def _yield_on_or_before(series_data: Dict[str, float], target_date) -> Optional[Tuple[str, float]]:
    """Find the latest yield observation on or before target_date.
    FRED yields skip weekends/holidays so we walk back up to 5 days."""
    if hasattr(target_date, "isoformat"):
        target_iso = target_date.isoformat()
    else:
        target_iso = str(target_date)[:10]
    # Sort dates desc; find first <= target
    dates = sorted(series_data.keys(), reverse=True)
    for d in dates:
        if d <= target_iso:
            return (d, series_data[d])
    return None


def _yield_on_or_after(series_data: Dict[str, float], target_date) -> Optional[Tuple[str, float]]:
    """Find the earliest yield observation on or after target_date."""
    if hasattr(target_date, "isoformat"):
        target_iso = target_date.isoformat()
    else:
        target_iso = str(target_date)[:10]
    dates = sorted(series_data.keys())
    for d in dates:
        if d >= target_iso:
            return (d, series_data[d])
    return None


def compute_preauction_concession(upcoming_auctions: List[dict]) -> List[dict]:
    """Actual dated benchmark observation intervals; no security-demand inference."""
    # Share the native 90-observation request bound: eleven series, not two batches.
    return auction_benchmarks.preauction(upcoming_auctions, fetch_cmt_yield_history(days=90),
                                         datetime.now(timezone.utc).date())


def compute_postissue_performance(scored_auctions: List[dict], max_lookback_days: int = 60) -> List[dict]:
    """Bounded nominal benchmark endpoints, never realized security returns."""
    return auction_benchmarks.postissue(scored_auctions, fetch_cmt_yield_history(days=max_lookback_days + 30),
                                        datetime.now(timezone.utc).date(), max_lookback_days)

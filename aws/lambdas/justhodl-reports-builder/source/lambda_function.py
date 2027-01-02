"""
justhodl-reports-builder

Reads SSM calibration + DynamoDB signals/outcomes, computes per-signal
scorecard + Khalid Index timeline, writes scorecard.json to S3 for
reports.html to consume.

Schedule: rate(1 hour) — calibration weights only update weekly but
hourly keeps Khalid timeline fresh.
"""
import boto3
import json
import os
import re
from collections import defaultdict, OrderedDict

# Phase 2 KA rebrand — recursive khalid_* → ka_* alias helper.
try:
    from ka_aliases import add_ka_aliases
except Exception as _e:
    print(f"WARN: ka_aliases unavailable: {_e}")
    def add_ka_aliases(obj, **_kwargs):
        return obj
from datetime import datetime, timezone, timedelta
from decimal import Decimal

S3_BUCKET = "justhodl-dashboard-live"
SCORECARD_KEY = "reports/scorecard.json"

dynamodb = boto3.resource("dynamodb", region_name="us-east-1")
ssm = boto3.client("ssm", region_name="us-east-1")
s3 = boto3.client("s3", region_name="us-east-1")


def d2f(o):
    if isinstance(o, Decimal): return float(o)
    if isinstance(o, dict):    return {k: d2f(v) for k, v in o.items()}
    if isinstance(o, list):    return [d2f(v) for v in o]
    return o


def get_ssm_json(name):
    try:
        v = ssm.get_parameter(Name=name)["Parameter"]["Value"]
        return json.loads(v)
    except Exception:
        return None


def scan_table(table_name, since_iso=None, max_items=10000):
    """Full scan of a table, optionally filtered by logged_at >= since_iso."""
    t = __import__("graded_signals").wrap(dynamodb.Table(table_name))
    items = []
    kwargs = {}
    while True:
        resp = t.scan(**kwargs)
        for item in resp.get("Items", []):
            items.append(d2f(item))
            if len(items) >= max_items:
                return items
        if "LastEvaluatedKey" not in resp:
            break
        kwargs["ExclusiveStartKey"] = resp["LastEvaluatedKey"]
    return items


def signal_type_of(s):
    """Pull the signal_type/source from a signal item."""
    return s.get("signal_type") or s.get("source") or s.get("signal") or "unknown"


def parse_iso(s):
    if not s: return None
    try:
        # Strip trailing Z and parse
        s = str(s).replace("Z", "+00:00")
        return datetime.fromisoformat(s)
    except Exception:
        return None


def get_s3_json(key):
    try:
        return json.loads(s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read())
    except Exception as e:
        print(f"[reports-builder] {key} unreadable: {str(e)[:120]}")
        return {}


def compute_scorecard(card):
    """The report's rows, taken from the one graded record (data/signal-scorecard.json, daily).

    This table used to join the first 15,000 rows of the outcomes table to the first 15,000 signals: two arbitrary cuts
    of tables with hundreds of thousands of rows, which matched on about 950 and disagreed with every other page.
    hit_rate is over SCORED checks only; a name that repeats another's calls says so in same_record_as.
    """
    out = []
    for r in card.get("scorecard") or []:
        n = r.get("n_scored") or 0
        total = (r.get("n_total") or 0) - (r.get("n_neutral") or 0)     # a neutral row is not a call
        if total <= 0:
            continue
        by_horizon = {}
        for wk, w in (r.get("by_window") or {}).items():
            tail = str(wk).rsplit("_", 1)[-1]
            if tail.isdigit() and w.get("n"):
                c = round(w["n"] * (w.get("hit_rate") or 0))
                by_horizon[int(tail)] = {"total": w["n"], "correct": c, "scored": w["n"], "hit_rate": w.get("hit_rate")}
        late = r.get("checked_lately") or {}
        out.append({
            "signal_type": r.get("signal_type"),
            "total": total,
            "scored": n,
            "correct": r.get("hits") or 0,
            "hit_rate": round(r["hits"] / n, 4) if n else None,
            "avg_magnitude_error_pct": None,      # no engine records a predicted size of the move
            "by_horizon": by_horizon,
            "trend_30d": (late.get("30") or {}).get("hit_rate"),
            "trend_60d": (late.get("60") or {}).get("hit_rate"),
            "trend_90d": (late.get("90") or {}).get("hit_rate"),
            "same_record_as": r.get("same_record_as") or [],
            "is_copy_of": r.get("is_copy_of"),
        })
    out.sort(key=lambda x: -x["total"])
    return out


def compute_khalid_timeline(signals):
    """Extract Khalid Index timeline from logged signals.

    Strategy:
      - Filter to signals where signal_type == 'khalid_index'
      - Use signal_value (the score) and metadata.regime
      - Return ALL points sorted by timestamp (no date-grouping —
        intra-day movement matters when our history is recent)
      - Trim to last 90 days (currently won't trim much; we have
        only ~1 day of khalid_index data so far)
    """
    points = []
    for s in signals:
        if s.get("signal_type") != "khalid_index":
            continue
        ts = s.get("logged_at")
        sv = s.get("signal_value")
        if sv is None or not ts:
            continue
        # signal_value can be a string like "43" or a Decimal/float — coerce
        try:
            if isinstance(sv, str):
                score = float(sv.replace("%", "").strip())
            else:
                score = float(sv)
        except Exception:
            continue
        meta = s.get("metadata") or {}
        regime = meta.get("regime") or s.get("regime_at_log") or s.get("regime")
        dt = parse_iso(ts)
        if not dt:
            continue
        points.append({
            "ts": dt.isoformat(),
            "date": dt.date().isoformat(),
            "score": score,
            "regime": regime,
        })

    # Fallback if no khalid_index signals: try khalid_score_at_log
    if len(points) < 5:
        for s in signals:
            score = s.get("khalid_score_at_log")
            ts = s.get("logged_at")
            if score is None or not ts:
                continue
            try:
                score_f = float(score)
            except Exception:
                continue
            regime = s.get("regime_at_log")
            dt = parse_iso(ts)
            if not dt:
                continue
            points.append({
                "ts": dt.isoformat(),
                "date": dt.date().isoformat(),
                "score": score_f,
                "regime": regime,
            })

    # Sort by timestamp; keep ALL points (no date-grouping)
    points.sort(key=lambda x: x["ts"])

    # Trim to last 90 days
    cutoff = (datetime.now(timezone.utc) - timedelta(days=90)).isoformat()
    return [p for p in points if p["ts"] >= cutoff]


def compute_morning_archive(s3_client, days=30):
    """Build a daily morning brief archive from archive/intelligence/.

    For each day in the past `days` days, picks the snapshot closest
    to 12:05 UTC (= 8:05 ET, when morning-intelligence runs). Extracts
    canonical fields suitable for display in reports.html Section 1.
    """
    from datetime import datetime, timezone, timedelta, date
    bucket = "justhodl-dashboard-live"

    # Collect intelligence/ keys for the last `days` days
    today = datetime.now(timezone.utc).date()
    cutoff_date = today - timedelta(days=days)
    keys_by_date = {}  # date -> list of (key, hhmm_distance_from_1205)

    paginator = s3_client.get_paginator("list_objects_v2")
    # Iterate the days backwards (today back to cutoff)
    for offset in range(days):
        d = today - timedelta(days=offset)
        prefix = f"archive/intelligence/{d.year}/{d.month:02d}/{d.day:02d}/"
        try:
            for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
                for obj in page.get("Contents", []):
                    k = obj["Key"]
                    # Filename like 1205.json — strip the .json
                    fn = k.rsplit("/", 1)[-1]
                    m = re.match(r"(\d{4})\.json", fn)
                    if not m:
                        continue
                    hhmm = int(m.group(1))
                    # Distance from 12:05 UTC (= 1205) in minutes
                    h = hhmm // 100
                    minute = hhmm % 100
                    minutes = h * 60 + minute
                    target = 12 * 60 + 5  # 12:05 UTC
                    distance = abs(minutes - target)
                    keys_by_date.setdefault(d, []).append((k, distance))
        except Exception as e:
            print(f"morning_archive: list error for {d}: {e}")

    # For each day, pick the closest-to-1205 key
    chosen = {}
    for d, items in keys_by_date.items():
        items.sort(key=lambda x: x[1])
        chosen[d] = items[0][0]

    # Fetch each chosen snapshot and build the archive entry
    archive = []
    for d in sorted(chosen.keys(), reverse=True):  # newest first
        k = chosen[d]
        try:
            obj = s3_client.get_object(Bucket=bucket, Key=k)
            data = json.loads(obj["Body"].read().decode("utf-8"))
        except Exception as e:
            print(f"morning_archive: fetch error for {k}: {e}")
            continue

        # Extract canonical fields. Use .get with defaults so missing
        # fields don't break.
        scores = data.get("scores") or {}
        forecast = data.get("forecast") or {}
        archive.append({
            "date": d.isoformat(),
            "key": k,
            "generated_at": data.get("generated_at") or data.get("timestamp"),
            "regime": data.get("regime"),
            "phase": data.get("phase"),
            "phase_color": data.get("phase_color"),
            "headline": data.get("headline"),
            "headline_detail": data.get("headline_detail"),
            "action_required": data.get("action_required"),
            "khalid_score": scores.get("khalid_index") or scores.get("khalid"),
            "carry_risk": scores.get("carry_risk"),
            "ml_risk": scores.get("ml_risk") or scores.get("ml_intelligence"),
            "plumbing": scores.get("plumbing_stress") or scores.get("plumbing"),
            "vix": data.get("vix") or scores.get("vix"),
            "forecast_summary": forecast.get("summary") if isinstance(forecast, dict) else None,
            "risks_count": len(data.get("risks") or []),
            "signal_count": len(data.get("signals") or []),
        })

    return archive


def lambda_handler(event, context):
    """Build scorecard.json from SSM + DynamoDB and write to S3."""
    # 1. SSM calibration data
    # The calibrator's full weights are in S3. The SSM copies stopped in September, when they outgrew the 8 KB an SSM
    # parameter can hold, so they are only the fallback.
    cal_doc = get_s3_json("calibration/weights.json")
    weights = cal_doc.get("weights") or get_ssm_json("/justhodl/calibration/weights") or {}
    accuracy = cal_doc.get("accuracy_by_type") or get_ssm_json("/justhodl/calibration/accuracy") or {}
    calib_report = get_ssm_json("/justhodl/calibration/report") or {}

    # 2. DDB scans
    signals = scan_table("justhodl-signals", max_items=15000)
    card = get_s3_json("data/signal-scorecard.json")
    if not card.get("scorecard"):
        raise RuntimeError("data/signal-scorecard.json missing or empty; the last report is left in place")
    n_outcomes = card.get("n_outcomes_scanned") or 0
    print(f"signals={len(signals)} outcomes={n_outcomes}")

    # 3. Compute scorecard
    scorecard = compute_scorecard(card)
    # Merge calibrator weight + accuracy if available
    for row in scorecard:
        st = row["signal_type"]
        if isinstance(weights, dict) and st in weights:
            row["calibrator_weight"] = weights[st]
        if isinstance(accuracy, dict) and st in accuracy:
            row["calibrator_accuracy"] = accuracy[st]

    # 4. Khalid timeline
    timeline = compute_khalid_timeline(signals)

    # 5. Build output
    morning_archive = []
    try:
        morning_archive = compute_morning_archive(s3, days=30)
    except Exception as e:
        print(f"morning_archive failed: {e}")

    out = {
        # Loop 1: compute calibration meaningfulness — True when
        # at least one signal has ≥30 scored outcomes (enough for the
        # calibrated weight to be more than noise).
        "meta": (lambda: {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "signals_total": (card.get("outcome_source") or {}).get("signals_scanned") or len(signals),
            "outcomes_total": n_outcomes,
            "scored_outcomes": sum(r["scored"] for r in scorecard),
            "scorecard_source": {"key": "data/signal-scorecard.json", "generated_at": card.get("generated_at")},
            "weights_source": {"key": "calibration/weights.json" if cal_doc.get("weights") else "ssm (stale since Sep 2026)",
                               "generated_at": cal_doc.get("generated_at")},
            "has_calibration": bool(weights and accuracy),
            "calibration_summary": {
                "weights_count": len(weights) if isinstance(weights, dict) else 0,
                "accuracy_count": len(accuracy) if isinstance(accuracy, dict) else 0,
                "report_keys": list(calib_report.keys()) if isinstance(calib_report, dict) else [],
            },
            # ─── Loop 1 status (the actually-useful flag) ─────────────
            "is_meaningful": (lambda acc=accuracy: any(
                isinstance(e, dict) and (e.get("n") or 0) >= 30      # the calibrator writes n, not n_correct / n_wrong
                for e in (acc.values() if isinstance(acc, dict) else [])
            ))(),
            "n_calibrated_signals": (lambda acc=accuracy: sum(
                1 for e in (acc.values() if isinstance(acc, dict) else [])
                if isinstance(e, dict) and (e.get("n") or 0) >= 30
            ))(),
            "n_signals_with_outcomes": (lambda acc=accuracy: sum(
                1 for e in (acc.values() if isinstance(acc, dict) else [])
                if isinstance(e, dict) and e.get("n", 0) > 0
            ))(),
        })(),
        "signal_scorecard": scorecard,
        "khalid_timeline": timeline,
        "calibration_weights": weights if isinstance(weights, dict) else {},
        "calibration_accuracy": accuracy if isinstance(accuracy, dict) else {},
        "morning_archive": morning_archive,
    }

    # 6. Write to S3
    # Phase 2 dual-write — duplicate khalid_* keys (khalid_score, khalid_timeline) as ka_*
    out = add_ka_aliases(out)
    s3.put_object(
        Bucket=S3_BUCKET,
        Key=SCORECARD_KEY,
        Body=json.dumps(out, default=str).encode("utf-8"),
        ContentType="application/json",
        CacheControl="public, max-age=300",
    )

    return {
        "statusCode": 200,
        "body": json.dumps({
            "ok": True,
            "scorecard_rows": len(scorecard),
            "timeline_points": len(timeline),
            "morning_archive_days": len(morning_archive),
            "signals_seen": len(signals),
            "outcomes_seen": n_outcomes,
        }),
    }

"""
justhodl-signal-halflife — Exponential Idea #2

Computes per-engine signal decay curves from the learning loop:
  - Scans justhodl-outcomes DDB (v2.0.0: parallel projected scan of the whole table, folded into
    running sums per group -- v1 held every raw item and stopped at 100k; the table passed 361k
    items in Dec 2026 and the run filled 1 GB and timed out)
  - Groups by signal_type + window_key (any day_N horizon)
  - Builds decay curve: hit_rate + avg_return_pct at each horizon
  - Identifies half-life (horizon where edge drops to 50% of peak)
  - Classifies edge_status: FRESH (peak in last 30d), DECAYING, DECAYED, STRENGTHENING
  - Flags engines getting arbed away (decay_trend_90d < -0.1)

Output: data/signal-halflife.json
Schedule: weekly Monday 06 UTC (after weekend outcome-checker)

Telegram digest of biggest changes (NEW DECAYED, NEW STRENGTHENING) per run.
"""
import json
import os
import logging
import boto3
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta
from collections import defaultdict

# Structured logging (institutional grade)
logger = logging.getLogger()
logger.setLevel(logging.INFO)

REGION = "us-east-1"
BUCKET = "justhodl-dashboard-live"
OUT_KEY = "data/signal-halflife.json"
HIST_KEY = "data/history/signal-halflife-history.json"
OUTCOMES_TABLE = "justhodl-outcomes"
SIGNALS_TABLE = "justhodl-signals"

TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")

# Horizon mappings — window_key → days (covers all observed forms)
WINDOW_MAP = {
    "day_1": 1, "day_3": 3, "day_5": 5, "day_7": 7,
    "day_14": 14, "day_30": 30, "day_60": 60,
    "day_90": 90, "day_180": 180, "day_360": 360,
}

ENGINE_VERSION = "2.0.0"
# Parallel scan segments; seconds kept back from the Lambda deadline for compute + writes.
SCAN_SEGMENTS = 4
SCAN_RESERVE_S = 90

# Minimum sample size per (engine × horizon) to compute statistics
MIN_N = 5

s3 = boto3.client("s3", region_name=REGION)
ddb = boto3.client("dynamodb", region_name=REGION)


def window_days(wkey):
    """window_key -> horizon in days. Any 'day_N' form counts (day_21, day_63 ... are written by
    the outcome checkers too); WINDOW_MAP stays as the named list."""
    if wkey in WINDOW_MAP:
        return WINDOW_MAP[wkey]
    if isinstance(wkey, str) and wkey.startswith("day_") and wkey[4:].isdigit():
        return int(wkey[4:])
    return None


def _attr(v):
    """One raw DynamoDB attribute value -> python scalar (S, N, BOOL only)."""
    if not isinstance(v, dict):
        return None
    if "S" in v:
        return v["S"]
    if "N" in v:
        try:
            return float(v["N"])
        except (TypeError, ValueError):
            return None
    if "BOOL" in v:
        return v["BOOL"]
    return None


def _scan_segment(segment, total, cutoff_90d, deadline):
    """Scan one parallel segment, projecting only the five fields used, and fold every item into
    running sums per (signal_type, window_key). Memory stays O(groups), not O(items)."""
    stats = {}
    read, pages, complete, unjudged = 0, 0, True, 0
    last_key = None
    table = __import__("graded_signals").wrap_client(ddb)
    while True:
        if time.time() > deadline:
            complete = False
            break
        kwargs = {"TableName": OUTCOMES_TABLE, "Segment": segment, "TotalSegments": total,
                  "ProjectionExpression": "signal_type, window_key, #c, outcome.return_pct, logged_at",
                  "ExpressionAttributeNames": {"#c": "correct"}}
        if last_key:
            kwargs["ExclusiveStartKey"] = last_key
        r = table.scan(**kwargs)
        pages += 1
        for raw in r.get("Items", []):
            read += 1
            sig = _attr(raw.get("signal_type"))
            wkey = _attr(raw.get("window_key"))
            if not sig or not wkey:
                continue
            verdict = _attr(raw.get("correct"))
            if verdict is None:  # not judged yet, or it can't be: neither right nor wrong
                unjudged += 1
                continue
            g = stats.get((sig, wkey))
            if g is None:
                g = stats[(sig, wkey)] = [0, 0, 0.0, 0, 0, 0, 0, 0]
            ok = verdict is True
            g[0] += 1
            g[1] += ok
            outcome = (raw.get("outcome") or {}).get("M") or {}
            rp = _attr(outcome.get("return_pct"))
            if isinstance(rp, float) and rp == rp:
                g[2] += rp
                g[3] += 1
            ts = parse_logged_at(_attr(raw.get("logged_at")))
            if ts is not None:
                if ts >= cutoff_90d:
                    g[4] += 1
                    g[5] += ok
                else:
                    g[6] += 1
                    g[7] += ok
        last_key = r.get("LastEvaluatedKey")
        if not last_key:
            break
    return stats, read, pages, complete, unjudged


def scan_outcome_stats(context=None):
    """Parallel, projected scan of the whole outcomes table folded into per-group sums.
    Returns (stats, scan_meta). v1 kept every raw item in memory and stopped at 100k items: the
    table passed 361k items / 480 MB in Dec 2026 and the run thrashed its 1 GB until timeout."""
    now = datetime.now(timezone.utc)
    cutoff_90d = now - timedelta(days=90)
    remaining = (context.get_remaining_time_in_millis() / 1000.0) if context else 600.0
    deadline = time.time() + max(30.0, remaining - SCAN_RESERVE_S)
    stats = {}
    read, pages, complete, unjudged = 0, 0, True, 0
    with ThreadPoolExecutor(max_workers=SCAN_SEGMENTS) as pool:
        futs = [pool.submit(_scan_segment, seg, SCAN_SEGMENTS, cutoff_90d, deadline)
                for seg in range(SCAN_SEGMENTS)]
        for f in futs:
            part, n, p, done, waiting = f.result()
            unjudged += waiting
            read += n
            pages += p
            complete = complete and done
            for k, g in part.items():
                tot = stats.get(k)
                if tot is None:
                    stats[k] = g
                else:
                    for i in range(8):
                        tot[i] += g[i]
    meta = {"items_read": read, "pages": pages, "segments": SCAN_SEGMENTS, "complete": complete,
            "not_judged": unjudged, "groups": len(stats)}
    if not complete:
        logger.warning(f"scan_incomplete: stopped at deadline after {read} items")
    return stats, meta


def parse_logged_at(s):
    """Outcome's `logged_at` can be ISO or epoch seconds."""
    if not s:
        return None
    if isinstance(s, float):
        try:
            return datetime.fromtimestamp(int(s), tz=timezone.utc)
        except Exception:
            return None
    s = str(s)
    if s.isdigit() or (s.startswith("-") and s[1:].isdigit()):
        try:
            return datetime.fromtimestamp(int(s), tz=timezone.utc)
        except Exception:
            return None
    try:
        d = datetime.fromisoformat(s.replace("Z", "+00:00"))
        return d if d.tzinfo else d.replace(tzinfo=timezone.utc)
    except Exception:
        return None


def compute_engine_stats(stats):
    """From per-(signal_type, window_key) sums: decay curve, peak, half-life, 90-day trend."""
    grouped = defaultdict(dict)  # type -> wkey -> sums
    for (sig_type, wkey), g in stats.items():
        grouped[sig_type][wkey] = g

    engines = {}
    for engine, by_window in grouped.items():
        # Build decay curve at each defined horizon
        curve = []
        for wkey, g in by_window.items():
            n = g[0]
            if n < MIN_N:
                continue
            horizon = window_days(wkey)
            if horizon is None:
                continue
            hit_rate = g[1] / n
            avg_return = g[2] / g[3] if g[3] else None
            curve.append({
                "horizon_days": horizon,
                "window_key": wkey,
                "n": n,
                "hit_rate": round(hit_rate, 4),
                "avg_return_pct": round(avg_return, 4) if avg_return is not None else None,
            })

        if not curve:
            continue
        curve.sort(key=lambda x: x["horizon_days"])

        # Peak hit rate + horizon
        peak = max(curve, key=lambda x: x["hit_rate"])
        peak_hr = peak["hit_rate"]
        # Edge above random = hit_rate - 0.5
        peak_edge = peak_hr - 0.5

        # Half-life: smallest horizon where edge drops below 50% of peak edge
        half_life = None
        if peak_edge > 0:
            for c in curve:
                if c["horizon_days"] <= peak["horizon_days"]:
                    continue
                edge = c["hit_rate"] - 0.5
                if edge < peak_edge * 0.5:
                    half_life = c["horizon_days"]
                    break

        # Decay trend: hit-rate over last 90d vs before, at peak horizon
        pg = by_window[peak["window_key"]]
        decay_trend_90d = None
        if pg[4] >= MIN_N and pg[6] >= MIN_N:
            decay_trend_90d = round(pg[5] / pg[4] - pg[7] / pg[6], 4)

        # Edge status
        edge_status = "FRESH"
        if peak_edge <= 0:
            edge_status = "NO_EDGE"
        elif decay_trend_90d is not None:
            if decay_trend_90d < -0.10:
                edge_status = "DECAYING"
            elif decay_trend_90d > 0.10:
                edge_status = "STRENGTHENING"
        if peak_edge < 0.02:
            edge_status = "DECAYED" if edge_status == "DECAYING" else "MARGINAL"

        engines[engine] = {
            "n_signals": sum(c["n"] for c in curve),
            "n_windows": len(curve),
            "decay_curve": curve,
            "peak_hit_rate": peak_hr,
            "peak_edge": round(peak_edge, 4),
            "peak_horizon_days": peak["horizon_days"],
            "half_life_days": half_life,
            "decay_trend_90d": decay_trend_90d,
            "edge_status": edge_status,
            "recommended_allocator_weight": round(max(0.0, min(1.0, peak_edge * 5)), 3),
        }

    return engines


def compute_rankings(engines):
    """Rank engines by various criteria."""
    ranked = list(engines.items())

    # Strongest peak edge
    strongest = sorted(ranked, key=lambda x: -x[1]["peak_edge"])[:10]
    # Fastest decay (shortest half-life relative to peak horizon)
    decaying = [
        (n, e) for n, e in ranked
        if e["edge_status"] in ("DECAYING", "DECAYED")
    ]
    decaying.sort(key=lambda x: (x[1]["decay_trend_90d"] or 0))
    # Strengthening
    strengthening = [
        (n, e) for n, e in ranked
        if e["edge_status"] == "STRENGTHENING"
    ]
    strengthening.sort(key=lambda x: -(x[1]["decay_trend_90d"] or 0))
    # Longest persistence (where edge holds at long horizons)
    persistent = []
    for n, e in ranked:
        if not e["decay_curve"]:
            continue
        # Find longest horizon where edge > 0
        edges_at_long_horizon = [c for c in e["decay_curve"] if c["horizon_days"] >= 30 and c["hit_rate"] > 0.55]
        if edges_at_long_horizon:
            max_h = max(c["horizon_days"] for c in edges_at_long_horizon)
            persistent.append((n, e, max_h))
    persistent.sort(key=lambda x: -x[2])

    return {
        "strongest_edge": [{"engine": n, **e} for n, e in strongest],
        "decaying_or_dead": [{"engine": n, **e} for n, e in decaying[:10]],
        "strengthening": [{"engine": n, **e} for n, e in strengthening[:10]],
        "longest_persistence": [{"engine": n, "max_persistent_horizon_days": h, **e} for n, e, h in persistent[:10]],
    }


def telegram_digest(rankings, engines):
    """Build markdown digest for Telegram."""
    lines = ["📊 *Signal Half-Life Update*", ""]
    strongest = rankings["strongest_edge"][:5]
    if strongest:
        lines.append("*🔥 Strongest edge right now:*")
        for r in strongest:
            edge = r["peak_edge"]
            h = r["peak_horizon_days"]
            hl = r["half_life_days"]
            hl_str = f"{hl}d" if hl else "long"
            lines.append(f"  `{r['engine']}` edge={edge:+.1%} peak@{h}d half-life={hl_str}")
        lines.append("")

    decaying = rankings["decaying_or_dead"][:5]
    if decaying:
        lines.append("*⚠️ Decaying / arbed away:*")
        for r in decaying:
            trend = r.get("decay_trend_90d", 0) or 0
            lines.append(f"  `{r['engine']}` Δ90d={trend:+.1%} status={r['edge_status']}")
        lines.append("")

    strengthening = rankings["strengthening"][:5]
    if strengthening:
        lines.append("*🚀 Strengthening (edge growing):*")
        for r in strengthening:
            trend = r.get("decay_trend_90d", 0) or 0
            lines.append(f"  `{r['engine']}` Δ90d={trend:+.1%}")
        lines.append("")

    lines.append(f"_Total: {len(engines)} engines analysed · "
                 f"[signal-halflife.html](https://justhodl.ai/signal-halflife.html)_")
    return "\n".join(lines)


def send_telegram(text):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        return
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
        data = json.dumps({
            "chat_id": TELEGRAM_CHAT_ID,
            "text": text,
            "parse_mode": "Markdown",
            "disable_web_page_preview": True,
        }).encode()
        req = urllib.request.Request(url, data=data,
                                     headers={"Content-Type": "application/json"})
        urllib.request.urlopen(req, timeout=15)
    except Exception as e:
        logger.error(f"telegram_fail: {e}")


def update_history(payload):
    """Append snapshot to history for trend over time."""
    try:
        try:
            old = json.loads(s3.get_object(Bucket=BUCKET, Key=HIST_KEY)["Body"].read())
        except s3.exceptions.NoSuchKey:
            old = {"snapshots": []}
        snap = {
            "ts": payload["computed_at"],
            "n_engines": payload["summary"]["n_engines"],
            "n_fresh": payload["summary"]["n_fresh"],
            "n_decaying": payload["summary"]["n_decaying_or_dead"],
            "n_strengthening": payload["summary"]["n_strengthening"],
        }
        old["snapshots"] = (old.get("snapshots") or []) + [snap]
        old["snapshots"] = old["snapshots"][-104:]  # 2 years of weekly snapshots
        s3.put_object(
            Bucket=BUCKET, Key=HIST_KEY,
            Body=json.dumps(old, indent=2).encode(),
            ContentType="application/json",
            CacheControl="max-age=600",
        )
    except Exception as e:
        logger.error(f"history_write_fail: {e}")


def lambda_handler(event, context):
    started = datetime.now(timezone.utc)
    logger.info(f"signal-halflife starting at {started.isoformat()}")

    # 1. Scan all outcomes
    stats, scan_meta = scan_outcome_stats(context)
    n_outcomes = scan_meta["items_read"]
    logger.info(f"scanned {n_outcomes} outcomes ({scan_meta})")
    if not n_outcomes:
        # ops 4265: an empty outcomes table is a FINDING, not a reason to
        # freeze the artifact. Write it honestly so the dashboard and the
        # freshness contract both see the true state of the edge pipeline.
        payload = {
            "computed_at": started.isoformat(),
            "version": ENGINE_VERSION,
            "n_outcomes_scanned": 0,
            "scan": scan_meta,
            "summary": {"n_engines": 0, "n_fresh": 0,
                        "n_decaying_or_dead": 0, "n_strengthening": 0,
                        "n_marginal": 0},
            "engines": {}, "rankings": {},
            "status": "NO_OUTCOMES",
            "status_detail": ("DynamoDB table 'justhodl-outcomes' returned "
                              "zero items -- the outcome-tracking pipeline "
                              "upstream is dry (same family as the empty "
                              "SSM calibration weights). Edge half-life "
                              "cannot be computed until outcomes flow."),
        }
        s3.put_object(Bucket=BUCKET, Key=OUT_KEY,
                      Body=json.dumps(payload, default=str,
                                      indent=2).encode(),
                      ContentType="application/json",
                      CacheControl="max-age=3600, public")
        logger.warning("no outcomes -- honest-empty artifact written")
        return {"statusCode": 200,
                "body": json.dumps({"degraded": "no_outcomes"})}

    # 2. Compute per-engine stats
    engines = compute_engine_stats(stats)
    logger.info(f"computed stats for {len(engines)} engines")

    # 3. Rankings
    rankings = compute_rankings(engines)

    # 4. Build payload
    payload = {
        "computed_at": started.isoformat(),
        "elapsed_seconds": round((datetime.now(timezone.utc) - started).total_seconds(), 2),
        "version": ENGINE_VERSION,
        "n_outcomes_scanned": n_outcomes,
        "scan": scan_meta,
        "summary": {
            "n_engines": len(engines),
            "n_fresh": sum(1 for e in engines.values() if e["edge_status"] == "FRESH"),
            "n_decaying_or_dead": sum(1 for e in engines.values() if e["edge_status"] in ("DECAYING", "DECAYED")),
            "n_strengthening": sum(1 for e in engines.values() if e["edge_status"] == "STRENGTHENING"),
            "n_marginal": sum(1 for e in engines.values() if e["edge_status"] in ("MARGINAL", "NO_EDGE")),
        },
        "engines": engines,
        "rankings": rankings,
        "methodology": {
            "half_life_def": "horizon at which edge (hit_rate - 0.5) drops below 50% of peak edge",
            "min_sample_size": MIN_N,
            "decay_trend_window": "90 days",
            "edge_status_thresholds": {
                "STRENGTHENING": "decay_trend_90d > +0.10",
                "DECAYING": "decay_trend_90d < -0.10",
                "DECAYED": "DECAYING + peak_edge < 0.02",
                "MARGINAL": "peak_edge < 0.02",
            },
        },
    }

    # 5. Write outputs
    s3.put_object(
        Bucket=BUCKET, Key=OUT_KEY,
        Body=json.dumps(payload, default=str, indent=2).encode(),
        ContentType="application/json",
        CacheControl="max-age=3600, public",
    )
    update_history(payload)
    logger.info(f"wrote {OUT_KEY}")

    # 6. Telegram digest
    try:
        send_telegram(telegram_digest(rankings, engines))
    except Exception as e:
        logger.error(f"telegram_digest_fail: {e}")

    return {
        "statusCode": 200,
        "headers": {"Content-Type": "application/json", "Access-Control-Allow-Origin": "*"},
        "body": json.dumps({
            "ok": True,
            "n_engines": len(engines),
            "n_outcomes": n_outcomes,
            "scan_complete": scan_meta["complete"],
            "summary": payload["summary"],
            "elapsed": payload["elapsed_seconds"],
        }),
    }

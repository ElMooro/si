"""
justhodl-outcome-checker  (grading loop v5, 2026-12-11)

Grades every tracked signal from dated closes in the house price banks, never a live quote:
  entry = the first close printed after the signal was logged, exit = the first close at or after logged_at + N days,
  split-adjusted onto one share basis (price_bank), SPY measured over the same sessions for alpha.

Each run rebuilds the whole grade ledger (data/signal-grades/ledger.json.gz) from the signals table, so the result does
not depend on how often or when the job runs and nothing is waited on one signal at a time. Rows of signals that have
since expired from the table are carried forward unchanged. Then, for signals still open in the table, newly decided
windows are written back to the record and to justhodl-outcomes for the engines that read those (existing outcome rows
are never overwritten), and each open signal keeps its entry close (entry_mark) once it is known.

Replaces the v4 checker (live re-pricing of each open signal, ~30 KB); the shared modules price_bank and grade_ledger
now hold the pricing and grading, so this handler is smaller by design. Schedule unchanged (21:29 UTC daily).
"""
import json
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from decimal import Decimal

import boto3
from botocore.config import Config

try:
    from _sentry_lite import track_errors
except Exception:  # noqa: BLE001
    def track_errors(fn):
        return fn

import price_bank as PB
import grade_ledger as GL
import graded_signals as GS
import by_ticker
from outcome_integrity import CONTRACT as OUTCOME_CONTRACT

REGION = "us-east-1"
SIGNALS_TABLE = "justhodl-signals"
OUTCOMES_TABLE = "justhodl-outcomes"
S3_BUCKET = "justhodl-dashboard-live"
SCAN_SEGMENTS = 8
WRITE_THREADS = 16
OPEN = ("pending", "partial")
_cfg = Config(retries={"max_attempts": 8, "mode": "adaptive"}, max_pool_connections=64)
dynamodb = boto3.resource("dynamodb", region_name=REGION, config=_cfg)
ddb = boto3.client("dynamodb", region_name=REGION, config=_cfg)
s3 = boto3.client("s3", region_name=REGION, config=_cfg)

PROJECTION = ["signal_id", "signal_type", "status", "measure_against", "ticker", "predicted_direction", "direction",
              "benchmark", "logged_at", "logged_epoch", "ts_iso", "check_windows", "horizon_days", "prediction_origin",
              "source", "outcomes", "regime_at_log", "entry_mark"]


def _plain(v):
    if isinstance(v, Decimal):
        return int(v) if v == v.to_integral_value() else float(v)
    if isinstance(v, dict):
        return {k: _plain(x) for k, x in v.items()}
    if isinstance(v, (list, tuple, set)):
        return [_plain(x) for x in v]
    return v


def _dec(v):
    if isinstance(v, float):
        return Decimal(repr(v)) if v == v and v not in (float("inf"), float("-inf")) else None
    if isinstance(v, dict):
        return {k: _dec(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [_dec(x) for x in v]
    return v


def scan_signals():
    """Every signal record, projected to what grading needs, normalized. Parallel segments, no truncation."""
    names = {"#a%d" % i: n for i, n in enumerate(PROJECTION)}
    names["#md"], names["#rg"] = "metadata", "regime"
    proj = ",".join("#a%d" % i for i in range(len(PROJECTION))) + ",#md.#rg"
    table = dynamodb.Table(SIGNALS_TABLE)

    def segment(seg):
        out, kw = [], {"ProjectionExpression": proj, "ExpressionAttributeNames": names, "Segment": seg,
                       "TotalSegments": SCAN_SEGMENTS}
        while True:
            resp = table.scan(**kw)
            for item in resp.get("Items", []):
                out.append(GL.normalize(_plain(item)))
            if not resp.get("LastEvaluatedKey"):
                return out
            kw["ExclusiveStartKey"] = resp["LastEvaluatedKey"]

    with ThreadPoolExecutor(max_workers=SCAN_SEGMENTS) as pool:
        parts = list(pool.map(segment, range(SCAN_SEGMENTS)))
    return [s for part in parts for s in part]


def _outcome_for_record(row, now_iso):
    """Slim result stored on the signal record (no marks; the full lineage is on the outcome row and the ledger)."""
    g = lambda f: row[GL.IDX[f]]  # noqa: E731
    if g("status") != "graded":
        return {"correct": None, "status": "UNSCOREABLE", "reason": g("reason"), "checked_at": now_iso, "source": GL.CONTRACT}
    out = {"correct": g("correct"), "graded_at_session": PB.session_of(g("exit_t"), g("kind")),
           "entry_session": PB.session_of(g("entry_t"), g("kind")), "exit_rule": g("exit_rule"),
           "price_at_signal": g("entry_raw") * (g("entry_factor") or 1.0), "price_at_check": g("exit_raw"),
           "checked_at": now_iso, "source": GL.CONTRACT}
    ret = g("return_pct")
    out["actual_direction"] = "UP" if ret > GL.NEUTRAL_BAND_PCT else "DOWN" if ret < -GL.NEUTRAL_BAND_PCT else "NEUTRAL"
    if g("direction") in ("OUTPERFORM", "UNDERPERFORM"):
        out["excess_return"] = g("excess_pct")
        out["asset_return_pct"] = ret
    else:
        out["return_pct"] = ret
        if g("excess_pct") is not None:
            out["alpha_vs_spy_pct"] = g("excess_pct")
    return out


def _outcome_item(row, sig, now, now_iso):
    g = lambda f: row[GL.IDX[f]]  # noqa: E731
    m = GL.materialize(row)
    oc = m["outcome"]
    oc.update(_outcome_for_record(row, now_iso))
    if g("status") == "graded":
        oc["sizing_eligible"] = False
        if g("direction") in ("OUTPERFORM", "UNDERPERFORM"):
            oc["asset_price"] = oc["marks"]["asset"]["price"]
            oc["benchmark_price"] = oc["marks"]["benchmark"]["price"]
    item = {"outcome_id": "%s_%s" % (g("signal_id"), g("window_key")), "signal_id": g("signal_id"),
            "signal_type": g("signal_type"), "window_key": g("window_key"), "correct": g("correct"),
            "predicted_dir": g("direction"), "prediction_origin": g("prediction_origin") or "unverified_legacy",
            "outcome": oc, "logged_at": g("logged_at"), "regime_at_log": g("regime"), "checked_at": now_iso,
            "grade_source": GL.CONTRACT, "ttl": int(now.timestamp()) + 365 * 86400}
    if g("status") != "graded":
        item["status"] = "UNSCOREABLE"
    return _dec(item)


def write_back(open_work, now, budget_end):
    """open_work: [(sig, new_rows, entry_mark)] for open signals. Returns counters. Idempotent; stops at budget_end."""
    now_iso = now.isoformat()
    otable = dynamodb.Table(OUTCOMES_TABLE)
    stable = dynamodb.Table(SIGNALS_TABLE)
    stats = {"outcome_rows_written": 0, "outcome_rows_already_present": 0, "signals_updated": 0, "entry_marks_saved": 0,
             "graded_windows": 0, "unscoreable_windows": 0, "errors": 0, "deferred": 0}

    def one(work):
        sig, rows, entry_mark = work
        if time.time() > budget_end:
            return "deferred", None
        local = {"w": 0, "p": 0, "g": 0, "u": 0, "e": 0, "m": 0}
        try:
            for r in rows:
                try:
                    otable.put_item(Item=_outcome_item(r, sig, now, now_iso), ConditionExpression="attribute_not_exists(outcome_id)")
                    local["w"] += 1
                except ddb.exceptions.ConditionalCheckFailedException:
                    local["p"] += 1
                local["g" if r[GL.IDX["status"]] == "graded" else "u"] += 1
            names, values, sets = {}, {":t": now_iso}, ["last_checked = :t"]
            if rows:
                names["#s"] = "status"
                decided = set(sig["decided_windows"]) | {r[GL.IDX["window_key"]] for r in rows}
                values[":s"] = "complete" if {"day_%d" % n for n in sig["windows"]} <= decided else "partial"
                sets.append("#s = :s")
                new = {r[GL.IDX["window_key"]]: _outcome_for_record(r, now_iso) for r in rows}
                if sig["has_outcomes_attr"]:
                    for i, (wk, val) in enumerate(sorted(new.items())):
                        names["#w%d" % i] = wk
                        values[":o%d" % i] = _dec(val)
                        sets.append("outcomes.#w%d = :o%d" % (i, i))
                else:
                    values[":o"] = _dec(new)
                    sets.append("outcomes = :o")
            if entry_mark is not None and not sig["has_entry_mark"]:
                values[":em"] = _dec(entry_mark)
                sets.append("entry_mark = if_not_exists(entry_mark, :em)")
                local["m"] += 1
            if len(sets) > 1:
                kw = {"Key": {"signal_id": sig["signal_id"]}, "UpdateExpression": "SET " + ", ".join(sets),
                      "ExpressionAttributeValues": values, "ConditionExpression": "attribute_exists(signal_id)"}
                if names:
                    kw["ExpressionAttributeNames"] = names
                stable.update_item(**kw)
        except Exception as e:  # noqa: BLE001
            print("[CHECKER] write failed for %s: %s" % (sig["signal_id"][:60], str(e)[:200]))
            local["e"] += 1
        return "ok", local

    with ThreadPoolExecutor(max_workers=WRITE_THREADS) as pool:
        for state, local in pool.map(one, open_work):
            if state == "deferred":
                stats["deferred"] += 1
                continue
            stats["outcome_rows_written"] += local["w"]
            stats["outcome_rows_already_present"] += local["p"]
            stats["graded_windows"] += local["g"]
            stats["unscoreable_windows"] += local["u"]
            stats["entry_marks_saved"] += local["m"]
            stats["errors"] += local["e"]
            stats["signals_updated"] += 1
    return stats


def run(budget_s=840.0, write=True, now=None):
    t0 = time.time()
    now = now or datetime.now(timezone.utc)
    signals = scan_signals()
    t_scan = time.time() - t0
    print("[CHECKER] scanned %d signals in %.1fs" % (len(signals), t_scan))

    bank = PB.Bank(s3, S3_BUCKET, now)
    eq, cr = {"SPY"}, set()
    for s in signals:
        if s["reason"] or not s["symbol"]:
            continue
        if s["kind"] == "crypto":
            cr.add(s["symbol"])
            if s["bench"]:
                cr.add(s["bench"])
        else:
            eq.add(s["symbol"])
            if s["bench"]:
                eq.add(s["bench"])
    bank.preload(eq, cr)
    t_bank = time.time() - t0 - t_scan
    print("[CHECKER] bank: %d equity, %d crypto symbols in %.1fs %s" % (len(eq), len(cr), t_bank, bank.stats))
    if bank.calendar() is None or not len(bank.calendar()):
        raise RuntimeError("SPY calendar unavailable from the price bank; refusing to grade")

    rows, open_work, seen = [], [], set()
    n_waiting = 0
    for s in signals:
        seen.add(s["signal_id"])
        try:
            srows, entry_mark = GL.grade(s, bank, now)
        except Exception as e:  # noqa: BLE001 - one bad record never stops the ledger
            print("[CHECKER] grade failed for %s: %s" % (s["signal_id"][:60], e))
            srows, entry_mark = [], None
        rows.extend(srows)
        n_waiting += max(0, len(s["windows"]) - len(srows))
        if s["status"] in OPEN:
            new = [r for r in srows if r[GL.IDX["window_key"]] not in s["decided_windows"]]
            if new or (entry_mark is not None and not s["has_entry_mark"]):
                open_work.append((s, new, entry_mark))
    t_grade = time.time() - t0 - t_scan - t_bank

    prev_doc, prev_rows = GL.load(s3, S3_BUCKET)
    carried = [r for r in prev_rows if r[GL.IDX["signal_id"]] not in seen]
    rows.extend(carried)
    rows.sort(key=lambda r: r[0])
    summary = GL.summarize(rows, now)
    summary.update({"signals_scanned": len(signals), "windows_waiting_for_a_close": n_waiting,
                    "rows_carried_from_expired_signals": len(carried), "bank_stats": bank.stats,
                    "open_signals_to_update": len(open_work),
                    "timings_s": {"scan": round(t_scan, 1), "bank": round(t_bank, 1), "grade": round(t_grade, 1)}})
    header = {"generated_at": now.isoformat(), "calendar_last_session": PB.session_of(bank.calendar().last_t),
              "signals_scanned": len(signals), "outcome_lineage_contract": OUTCOME_CONTRACT}
    body = GL.encode(header, rows)
    del prev_rows
    if write:
        s3.put_object(Bucket=S3_BUCKET, Key=GL.LEDGER_KEY, Body=body, ContentType="application/json", ContentEncoding="gzip",
                      CacheControl="no-cache")
        s3.put_object(Bucket=S3_BUCKET, Key=GL.HISTORY_ROOT + now.date().isoformat() + ".json.gz", Body=body,
                      ContentType="application/json", ContentEncoding="gzip")
        s3.put_object(Bucket=S3_BUCKET, Key=GS.KEY, Body=GS.encode(rows, GL.IDX, now.isoformat()),
                      ContentType="application/json", ContentEncoding="gzip", CacheControl="no-cache")
        writes = write_back(open_work, now, t0 + budget_s)
    else:
        writes = {"dry_run": True, "would_update_signals": len(open_work),
                  "would_write_windows": sum(len(w[1]) for w in open_work)}
    summary["write_back"] = writes
    if write:
        try:  # past calls by ticker for the trading journal; never in the way of the grades
            summary["by_ticker"] = by_ticker.publish(s3, S3_BUCKET, signals, rows, GL.IDX, now.isoformat())
        except Exception as e:  # noqa: BLE001
            print("[CHECKER] by-ticker files failed: %s" % e)
    summary["ledger_bytes"] = len(body)
    summary["timings_s"]["total"] = round(time.time() - t0, 1)
    if write:
        s3.put_object(Bucket=S3_BUCKET, Key=GL.SUMMARY_KEY, Body=json.dumps(summary, default=str).encode(),
                      ContentType="application/json", CacheControl="no-cache")
    print("[CHECKER] %s" % json.dumps({k: summary[k] for k in ("rows", "by_status", "write_back", "timings_s")}, default=str))
    return summary


@track_errors
def lambda_handler(event, context):
    event = event or {}
    if event.get("validation_only"):
        return {"ok": True, "validation_only": True, "lineage_contract": OUTCOME_CONTRACT, "ledger_contract": GL.CONTRACT,
                "ledger_writes": 0}
    if event.get("only") == "by_ticker":   # from the ledger as it stands, no table scan
        out = by_ticker.publish(s3, S3_BUCKET, [], GL.load(s3, S3_BUCKET)[1], GL.IDX, datetime.now(timezone.utc).isoformat())
        return {"statusCode": 200, "body": json.dumps(out)}
    remaining = context.get_remaining_time_in_millis() / 1000.0 if context and hasattr(context, "get_remaining_time_in_millis") else 840.0
    summary = run(budget_s=max(30.0, remaining - 60.0), write=not event.get("dry_run"))
    resolved = (summary.get("write_back") or {}).get("graded_windows", 0)
    if resolved and not event.get("dry_run"):
        try:  # best-effort: the calibrator and alpha-calibrator re-run on fresh grades
            from system_events import publish, EVT_OUTCOME_RESOLVED
            publish(EVT_OUTCOME_RESOLVED, {"n_resolved": resolved, "as_of": datetime.now(timezone.utc).isoformat()},
                    source_engine="outcome-checker")
        except Exception as e:  # noqa: BLE001
            print("[CHECKER] event publish failed: %s" % e)
    return {"statusCode": 200, "body": json.dumps({"rows": summary["rows"], "by_status": summary["by_status"],
                                                   "write_back": summary["write_back"], "timings_s": summary["timings_s"]},
                                                  default=str)}

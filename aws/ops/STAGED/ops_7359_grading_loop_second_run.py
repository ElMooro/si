#!/usr/bin/env python3
"""ops 7358 - live run of grading loop v5 (2026-12-11 audit fix 1): run the outcome checker, then the scorecard, then
the calibrator, once each, and report what they produced.

Invokes three Lambdas synchronously (their normal jobs; the checker writes the grade ledger and the newly decided
windows of open signals, the scorecard and calibrator publish as on any scheduled run). Reads their outputs back.
Deletes nothing.
"""
from pathlib import Path
import base64
import gzip
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7359_grading_loop_live_run"
BUCKET = "justhodl-dashboard-live"
STEPS = sys.argv[1].split(",") if len(sys.argv) > 1 else ["checker", "scorecard", "calibrator"]


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    cfg = Config(read_timeout=960, connect_timeout=20, retries={"max_attempts": 0})
    lam = boto3.client("lambda", region_name="us-east-1", config=cfg)
    s3 = boto3.client("s3", region_name="us-east-1")
    ev = boto3.client("events", region_name="us-east-1")

    def getj(key):
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        if b[:2] == b"\x1f\x8b":
            b = gzip.decompress(b)
        return json.loads(b)

    def invoke(r, fn, payload=None):
        t = time.time()
        resp = lam.invoke(FunctionName=fn, InvocationType="RequestResponse", LogType="Tail",
                          Payload=json.dumps(payload or {}).encode())
        tail = base64.b64decode(resp.get("LogResult", "")).decode(errors="replace")
        body = resp["Payload"].read().decode(errors="replace")
        rep = re.search(r"REPORT .*", tail)
        r.log("%s: %.0fs, error=%s" % (fn, time.time() - t, resp.get("FunctionError")))
        if rep:
            r.log("`%s`" % rep.group(0)[:300])
        r.log("response: `%s`" % body[:1500])
        if resp.get("FunctionError"):
            r.fail("%s failed; log tail:\n```\n%s\n```" % (fn, tail[-2500:]))
        return resp.get("FunctionError") is None

    with report(NAME) as r:
        r.heading("Grading loop v5.1: second live run")
        r.section("Function settings and schedules")
        for fn in ("justhodl-outcome-checker", "justhodl-signal-scorecard", "justhodl-calibrator"):
            c = lam.get_function_configuration(FunctionName=fn)
            r.log("%s mem=%s timeout=%s modified=%s sha=%s" % (fn, c["MemorySize"], c["Timeout"], c["LastModified"], c["CodeSha256"]))
            arn = c["FunctionArn"]
            for n in ev.list_rule_names_by_target(TargetArn=arn).get("RuleNames", []):
                rule = ev.describe_rule(Name=n)
                r.log("  rule %s: %s %s" % (n, rule.get("State"), rule.get("ScheduleExpression") or rule.get("EventPattern")))

        if "checker" in STEPS:
            r.section("Outcome checker")
            if invoke(r, "justhodl-outcome-checker"):
                s = getj("data/signal-grades/summary.json")
                r.log("summary: `%s`" % json.dumps({k: s.get(k) for k in ("rows", "by_status", "signals_scanned", "windows_waiting_for_a_close",
                                                                           "rows_carried_from_expired_signals", "open_signals_to_update",
                                                                           "write_back", "timings_s", "ledger_bytes", "bank_stats")}, default=str))
                r.log("unscoreable reasons: `%s`" % json.dumps(s.get("unscoreable_reasons")))
                types = s.get("by_signal_type") or {}
                r.log("signal types with explicit directional grades: %d" % len(types))
                rows = sorted(types.items(), key=lambda kv: -kv[1]["n"])
                r.log("| signal type | grades | signals | hit rate | Wilson low | avg signed return % | alpha vs SPY % (n) | rank-obs rows |")
                r.log("|---|---|---|---|---|---|---|---|")
                for st, v in rows[:80]:
                    r.log("| %s | %d | %d | %s | %s | %s | %s (%d) | %d |" % (st, v["n"], v["signals"], v["hit_rate"], v["wilson_lower"],
                                                                         v["avg_signed_return_pct"], v["avg_alpha_vs_spy_pct"],
                                                                         v["n_alpha_vs_spy"], v["rank_observation_rows"]))

        if "scorecard" in STEPS:
            r.section("Signal scorecard")
            if invoke(r, "justhodl-signal-scorecard", {"suppress_alerts": True}):
                card = getj("data/signal-scorecard.json")
                r.log("totals: `%s`" % json.dumps({k: v for k, v in card.items() if k.startswith("n_") or k in ("outcome_source", "portfolio_wilson_lb")}, default=str)[:2500])
                for row in sorted(card.get("scorecard") or [], key=lambda x: -x.get("n_scored", 0))[:40]:
                    r.log("- %s: scored %s, hit %s, LB %s, alpha %s%% (n %s, t %s, %s), quarantined %s %s" % (
                        row["signal_type"], row["n_scored"], row["hit_rate"], row["wilson_lb"], row.get("alpha_mean_excess_pct"),
                        row.get("alpha_n"), row.get("alpha_t_stat"), row.get("alpha_descriptive_status"), row["n_quarantined"],
                        json.dumps(dict(sorted(row["quarantine_reasons"].items(), key=lambda kv: -kv[1])[:3]))))

        if "calibrator" in STEPS:
            r.section("Calibrator")
            try:
                old = getj("data/backups/grading-loop-20261211/s3/calibration/weights.json")
            except Exception:  # noqa: BLE001
                old = {}
            if invoke(r, "justhodl-calibrator"):
                latest = getj("calibration/latest.json")
                new = getj("calibration/weights.json")
                r.log("input: `%s`; total_outcomes=%s types=%s" % (json.dumps(latest.get("input")), latest.get("total_outcomes"), latest.get("signal_types_tracked")))
                ow, nw = old.get("weights") or old, new.get("weights") or new
                acc = latest.get("accuracy_by_type") or {}
                changed = []
                for st in sorted(set(ow) | set(nw)):
                    a, b = ow.get(st), nw.get(st)
                    if isinstance(a, (int, float)) or isinstance(b, (int, float)):
                        if a != b:
                            changed.append((st, a, b, (acc.get(st) or {}).get("n"), (acc.get(st) or {}).get("accuracy")))
                r.log("weights changed: %d" % len(changed))
                for st, a, b, n, ac in sorted(changed, key=lambda x: -(x[3] or 0))[:60]:
                    r.log("- %s: %s -> %s (n=%s, accuracy=%s)" % (st, a, b, n, ac))


if __name__ == "__main__":
    main()

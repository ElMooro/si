"""ops 9985 - read-only: the Dec 19 freshness notice lists risk-reward calibration (engine failed 1 of 5 runs),
pick-models state, forensic screen and sell rules as not rewritten. Logs since Dec 16 (every page), daily runs /
errors, schedules, and each document's write time and own date. Nothing is written or invoked."""
from pathlib import Path
import gzip
import json
import re
import sys
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET = "justhodl-dashboard-live"
ENGINES = {
    "justhodl-risk-reward": ["data/risk-reward/calibration.json", "data/risk-reward.json"],
    "justhodl-pick-models": ["data/pick-models/_state.json", "data/pick-models.json"],
    "justhodl-forensic-screen": ["data/forensic-screen.json"],
    "justhodl-sell-rules": ["data/sell-rules.json"],
}
DATE_RE = re.compile(r'"(generated_at|updated_at|as_of|asof|built_at)"\s*:\s*"([^"]+)"')


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    cw = boto3.client("cloudwatch", region_name="us-east-1")
    sch = boto3.client("scheduler", region_name="us-east-1")
    ev_ = boto3.client("events", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    start = int((now - timedelta(days=3, hours=12)).timestamp() * 1000)
    with report("ops_9985_pick_engines_stale_triage") as r:
        r.heading("ops 9985 - pick engines in the Dec 19 freshness notice")
        for fn, docs in ENGINES.items():
            r.section(fn)
            try:
                c = lam.get_function_configuration(FunctionName=fn)
                r.log("timeout %s s, memory %s, modified %s, state %s" % (c.get("Timeout"), c.get("MemorySize"), c.get("LastModified"), c.get("LastUpdateStatus")))
                try:
                    r.log("reserved concurrency %s" % lam.get_function_concurrency(FunctionName=fn).get("ReservedConcurrentExecutions"))
                except Exception as exc:  # noqa: BLE001
                    r.log("concurrency: %s" % str(exc)[:80])
            except Exception as exc:  # noqa: BLE001
                r.warn("config: %s" % str(exc)[:120])
            try:
                for s in sch.list_schedules(NamePrefix=fn).get("Schedules", []):
                    d = sch.get_schedule(Name=s["Name"], GroupName=s.get("GroupName", "default"))
                    r.log("scheduler %s %s %s" % (s["Name"], d.get("ScheduleExpression"), d.get("State")))
            except Exception as exc:  # noqa: BLE001
                r.log("scheduler: %s" % str(exc)[:80])
            try:
                arn = "arn:aws:lambda:us-east-1:857687956942:function:" + fn
                for rn in ev_.list_rule_names_by_target(TargetArn=arn).get("RuleNames", []):
                    d = ev_.describe_rule(Name=rn)
                    r.log("rule %s %s %s" % (rn, d.get("ScheduleExpression") or "event", d.get("State")))
            except Exception as exc:  # noqa: BLE001
                r.log("rules: %s" % str(exc)[:80])
            for metric in ("Invocations", "Errors", "Throttles"):
                try:
                    m = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=metric, Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                                 StartTime=now - timedelta(days=4), EndTime=now, Period=86400, Statistics=["Sum"])
                    pts = sorted(m.get("Datapoints", []), key=lambda p: p["Timestamp"])
                    r.log("%s: %s" % (metric, ", ".join("%s=%d" % (p["Timestamp"].strftime("%m-%d"), p["Sum"]) for p in pts) or "none"))
                except Exception as exc:  # noqa: BLE001
                    r.log("%s: %s" % (metric, str(exc)[:80]))
            for k in docs:
                try:
                    h = s3.head_object(Bucket=BUCKET, Key=k)
                    raw = s3.get_object(Bucket=BUCKET, Key=k, Range="bytes=0-65535")["Body"].read()
                    if raw[:2] == b"\x1f\x8b":
                        try:
                            raw = gzip.decompress(raw)
                        except Exception:  # noqa: BLE001
                            pass
                    dates = DATE_RE.findall(raw.decode("utf-8", "ignore"))[:4]
                    r.log("%s written %s, %d B, own dates %s" % (k, h["LastModified"].strftime("%m-%d %H:%M"), h["ContentLength"], dates))
                except Exception as exc:  # noqa: BLE001
                    r.log("%s: %s" % (k, str(exc)[:80]))
            ev, token, pages = [], None, 0
            try:
                while pages < 40:
                    kw = dict(logGroupName="/aws/lambda/" + fn, startTime=start, limit=1000,
                              filterPattern='- "INIT_START" - "END RequestId" - "XRAY"')
                    if token:
                        kw["nextToken"] = token
                    o = logs.filter_log_events(**kw)
                    ev += o.get("events", [])
                    pages += 1
                    token = o.get("nextToken")
                    if not token:
                        break
            except Exception as exc:  # noqa: BLE001
                r.warn("logs: %s" % str(exc)[:120])
            ev.sort(key=lambda e: e["timestamp"])
            r.log("%d log lines over %d pages" % (len(ev), pages))
            for e in ev[-60:]:
                msg = re.sub(r"(api[_-]?key|token|apikey)=[^&\s\"]+", r"\1=***", e["message"].strip(), flags=re.I)
                r.log("%s %s" % (datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M:%S"), msg[:400]))
        r.ok("probe done")


if __name__ == "__main__":
    main()

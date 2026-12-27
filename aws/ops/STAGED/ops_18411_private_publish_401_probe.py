"""ops 18411 (read only) - failing-engines task, Dec 27: why justhodl-risk-sizer (HTTP 401 on the private-artifact PUT) and
justhodl-portfolio-snapshot (publication answer refused) stopped on Dec 26. For each engine that publishes a private file:
does it keep the service secret in a setting, and does that equal the first or second secret (booleans only); 401 lines since
Dec 25 18:00 UTC. Also when the two secret parameters last changed. No value is printed; nothing is invoked or changed."""
from pathlib import Path
import hashlib
import sys
import time
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
START = int(datetime(2026, 12, 25, 18, tzinfo=timezone.utc).timestamp() * 1000)
FIRST, SECOND, SETTING = "/justhodl/api-admin/token", "/justhodl/api-admin/token-2", "JH_SERVICE_TOKEN"
ENGINES = """ai ai-brief ai-brief-router ai-chat ask ask-desk behavior-mirror brain-sync contract-gate devils-advocate
fleet-freshness-monitor fleet-monitor history-api journal-grader ka-metrics khalid-metrics master-ranker my-brief notes-intel
page-ai-commentary playbook-engine pm-decision portfolio-catalysts portfolio-risk portfolio-sizer portfolio-snapshot
public-archive-index risk-sizer sharadar-desk signal-genealogy signal-harvester trade-journal vol-regime watchlist whats-changed""".split()


def h(v):
    return hashlib.sha256((v or "").encode()).hexdigest()


def main():
    import boto3
    from ops_report import report
    ssm = boto3.client("ssm", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    with report("ops_18411_private_publish_401_probe") as r:
        r.heading("ops 18411 - private publication 401s")
        vals = {}
        for name in (FIRST, SECOND):
            try:
                p = ssm.get_parameter(Name=name, WithDecryption=True)["Parameter"]
                vals[name] = h(p["Value"])
                r.kv(parameter=name, modified=str(p.get("LastModifiedDate")), version=p.get("Version"))
            except Exception as e:  # noqa: BLE001
                r.kv(parameter=name, missing=type(e).__name__)
        r.section("engines")
        for short in ENGINES:
            fn = "justhodl-" + short
            try:
                c = lam.get_function_configuration(FunctionName=fn)
            except Exception as e:  # noqa: BLE001
                r.log("%s: %s" % (fn, type(e).__name__))
                continue
            env = (c.get("Environment") or {}).get("Variables") or {}
            held = env.get(SETTING)
            kind = "none" if held is None else ("first" if h(held) == vals.get(FIRST) else "second" if h(held) == vals.get(SECOND) else "OTHER")
            n, last = 0, None
            try:
                ev = logs.filter_log_events(logGroupName="/aws/lambda/" + fn, startTime=START, limit=200,
                                            filterPattern='?"401" ?Unauthorized ?"response not accepted"').get("events") or []
                ev = [e for e in ev if "Duration:" not in e["message"]]
                n, last = len(ev), (time.strftime("%m-%d %H:%M", time.gmtime(ev[-1]["timestamp"] / 1000)) if ev else None)
            except Exception as e:  # noqa: BLE001
                last = type(e).__name__
            r.log("%s setting=%s modified=%s refusals=%d last=%s" % (fn, kind, c.get("LastModified", "")[:16], n, last))


if __name__ == "__main__":
    main()

"""ops 13825 - read-only: where justhodl-theme-heat's second run stands (state file, document version, the last hour of its
log: durations, timeouts, errors, Wikipedia reads). Changes nothing."""
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_13825_theme_heat_status"
BUCKET = "justhodl-dashboard-live"

with report(NAME) as r:
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    try:
        cfg = lam.get_function_configuration(FunctionName="justhodl-theme-heat")
        r.log("function %s modified %s state %s" % (cfg.get("Version"), cfg.get("LastModified"), cfg.get("State")))
    except Exception as e:  # noqa: BLE001
        r.fail("function not read: %s" % e)
        sys.exit(1)
    for k in ("data/theme-heat/_state.json", "data/theme-heat.json"):
        try:
            h = s3.head_object(Bucket=BUCKET, Key=k)
            doc = json.loads(s3.get_object(Bucket=BUCKET, Key=k)["Body"].read())
            r.log("%s modified %s version %s at %s %s" % (k, h["LastModified"].isoformat(), doc.get("version"), doc.get("at") or doc.get("generated_at"),
                                                         json.dumps({x: doc.get(x) for x in ("rule", "verdict", "elapsed_seconds", "missing")})[:600]))
        except Exception as e:  # noqa: BLE001
            r.log("%s: %s" % (k, e))
    try:
        ev = logs.filter_log_events(logGroupName="/aws/lambda/justhodl-theme-heat", startTime=int((time.time() - 5400) * 1000))["events"]
        for e in ev[-60:]:
            m = e["message"].strip()
            if m and "Connection pool is full" not in m:
                r.log("%s %s" % (time.strftime("%H:%M:%S", time.gmtime(e["timestamp"] / 1000)), m[:400]))
    except Exception as e:  # noqa: BLE001
        r.log("logs: %s" % e)
    r.ok("status read")
    sys.exit(0)

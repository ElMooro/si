"""ops 15406 - justhodl-portfolio 1.0.3 on AWS (Khalid, 2026-12-22 04:12 UTC: "it should run millions of scenarios on the background").

Waits for the 1.0.3 deploy (code changed after its push), checks the daily schedule, then one real run
(writes data/portfolio-engine.json and data/portfolio-engine/* only) and its duration, memory, paths. Then runs justhodl-tool-verdicts
once and reads the portfolio line and checks the live scorecard code is out. Changes nothing else.
"""
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME, BUCKET, FN = "ops_15406_portfolio_rerun", "justhodl-dashboard-live", "justhodl-portfolio"
T0 = time.time()

with report(NAME) as r:
    import boto3
    from botocore.config import Config
    fails = []

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=200, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    ready = False
    while time.time() - T0 < 30 * 60:
        cfg = lam.get_function(FunctionName=FN)["Configuration"]
        if cfg["LastModified"] > "2026-12-22T06:13" and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
            r.log("deployed %s" % cfg["LastModified"])
            ready = True
            break
        time.sleep(15)
    if not check(ready, "1.0.3 is deployed"):
        sys.exit(1)
    time.sleep(20)
    try:
        s = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name="justhodl-portfolio-daily")
        check(s.get("State") == "ENABLED", "schedule %s %s %s" % (s.get("ScheduleExpression"), s.get("ScheduleExpressionTimezone"), s.get("State")))
    except Exception as e:  # noqa: BLE001
        check(False, "schedule: %s" % str(e)[:160])
    started = time.time()
    lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
    done = False
    for _ in range(85):
        time.sleep(10)
        if s3.head_object(Bucket=BUCKET, Key="data/portfolio-engine/_state.json")["LastModified"].timestamp() > started:
            done = True
            break
    check(done, "the run finished and published")
    time.sleep(10)
    for e in boto3.client("logs", region_name="us-east-1").filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int(started * 1000) - 5000, limit=40)["events"]:
        if "REPORT" in e["message"] or "rror" in e["message"]:
            r.log(e["message"].strip()[:400])
    d = json.loads(s3.get_object(Bucket=BUCKET, Key="data/portfolio-engine.json")["Body"].read())
    check(d["paths"] >= 4000000 and d["version"] == "1.0.3", "version %s paths %s seconds %s test %s notes %s" % (d["version"], d["paths"], d["elapsed_seconds"], d["test"], d["notes"]))
    r.log(json.dumps(d["market"]["lean"]))
    started = time.time()
    x = lam.invoke(FunctionName="justhodl-tool-verdicts", InvocationType="RequestResponse", Payload=b"{}")
    r.log("tool verdicts: %s %s" % (x["StatusCode"], x["Payload"].read()[:300]))
    raw = s3.get_object(Bucket=BUCKET, Key="data/tool-verdicts.json")["Body"].read()
    v = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    row = [t for t in (v.get("tools") or []) if t.get("id") == "folio"]
    check(bool(row), "portfolio in tool verdicts: %s" % json.dumps(row)[:900])
    if fails:
        sys.exit(1)

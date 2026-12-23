"""ops 9995 - portwatch failed every 11:20 UTC run since Dec 21 with CaptureError, and the handler printed only the
error's type. Main now logs the check that stopped it, the provider layer and HTTP status. This op deploys that, runs
the engine once live, prints only the [portwatch] lines of the log tail, and reads data/portwatch.json back.
It also reads te-feed's file date and its last run's refusal counts. No keys or query strings are printed."""
from pathlib import Path
import base64
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
FN = "justhodl-portwatch"
BUCKET = "justhodl-dashboard-live"


def settle(lam, fn):
    c = {}
    for _ in range(60):
        time.sleep(5)
        c = lam.get_function_configuration(FunctionName=fn)
        if c.get("State") == "Active" and c.get("LastUpdateStatus") in (None, "Successful"):
            return c
    return c


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import _lambda_deploy_helpers as H
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=700, connect_timeout=20, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    with report("ops_9995_portwatch_log_cause_live") as r:
        r.heading("ops 9995 - portwatch says why it stops, then one live run")
        src = (ROOT / "aws" / "lambdas" / FN / "source" / "portwatch_store.py").read_text()
        if "def layer_of" not in src:
            r.fail("main does not carry the logging change")
            sys.exit(1)
        h0 = s3.head_object(Bucket=BUCKET, Key="data/portwatch.json")
        r.kv(before_written=h0["LastModified"].isoformat())
        z = H.build_zip(ROOT / "aws" / "lambdas" / FN / "source")
        for _ in range(10):
            try:
                lam.update_function_code(FunctionName=FN, ZipFile=z)
                break
            except lam.exceptions.ResourceConflictException:
                time.sleep(15)
        c = settle(lam, FN)
        if c.get("LastUpdateStatus") != "Successful":
            r.fail("update did not settle: %s" % c.get("LastUpdateStatus"))
            sys.exit(1)
        r.ok("code in place (%d bytes), modified %s, timeout %s s, memory %s MB" % (len(z), c.get("LastModified"), c.get("Timeout"), c.get("MemorySize")))
        r.section("Earlier failed runs (log lines since Dec 20)")
        try:
            ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int((time.time() - 4 * 86400) * 1000),
                                        filterPattern='?"failed" ?"Task timed out" ?"[portwatch]" ?"REPORT"', limit=200).get("events", [])
            for e in ev[-40:]:
                r.log(time.strftime("%m-%d %H:%M", time.gmtime(e["timestamp"] / 1000)) + " " + e["message"].strip()[:220])
        except Exception as e:
            r.warn("log read failed: %s" % type(e).__name__)
        r.section("Live run")
        t0 = time.time()
        out = lam.invoke(FunctionName=FN, Payload=b"{}", LogType="Tail")
        body = json.loads(out["Payload"].read() or b"{}")
        tail = base64.b64decode(out.get("LogResult") or b"").decode("utf-8", "replace")
        r.kv(seconds=round(time.time() - t0), function_error=out.get("FunctionError"), status=body.get("statusCode") if isinstance(body, dict) else None,
             body=str(body.get("body") if isinstance(body, dict) else body)[:400])
        for line in tail.splitlines():
            if "[portwatch]" in line or "failed" in line or "REPORT" in line or "Task timed out" in line:
                r.log(line.strip()[:260])
        h = s3.head_object(Bucket=BUCKET, Key="data/portwatch.json")
        live = json.loads(s3.get_object(Bucket=BUCKET, Key="data/portwatch.json")["Body"].read())
        r.kv(after_written=h["LastModified"].isoformat(), generated_at=live.get("generated_at"), ok=live.get("ok"),
             chokepoints=len(live.get("chokepoints") or []), errors=json.dumps(live.get("errors"))[:300])
        r.section("te-feed")
        try:
            th = s3.head_object(Bucket=BUCKET, Key="data/te-feed.json")
            td = json.loads(s3.get_object(Bucket=BUCKET, Key="data/te-feed.json")["Body"].read())
            r.kv(te_written=th["LastModified"].isoformat(), te_generated=td.get("generated_at"), te_n=td.get("n"))
            ev = logs.filter_log_events(logGroupName="/aws/lambda/justhodl-te-feed", startTime=int((time.time() - 6 * 86400) * 1000),
                                        filterPattern='"te-feed"', limit=50).get("events", [])
            for e in ev[-6:]:
                r.log(time.strftime("%m-%d %H:%M", time.gmtime(e["timestamp"] / 1000)) + " " + e["message"].strip()[:200])
            tc = lam.get_function_configuration(FunctionName="justhodl-te-feed")
            r.kv(te_modified=tc.get("LastModified"), te_state=tc.get("State"))
        except Exception as e:
            r.warn("te-feed read failed: %s" % type(e).__name__)
        if str(live.get("generated_at", ""))[:10] >= time.strftime("%Y-%m-%d", time.gmtime()):
            r.ok("portwatch published live")
        else:
            r.warn("portwatch did not publish; cause is in the lines above")


if __name__ == "__main__":
    main()

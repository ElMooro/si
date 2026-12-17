"""ops 9974 - prove ecb-derived 2.2 (side-by-side ECB reads) on a live run: check the deployed timeout and code, start one run, wait for
data/ecb-derived.json to be rewritten, and read the run's log (skipped reads, duration)."""
from pathlib import Path
import json
import sys
import time
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
FN = "justhodl-ecb-derived"
KEY = "data/ecb-derived.json"


def main():
    import boto3
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    with report("ops_9974_ecb_derived_22_live_proof") as r:
        r.heading("ops 9974 - ecb-derived 2.2 live proof")
        for _ in range(40):
            c = lam.get_function_configuration(FunctionName=FN)
            if c.get("LastModified", "") >= "2026-12-17T17:10" and c.get("LastUpdateStatus") == "Successful":
                break
            time.sleep(15)
        r.kv(timeout=c.get("Timeout"), last_modified=c.get("LastModified"), code_sha=c.get("CodeSha256", "")[:12])
        if c.get("LastModified", "") < "2026-12-17T17:10":
            r.warn("2.2 deploy not landed yet (last modified %s)" % c.get("LastModified"))
            return
        before = s3.head_object(Bucket=B, Key=KEY)["LastModified"]
        r.log("before: %s" % before)
        t0 = time.time()
        lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
        after = before
        while time.time() - t0 < 960:
            time.sleep(20)
            after = s3.head_object(Bucket=B, Key=KEY)["LastModified"]
            if after > before:
                break
        r.log("after: %s (%.0f s)" % (after, time.time() - t0))
        if after > before:
            d = json.loads(s3.get_object(Bucket=B, Key=KEY)["Body"].read())
            r.ok("rewritten: generated_at %s duration_s %s n_flashing %s indicators %d" % (
                d.get("generated_at"), d.get("duration_s"), d.get("n_flashing"), len(d.get("indicators") or {})))
            r.log("headline: %s" % str(d.get("headline"))[:200])
        else:
            r.fail("not rewritten within 16 min")
        try:
            grp = "/aws/lambda/" + FN
            st = logs.describe_log_streams(logGroupName=grp, orderBy="LastEventTime", descending=True, limit=1)["logStreams"]
            ev = logs.get_log_events(logGroupName=grp, logStreamName=st[0]["logStreamName"], limit=120, startFromHead=False)["events"]
            for e in ev:
                if e["timestamp"] / 1000 >= t0 - 5:
                    r.log("  " + time.strftime("%H:%M:%S", time.gmtime(e["timestamp"] / 1000)) + " " + e["message"][:240].strip())
        except Exception as exc:  # noqa: BLE001
            r.warn("logs: %s" % str(exc)[:150])


if __name__ == "__main__":
    main()

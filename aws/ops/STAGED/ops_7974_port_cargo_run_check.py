"""ops 7974 - after ops 7973's synchronous invoke timed out on the client side: read the logs of the port-cargo runs
since 10:00 UTC Dec 15 and the state of data/port-cargo.json; if the file still predates today, invoke the function
once asynchronously and watch the file and the logs for up to 14 minutes."""
from pathlib import Path
import json
import sys
import time
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
FN = "justhodl-port-cargo"
KEY = "data/port-cargo.json"
SINCE = datetime(2026, 12, 15, 10, 0, tzinfo=timezone.utc)


def dump_logs(r, logs, since_ms):
    grp = "/aws/lambda/" + FN
    st = logs.describe_log_streams(logGroupName=grp, orderBy="LastEventTime", descending=True, limit=4).get("logStreams", [])
    for stream in st:
        if stream.get("lastEventTimestamp", 0) < since_ms:
            continue
        ev = logs.get_log_events(logGroupName=grp, logStreamName=stream["logStreamName"], startTime=since_ms, limit=200, startFromHead=True).get("events", [])
        r.log("stream %s (%d events)" % (stream["logStreamName"][-40:], len(ev)))
        for e in ev:
            r.log("  " + time.strftime("%H:%M:%S", time.gmtime(e["timestamp"] / 1000)) + " " + e["message"][:350].strip())


def state(r, s3):
    h = s3.head_object(Bucket=B, Key=KEY)
    j = json.loads(s3.get_object(Bucket=B, Key=KEY)["Body"].read())
    r.log("%s LastModified=%s bytes=%s generated_at=%s version=%s fetch_status=%s n_rows_window=%s n_ports=%s latest_data_date=%s complete_through=%s gaps=%s" % (
        KEY, h["LastModified"].isoformat(), h["ContentLength"], j.get("generated_at"), j.get("version"), j.get("fetch_status"),
        j.get("n_rows_window"), j.get("n_ports_with_data"), j.get("latest_data_date"), j.get("complete_through"), j.get("gaps")))
    return h["LastModified"]


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    with report("ops_7974_port_cargo_run_check") as r:
        r.heading("ops 7974 - port-cargo run check")
        r.section("runs since 10:00 UTC")
        dump_logs(r, logs, int(SINCE.timestamp() * 1000))
        r.section("file state")
        lm = state(r, s3)
        if lm >= SINCE:
            r.ok("data/port-cargo.json already rewritten today at %s" % lm.isoformat())
            return
        r.section("async invoke")
        t0 = datetime.now(timezone.utc)
        out = lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
        r.log("async invoke status=%s at %s" % (out.get("StatusCode"), t0.isoformat()))
        deadline = time.time() + 14 * 60
        while time.time() < deadline:
            time.sleep(30)
            if s3.head_object(Bucket=B, Key=KEY)["LastModified"] >= t0:
                break
        r.section("logs of the async run")
        dump_logs(r, logs, int(t0.timestamp() * 1000))
        r.section("file state after")
        lm = state(r, s3)
        (r.ok if lm >= t0 else r.fail)("data/port-cargo.json rewritten by the live run: %s (checked %s)" % (lm >= t0, datetime.now(timezone.utc).isoformat()))


if __name__ == "__main__":
    main()

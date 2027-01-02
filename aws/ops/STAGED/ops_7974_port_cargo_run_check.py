"""ops 7974 (second pass, after the 1.3.3 retry cap deploy) - after ops 7973's synchronous invoke timed out on the client side: read the logs of the port-cargo runs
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
        r.section("provider precheck (one feature query every 6 s for 60 s)")
        import urllib.parse, urllib.request
        q = ("https://services9.arcgis.com/weJ1QsnbMYJlCHdG/arcgis/rest/services/Daily_Ports_Data/FeatureServer/0/query?"
             + urllib.parse.urlencode({"where": "1=1", "outFields": "*", "resultRecordCount": 1, "f": "pjson"}))
        ok = 0
        for _ in range(10):
            try:
                with urllib.request.urlopen(urllib.request.Request(q, headers={"User-Agent": "JustHodl/1.0 (ops@justhodl.ai)"}), timeout=20) as resp:
                    txt = resp.read().decode("utf-8", "replace")
                good = '"error"' not in txt
            except Exception as exc:  # noqa: BLE001
                txt, good = str(exc), False
            ok += good
            r.log("%s %s" % ("OK " if good else "429", txt[txt.find("exceeded"):txt.find("exceeded") + 40] if not good else ""))
            time.sleep(6)
        if not ok:
            r.warn("PortWatch still refuses every feature query; no invoke (it would only be throttled)")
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

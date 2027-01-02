"""ops 7706 - one asynchronous run of justhodl-signal-genealogy after the cache budget fix (its 06:40 UTC schedule
would make the same run), then its log for up to 9.5 minutes and the age of its newest artifacts. Also prints the
log lines of justhodl-portfolio-snapshot's 18:57 UTC run from ops 7704 (read only), to show whether it published."""
from datetime import datetime, timezone
from pathlib import Path
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET = "justhodl-dashboard-live"


def main():
    import boto3
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_7706_genealogy_live_proof") as r:
        r.heading("ops 7706 - signal genealogy live run after the cache fix")
        r.section("portfolio snapshot run of 18:57 UTC")
        t57 = int(datetime(2026, 12, 13, 18, 57, tzinfo=timezone.utc).timestamp() * 1000)
        try:
            ev = logs.filter_log_events(logGroupName="/aws/lambda/justhodl-portfolio-snapshot", startTime=t57,
                                        endTime=t57 + 180000, limit=60).get("events", [])
            for e in ev:
                r.log(e["message"].strip().replace("\t", " ")[:240])
        except Exception as exc:  # noqa: BLE001
            r.warn("portfolio logs: %s" % exc)

        r.section("genealogy")
        conf = lam.get_function_configuration(FunctionName="justhodl-signal-genealogy")
        r.log("deployed %s, /tmp %s MB, memory %s MB" % (conf["LastModified"], conf.get("EphemeralStorage", {}).get("Size"), conf["MemorySize"]))
        for _ in range(30):
            if conf.get("EphemeralStorage", {}).get("Size") == 2048 and conf.get("LastUpdateStatus") == "Successful":
                break
            time.sleep(20)
            conf = lam.get_function_configuration(FunctionName="justhodl-signal-genealogy")
        if conf.get("EphemeralStorage", {}).get("Size") != 2048:
            r.fail("the cache fix is not deployed yet; no run made")
            return
        t0 = int(time.time() * 1000) - 5000
        lam.invoke(FunctionName="justhodl-signal-genealogy", InvocationType="Event", Payload=b"{}")
        r.log("invoked at %s" % datetime.now(timezone.utc).isoformat()[:19])
        seen, done, deadline = set(), False, time.time() + 570
        while time.time() < deadline and not done:
            time.sleep(20)
            for e in logs.filter_log_events(logGroupName="/aws/lambda/justhodl-signal-genealogy", startTime=t0, limit=500).get("events", []):
                if e["eventId"] in seen:
                    continue
                seen.add(e["eventId"])
                msg = e["message"].strip().replace("\t", " ")
                if not msg.startswith(("START", "END", "INIT_START")):
                    r.log(msg[:400])
                if msg.startswith("REPORT"):
                    done = True
        (r.ok if done else r.warn)("run %s" % ("finished" if done else "not finished in 9.5 minutes"))
        now = datetime.now(timezone.utc)
        g = []
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="data/signal-genealogy"):
            g.extend(page.get("Contents") or [])
        for o in sorted(g, key=lambda o: o["LastModified"])[-6:]:
            r.log("%s %d bytes %.2f h old" % (o["Key"], o["Size"], (now - o["LastModified"]).total_seconds() / 3600))


if __name__ == "__main__":
    main()

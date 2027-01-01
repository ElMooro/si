"""ops 18622 - PROOF after the FMP change: the bulk bank's schedule in AWS, which engines carry the new door, the shared hold, two engines that once published empty tables run
while FMP refuses (their documents before and after), and every document that shrank since 01:25 UTC. Asks FMP nothing itself. Sealed."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
LIVE = "justhodl-dashboard-live"
TRY = {"justhodl-chart-patterns": "data/chart-patterns.json", "justhodl-sympathetic-momentum": "data/sympathetic-momentum.json"}


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import sealed_report
    s3, lam, logs, sch = (boto3.client(x, region_name="us-east-1", config=Config(read_timeout=900, retries={"max_attempts": 1 if x == "lambda" else 8})) for x in ("s3", "lambda", "logs", "scheduler"))
    OUT = {}
    with report("ops_18622_fmp_guard_proof") as r:
        r.heading("ops 18622 - FMP's shared door, live")
        g = sch.get_schedule(Name="justhodl-fmp-bank-daily")
        OUT["bank"] = [g["ScheduleExpression"], g["State"], g.get("GroupName")]
        r.log("bulk bank: %s %s" % tuple(OUT["bank"][:2]))

        def marker():
            try:
                return json.loads(s3.get_object(Bucket=LIVE, Key="data/warm/fmp/_hold.json")["Body"].read())
            except Exception as e:  # noqa: BLE001
                return type(e).__name__
        OUT["hold_before"] = marker()

        def run(n):
            try:
                a = s3.head_object(Bucket=LIVE, Key=TRY[n])
                a = [a["ContentLength"], str(a["LastModified"])[:16]]
            except Exception as e:  # noqa: BLE001
                a = type(e).__name__
            t = int(time.time() * 1000)
            try:
                x = lam.invoke(FunctionName=n, Payload=b"{}")
                res = [x["StatusCode"], x.get("FunctionError"), x["Payload"].read()[:400].decode("utf-8", "replace")]
            except Exception as e:  # noqa: BLE001
                res = str(e)[:200]
            time.sleep(15)
            try:
                b = s3.head_object(Bucket=LIVE, Key=TRY[n])
                b = [b["ContentLength"], str(b["LastModified"])[:16]]
            except Exception as e:  # noqa: BLE001
                b = type(e).__name__
            ev = [e["message"].strip()[:330] for p in logs.get_paginator("filter_log_events").paginate(logGroupName="/aws/lambda/" + n, startTime=t) for e in p["events"]]
            return n, {"before": a, "after": b, "answer": res, "log": [x for x in ev if "fmp" in x.lower() or "error" in x.lower() or "REPORT" in x][:40], "n_log": len(ev)}
        with ThreadPoolExecutor(2) as ex:
            OUT["tried"] = dict(ex.map(run, TRY))
        for n, x in OUT["tried"].items():
            r.log("%s: %s -> %s" % (n, x["before"], x["after"]))
        OUT["hold_after"] = marker()
        since = int((datetime.now(timezone.utc) - timedelta(hours=8)).timestamp() * 1000)
        groups = [x["logGroupName"] for p in logs.get_paginator("describe_log_groups").paginate(logGroupNamePrefix="/aws/lambda/") for x in p["logGroups"]]

        def guard(n):
            try:
                return n[12:], [e["message"].strip()[:260] for p in logs.get_paginator("filter_log_events").paginate(logGroupName=n, startTime=since, filterPattern='?"[fmp-guard]" ?"last rows they hold" ?"[fmp-walker] FMP"', PaginationConfig={"MaxItems": 60}) for e in p["events"]]
            except Exception:  # noqa: BLE001
                return n[12:], []
        with ThreadPoolExecutor(8) as ex:
            OUT["guard"] = {n: v for n, v in ex.map(guard, groups) if v}
        v = {}
        for p in s3.get_paginator("list_object_versions").paginate(Bucket=LIVE, Prefix="data/", Delimiter="/"):
            for x in p.get("Versions", []):
                v.setdefault(x["Key"], []).append((x["LastModified"], x["Size"], x["VersionId"]))
        t0, shrank, seen = datetime(2027, 1, 1, 1, 25, tzinfo=timezone.utc), [], 0
        for k, x in v.items():
            x.sort(reverse=True)
            new, old = [y for y in x if y[0] >= t0], [y for y in x if y[0] < t0]
            if new and old:
                seen += 1
                if new[0][1] < 0.8 * old[0][1]:
                    shrank.append([k, str(new[0][0])[:16], new[0][1], str(old[0][0])[:16], old[0][1], old[0][2]])
        OUT["shrank"] = shrank
        r.log("engines with a line of the new door: %d; documents written since 01:25 UTC %d, much smaller %d; FMP held: %s" % (len(OUT["guard"]), seen, len(shrank), bool(isinstance(OUT["hold_after"], dict) and OUT["hold_after"].get("until"))))
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(OUT, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        r.ok("read")


if __name__ == "__main__":
    raise SystemExit(main())

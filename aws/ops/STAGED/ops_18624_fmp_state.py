"""ops 18624 - READ-ONLY state after the FMP change: the bulk bank's schedule in AWS, which engines carry the new door, the shared hold, how many engines are
updated, and every document that shrank since 01:25 UTC. Asks FMP nothing itself. Sealed."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
LIVE = "justhodl-dashboard-live"


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import sealed_report
    s3, lam, logs, sch = (boto3.client(x, region_name="us-east-1", config=Config(read_timeout=900, retries={"max_attempts": 1 if x == "lambda" else 8})) for x in ("s3", "lambda", "logs", "scheduler"))
    OUT = {}
    with report("ops_18624_fmp_state") as r:
        r.heading("ops 18624 - FMP's shared door, live")
        g = sch.get_schedule(Name="justhodl-fmp-bank-daily")
        OUT["bank"] = [g["ScheduleExpression"], g["State"], g.get("GroupName")]
        r.log("bulk bank: %s %s" % tuple(OUT["bank"][:2]))

        def marker():
            try:
                return json.loads(s3.get_object(Bucket=LIVE, Key="data/warm/fmp/_hold.json")["Body"].read())
            except Exception as e:  # noqa: BLE001
                return type(e).__name__
        OUT["hold_before"] = marker()

        want = {p.name for p in (ROOT / "aws/lambdas").iterdir() if any("fmp_guard" in q.read_text("utf-8", "replace") or "fmp_bankfirst" in q.read_text("utf-8", "replace") for q in p.glob("source/*.py"))}
        fns = {f["FunctionName"]: f["LastModified"][:16] for p in lam.get_paginator("list_functions").paginate() for f in p["Functions"]}
        OUT["old"] = sorted(n for n in want & set(fns) if fns[n] < "2027-01-01T04:47")
        r.log("updated: %d of %d" % (len(want & set(fns)) - len(OUT["old"]), len(want & set(fns))))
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

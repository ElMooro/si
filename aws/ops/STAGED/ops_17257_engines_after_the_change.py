"""ops 17257 - read-only: the engines since the service secret was changed (22:08 UTC, 2026-12-25): runs, errors and refusals of the engines that hold it, against
the same hours before.  Sealed; public: counts only."""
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
SINCE = datetime(2026, 12, 25, 22, 8, tzinfo=timezone.utc)
WORDS = '?"HTTP Error 401" ?"HTTP Error 403" ?"401 Unauthorized" ?"no service secret" ?"sign in" ?"private artifact"'


def main():
    import boto3
    from botocore.config import Config
    import service_secret as s
    from ops_report import report
    import sealed_report
    cfg = Config(retries={"max_attempts": 10, "mode": "adaptive"}, max_pool_connections=20)
    logs, cw = (boto3.client(n, region_name=s.REGION, config=cfg) for n in ("logs", "cloudwatch"))
    now, out = datetime.now(timezone.utc), {}
    with report("ops_17257_engines_after_the_change") as r:
        r.heading("ops 17257 - the engines since the change")
        names, _ = s.holders(s.clients())

        def sums(a, b):
            got = {}
            for i in range(0, len(names), 240):
                q = [{"Id": "%s%d" % (m[0].lower(), i + j), "MetricStat": {"Metric": {"Namespace": "AWS/Lambda", "MetricName": m, "Dimensions": [{"Name": "FunctionName", "Value": n}]}, "Period": 3600, "Stat": "Sum"}} for j, n in enumerate(names[i:i + 240]) for m in ("Invocations", "Errors")]
                for part in range(0, len(q), 480):
                    for x in cw.get_metric_data(MetricDataQueries=q[part:part + 480], StartTime=a, EndTime=b)["MetricDataResults"]:
                        got[(names[int(x["Id"][1:])], "Invocations" if x["Id"][0] == "i" else "Errors")] = sum(x["Values"])
            return got

        def words(n, a, b):
            try:
                return n, [e["message"].strip()[:260] for e in logs.filter_log_events(logGroupName="/aws/lambda/" + n, startTime=int(a.timestamp() * 1000), endTime=int(b.timestamp() * 1000), filterPattern=WORDS, limit=20)["events"]]
            except Exception as e:  # noqa: BLE001
                return n, [] if type(e).__name__ == "ResourceNotFoundException" else ["(%s)" % type(e).__name__]
        span = now - SINCE
        after, before = sums(SINCE, now), sums(SINCE - span - timedelta(hours=1), SINCE - timedelta(hours=1))
        ran = [n for n in names if after.get((n, "Invocations"))]
        with ThreadPoolExecutor(10) as ex:
            said = {n: m for n, m in ex.map(lambda n: words(n, SINCE, now), ran) if m}
        out.update(since=str(SINCE), now=str(now), ran={n: [after[(n, "Invocations")], after.get((n, "Errors"), 0)] for n in ran}, refusals=said,
                   before={n: [before[(n, "Invocations")], before.get((n, "Errors"), 0)] for n in names if before.get((n, "Invocations"))})
        r.log("since the change: %d engines ran, %d runs, %d errors; as long before it: %d runs, %d errors; engines whose log speaks of a refusal: %d" % (
            len(ran), sum(v[0] for v in out["ran"].values()), sum(v[1] for v in out["ran"].values()), sum(v[0] for v in out["before"].values()), sum(v[1] for v in out["before"].values()), len(said)))
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(out, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        return 0


if __name__ == "__main__":
    raise SystemExit(main())

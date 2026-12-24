"""ops 17216 (Khalid 2026-12-24 13:54 UTC) - read only: every engine moved to the cheaper processor since the move (runs, errors, time against its own
last three days), the symbol directory's loads and callers, the research track record's date, the governor's last round.  Numbers are sealed."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
sys.path.insert(0, str(Path(__file__).resolve().parent))
import ops_17211_cheaper_processors as wave  # noqa: E402

LIVE = "justhodl-dashboard-live"
MORE = ["justhodl-symdir", "justhodl-polygon-bank", "justhodl-eia-bank", "justhodl-finra-full", "justhodl-research-backtest"]


def main():
    import boto3
    from ops_report import report
    import sealed_report
    lam, cw, s3, logs = (boto3.client(x, region_name="us-east-1") for x in ("lambda", "cloudwatch", "s3", "logs"))
    now = datetime.now(timezone.utc)
    moved = datetime(2026, 12, 24, 15, 10, tzinfo=timezone.utc)
    with report("ops_17216_after_the_move") as r:
        r.heading("ops 17216 - after the move (read only)")
        names = wave.WAVE + MORE
        arch = {f["FunctionName"]: f["Architectures"][0] for p in lam.get_paginator("list_functions").paginate() for f in p["Functions"]}
        res = {"arch": {n: arch.get(n) for n in names}, "since": {}, "before": {}}

        def read(a, b, period):
            q = [{"Id": "%s%d" % (k, i), "MetricStat": {"Metric": {"Namespace": "AWS/Lambda", "MetricName": m, "Dimensions": [{"Name": "FunctionName", "Value": n}]}, "Period": period, "Stat": "Sum"}}
                 for i, n in enumerate(names) for k, m in (("n", "Invocations"), ("e", "Errors"), ("d", "Duration"))]
            out = {n: {"n": 0.0, "e": 0.0, "d": 0.0} for n in names}
            for i in range(0, len(q), 480):
                for p in cw.get_paginator("get_metric_data").paginate(MetricDataQueries=q[i:i + 480], StartTime=a, EndTime=b):
                    for x in p["MetricDataResults"]:
                        out[names[int(x["Id"][1:])]][x["Id"][0]] += sum(x["Values"])
            return {k: [v["n"], v["e"], round(v["d"] / v["n"] / 1000, 2)] for k, v in out.items() if v["n"]}
        res["since"] = read(moved, now, 60)
        res["before"] = read(moved - timedelta(days=3), moved - timedelta(minutes=20), 3600)
        r.log("on the cheaper processor: %d of %d" % (sum(1 for n in names if arch.get(n) == "arm64"), len(names)))
        r.log("ran since: %d engines, %d runs, %d errors" % (len(res["since"]), sum(v[0] for v in res["since"].values()), sum(v[1] for v in res["since"].values())))

        def ask(text, a):
            q = logs.start_query(logGroupName="/aws/lambda/justhodl-symdir", startTime=int(a.timestamp()), endTime=int(now.timestamp()), queryString=text)["queryId"]
            for _ in range(40):
                x = logs.get_query_results(queryId=q)
                if x["status"] in ("Complete", "Failed"):
                    break
                time.sleep(1)
            return [{f["field"]: f["value"] for f in y} for y in x["results"]]
        put = datetime(2026, 12, 24, 15, 7, 45, tzinfo=timezone.utc)
        res["loads"] = ask('filter @type="REPORT" | fields @duration/1000 as s | stats count() as n, avg(s) as a, pct(s,50) as p50, max(@maxMemoryUsed)/1000000 as mb by s>=8 and s<60 as load', put)
        res["asked"] = ask('filter @message like /\\[asked\\]/ | parse @message "[asked] * ms=* ids=* by=*" as p, ms, ids, who | stats count() as n, avg(ms) as a, sum(ms) as s by p, who | sort s desc | limit 40', put)
        h = s3.get_object(Bucket=LIVE, Key="analytics/backtest_results.json")
        doc = json.loads(h["Body"].read())
        res["backtest"] = {"at": h["LastModified"], **{k: v for k, v in doc.items() if not isinstance(v, (list, dict))}, "caveats": doc.get("caveats")}
        r.log("research track record published: %s" % str(h["LastModified"])[:16])
        st = json.loads(s3.get_object(Bucket="justhodl-ops-private-857687956942", Key="spend-governor/state.json")["Body"].read())
        res["governor"] = {k: st.get(k) for k in ("updated_at", "stage", "last", "s3_live", "version")}
        r.log("governor's last round %s, stage %s" % (str(st.get("updated_at"))[:16], st.get("stage")))
        r.lines.append("<!-- SEALED")
        r.lines.append(sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(res, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()))
        r.lines.append("SEALED-END -->")
        r.ok("read")


if __name__ == "__main__":
    main()

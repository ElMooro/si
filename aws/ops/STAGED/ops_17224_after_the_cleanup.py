"""ops 17224 (Khalid 2026-12-24 16:00 UTC, "Do all three") - read only: does everything still work after the old access was taken away (ops 17222, 17223)?
Every engine's runs and errors since, against the same clock time of the last three days; access refusals in the logs of engines that failed; the governor
and the hourly guard; the storage rules in place; the month's bill so far.  Names and figures are sealed."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
START = datetime(2026, 12, 24, 16, 27, 50, tzinfo=timezone.utc)
LAST = datetime(2026, 12, 24, 16, 35, 0, tzinfo=timezone.utc)
LIVE, PRIVATE = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"


def main():
    import boto3
    from ops_report import report
    import sealed_report
    lam, cw, s3, logs = (boto3.client(x, region_name="us-east-1") for x in ("lambda", "cloudwatch", "s3", "logs"))
    now = datetime.now(timezone.utc)
    with report("ops_17224_after_the_cleanup") as r:
        r.heading("ops 17224 - after the cleanup (read only)")
        names = [f["FunctionName"] for p in lam.get_paginator("list_functions").paginate() for f in p["Functions"]]

        def read(a, b):
            q = [{"Id": "%s%d" % (k, i), "MetricStat": {"Metric": {"Namespace": "AWS/Lambda", "MetricName": m, "Dimensions": [{"Name": "FunctionName", "Value": n}]}, "Period": 60, "Stat": "Sum"}}
                 for i, n in enumerate(names) for k, m in (("n", "Invocations"), ("e", "Errors"))]
            out = {}
            for i in range(0, len(q), 480):
                for p in cw.get_paginator("get_metric_data").paginate(MetricDataQueries=q[i:i + 480], StartTime=a, EndTime=b):
                    for x in p["MetricDataResults"]:
                        if x["Values"]:
                            out.setdefault(names[int(x["Id"][1:])], {"n": 0, "e": 0})[x["Id"][0]] += sum(x["Values"])
            return {k: [v["n"], v["e"]] for k, v in out.items() if v["n"] or v["e"]}
        res = {"since": read(START, now), "after_last": read(LAST, now)}
        days = [read(START - timedelta(days=d), now - timedelta(days=d)) for d in (1, 2, 3)]
        tot = lambda x: (len(x), int(sum(v[0] for v in x.values())), int(sum(v[1] for v in x.values())))
        res["bad"] = {k: v for k, v in res["since"].items() if v[1]}
        res["days"] = [tot(d) for d in days]
        res["silent"] = sorted(k for k in days[0] if k in days[1] and k in days[2] and k not in res["since"])
        r.log("since the first step: %d engines, %d runs, %d errors; same minutes of the last three days: %s" % (tot(res["since"]) + (res["days"],)))
        r.log("since the last step: %d engines, %d runs, %d errors; ran on all three days and not today: %d" % (tot(res["after_last"]) + (len(res["silent"]),)))
        res["refused"] = {}
        for n in sorted(res["since"]):
            try:
                ev = logs.filter_log_events(logGroupName="/aws/lambda/" + n, startTime=int(START.timestamp() * 1000), filterPattern="?AccessDenied ?\"not authorized to perform\" ?\"explicit deny\"", limit=5)["events"]
            except Exception as e:  # noqa: BLE001
                ev = [] if "NotFound" in type(e).__name__ else [{"message": "unread " + type(e).__name__}]
            if ev:
                res["refused"][n] = [x["message"][:400] for x in ev]
        r.log("engines with an access refusal in their log since: %d" % len(res["refused"]))

        def doc(b, k):
            h = s3.get_object(Bucket=b, Key=k)
            return json.loads(h["Body"].read()), h["LastModified"].isoformat()
        for label, k in (("governor", "spend-governor/state.json"), ("backstop", "spend-governor/backstop.json"), ("flow", "spend-governor/backstop-flow.json")):
            for b in (PRIVATE, LIVE):
                try:
                    d, at = doc(b, k)
                    res[label] = {"at": at, "bucket": b, "doc": json.loads(json.dumps(d, default=str)[:60000]) if len(json.dumps(d, default=str)) < 60000 else {q: d[q] for q in list(d)[:12] if len(json.dumps(d[q], default=str)) < 4000}}
                    break
                except Exception as e:  # noqa: BLE001
                    res.setdefault("unread", []).append([label, b, type(e).__name__])
            r.log("%s last written: %s" % (label, res.get(label, {}).get("at")))
        rules = s3.get_bucket_lifecycle_configuration(Bucket=LIVE)["Rules"]
        res["rules"] = [[x.get("ID"), x["Status"]] for x in rules]
        r.log("storage rules in place: %d" % len(rules))
        try:
            res["bill"] = cw.get_metric_statistics(Namespace="AWS/Billing", MetricName="EstimatedCharges", Dimensions=[{"Name": "Currency", "Value": "USD"}], StartTime=now - timedelta(days=1), EndTime=now, Period=21600, Statistics=["Maximum"])["Datapoints"]
        except Exception as e:  # noqa: BLE001
            res["bill"] = str(e)[:200]
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(res, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        r.ok("read only")


if __name__ == "__main__":
    raise SystemExit(main())

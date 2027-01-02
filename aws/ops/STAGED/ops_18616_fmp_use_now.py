"""ops 18616 - READ-ONLY: FMP says the plan's data is used up (Jan 1 01:31 UTC). What it answers now, what our two banks received day by day, how often every engine that holds its key ran,
what each engine's own bank-first line says (answered from the bank / asked live), and who was refused since Dec 31 22:00 UTC. One small question to FMP. Sealed."""
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import concurrent.futures as cf
import gzip
import json
import re
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
LIVE = "justhodl-dashboard-live"


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import sealed_report
    C = lambda n: boto3.client(n, region_name="us-east-1", config=Config(retries={"max_attempts": 12, "mode": "adaptive"}, max_pool_connections=40))
    s3, lam, cw, logs, ssm = (C(x) for x in ("s3", "lambda", "cloudwatch", "logs", "ssm"))
    now, OUT = datetime.now(timezone.utc), {}
    with report("ops_18616_fmp_use_now") as r:
        r.heading("ops 18616 - FMP's data plan (read only)")
        key = ssm.get_parameter(Name="/justhodl/fmp/api-key", WithDecryption=True)["Parameter"]["Value"]
        try:
            q = urllib.request.Request("https://financialmodelingprep.com/stable/quote-short?symbol=AAPL&apikey=" + key, headers={"User-Agent": "JustHodl/1.0", "Accept-Encoding": "gzip"})
            with urllib.request.urlopen(q, timeout=30) as x:
                OUT["answer"] = [x.status, len(x.read()), dict(x.headers)]
        except urllib.error.HTTPError as e:
            OUT["answer"] = [e.code, e.read(300).decode("utf-8", "replace").replace(key, "KEY"), dict(e.headers)]
        r.log("FMP answers %s %s" % (OUT["answer"][0], str(OUT["answer"][1])[:120]))

        def states(k):
            vs = [v for p in s3.get_paginator("list_object_versions").paginate(Bucket=LIVE, Prefix=k) for v in p.get("Versions", []) if v["Key"] == k]

            def one(v):
                d = json.loads(s3.get_object(Bucket=LIVE, Key=k, VersionId=v["VersionId"])["Body"].read())
                x = d.get("last_run") or {}
                return x.get("finished_at") or x.get("started_at"), x.get("bytes_received"), x.get("calls"), x.get("seconds"), json.dumps(x.get("http"))[:200], d.get("bandwidth_note"), d.get("bandwidth_hold_until")
            with cf.ThreadPoolExecutor(16) as ex:
                rows = sorted({y for y in ex.map(one, vs) if y[0]}, key=str)
            d = json.loads(s3.get_object(Bucket=LIVE, Key=k)["Body"].read())
            return {"runs": rows, "keys": sorted(d)[:60], "last_run": json.dumps(d.get("last_run"), default=str)[:6000]}
        for n, k in (("walker", "data/warm/fmp/_state/state.json"), ("bank", "data/warm/fmp-bank/_state/state.json")):
            try:
                OUT[n] = states(k)
            except Exception as e:  # noqa: BLE001
                OUT[n] = str(e)[:200]
        fns = [f for p in lam.get_paginator("list_functions").paginate() for f in p["Functions"]]
        src = {p.name for p in (ROOT / "aws/lambdas").iterdir() if p.is_dir() and any("financialmodelingprep" in q.read_text("utf-8", "replace") or "fmp_" in q.read_text("utf-8", "replace") for q in p.glob("source/**/*.py"))}
        names = sorted({f["FunctionName"] for f in fns if any(re.match("FMP", k) for k in (f.get("Environment", {}).get("Variables") or {})) or "fmp" in f["FunctionName"] or f["FunctionName"] in src})
        OUT["engines"] = len(names)
        qs = [{"Id": "n%d" % i, "MetricStat": {"Metric": {"Namespace": "AWS/Lambda", "MetricName": "Invocations", "Dimensions": [{"Name": "FunctionName", "Value": n}]}, "Period": 86400, "Stat": "Sum"}} for i, n in enumerate(names)]
        inv = defaultdict(dict)
        for i in range(0, len(qs), 480):
            for p in cw.get_paginator("get_metric_data").paginate(MetricDataQueries=qs[i:i + 480], StartTime=datetime(2026, 11, 30, tzinfo=timezone.utc), EndTime=now):
                for x in p["MetricDataResults"]:
                    for t, v in zip(x["Timestamps"], x["Values"]):
                        inv[names[int(x["Id"][1:])]][str(t)[5:10]] = v
        OUT["inv"] = inv

        def find(n, pat, since, top=400):
            try:
                ev = [e for pg in logs.get_paginator("filter_log_events").paginate(logGroupName="/aws/lambda/" + n, startTime=int(since.timestamp() * 1000), filterPattern=pat, PaginationConfig={"MaxItems": top}) for e in pg["events"]]
                return [(datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%d %H:%M"), e["logStreamName"][-8:], e["message"].strip()[:420].replace(key, "KEY")) for e in ev]
            except Exception as e:  # noqa: BLE001
                return [type(e).__name__] if "NotFound" not in type(e).__name__ else []
        busy = [n for n in names if sum(inv[n].get(d, 0) for d in ("12-30", "12-31", "01-01"))]
        with cf.ThreadPoolExecutor(8) as ex:
            OUT["shim"] = {n: v for n, v in zip(busy, ex.map(lambda n: find(n, '"[fmp-bankfirst]"', now - timedelta(hours=27)), busy)) if v}
            OUT["refused"] = {n: [len(v), v[:3], v[-1:]] for n, v in zip(busy, ex.map(lambda n: find(n, '?"Bandwidth Limit" ?"HTTP Error 429" ?"HTTP 429" ?"Too Many Requests" ?http_429 ?"429 Client"', datetime(2026, 12, 31, 20, tzinfo=timezone.utc)), busy)) if v}
        r.log("engines that can ask FMP: %d, ran lately: %d, with a bank-first line: %d, refused: %d" % (len(names), len(busy), len(OUT["shim"]), len(OUT["refused"])))
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(OUT, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        r.ok("read")


if __name__ == "__main__":
    raise SystemExit(main())

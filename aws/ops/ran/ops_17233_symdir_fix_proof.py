"""ops 17233 - proof of the 2026-12-25 repair, READ-ONLY and with the symbol engine still stopped: (1) the new ECB reader on the real stored files, on this
runner: same numbers as the engine's own reader where that one fits in memory, seconds and memory of both; (2) the engine carries the new code and is still
held at 0; (3) requests per five minutes at the data proxy and how many of them the bucket saw, before and after the rented networks were refused."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import io
import json
import os
import resource
import sys
import time
import urllib.error
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared", "aws/lambdas/justhodl-symdir/source"):
    sys.path.insert(0, str(ROOT / p))
LIVE, FN = "justhodl-dashboard-live", "justhodl-symdir"


def main():
    import boto3
    from ops_report import report
    import slow_guard as sg
    s3, lam, cw = (boto3.client(x, region_name="us-east-1") for x in ("s3", "lambda", "cloudwatch"))
    with report("ops_17233_symdir_fix_proof") as r:
        r.heading("ops 17233 - the repair of the symbol engine (read only, engine still stopped)")
        fn = lam.get_function(FunctionName=FN)
        with urllib.request.urlopen(fn["Code"]["Location"], timeout=120) as h:
            z = zipfile.ZipFile(io.BytesIO(h.read()))
        live = {n: z.read(n).decode() for n in ("lists_door.py", "slow_guard.py") if n in z.namelist()}
        same = {n: live.get(n) == (ROOT / "aws/lambdas/justhodl-symdir/source" / n).read_text() for n in ("lists_door.py", "slow_guard.py")}
        r.log("engine code live: %s, changed %s; held at %s" % (same, fn["Configuration"]["LastModified"][:16], (fn.get("Concurrency") or {}).get("ReservedConcurrentExecutions")))
        sizes = {o["Key"]: o["Size"] for p in s3.get_paginator("list_objects_v2").paginate(Bucket=LIVE, Prefix="data/warm/ecb/data/") for o in p.get("Contents", []) if o["Key"].endswith(".dat.gz")}

        def files(flow):
            return sorted(k for k in sizes if k.rsplit("/", 1)[-1].split("__")[0].split(".")[0] == flow)
        for flow in ("GST", "EXR", "HICP", "PAY"):
            fs = files(flow)
            if not fs:
                r.log("%s: no stored files" % flow)
                continue
            big = max(fs, key=sizes.get)
            with gzip.GzipFile(fileobj=io.BufferedReader(sg._Raw(s3.get_object(Bucket=LIVE, Key=big)["Body"]), 1 << 20)) as g:
                head = g.readline().decode().rstrip().split(",")
                want = None
                for i, line in enumerate(g):
                    want = line.decode("utf-8", "replace").split(",")[head.index("KEY")]
                    if i > 60000:
                        break
            t0, obs, stopped = time.time(), [], ""
            for f in fs:
                try:
                    with gzip.GzipFile(fileobj=io.BufferedReader(sg._Raw(s3.get_object(Bucket=LIVE, Key=f)["Body"]), 1 << 20)) as g:
                        obs += sg.rows_of(iter(g.readline, b""), want, t0 + sg.ECB_FILES_S)[0]
                except TimeoutError as e:
                    stopped = str(e)
                    break
            took, mb = time.time() - t0, resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024
            line = "%s: %d files, %.0f MB packed: %d readings in %.1f s, memory peak %d MB %s" % (flow, len(fs), sum(sizes[f] for f in fs) / 1e6, len(obs), took, mb, stopped)
            if sum(sizes[f] for f in fs) < 60e6 and not stopped:
                import csv
                old = []
                for f in fs:
                    rd = csv.reader(io.StringIO(gzip.decompress(s3.get_object(Bucket=LIVE, Key=f)["Body"].read()).decode("utf-8", "replace")))
                    ix = {h: i for i, h in enumerate(next(rd))}
                    old += [(p[ix["TIME_PERIOD"]], p[ix["OBS_VALUE"]]) for p in rd if len(p) > ix["OBS_VALUE"] and p[ix["KEY"]] == want]
                line += "; equal to the whole-file reading: %s (%d)" % (old == obs, len(old))
            r.log(line)
        now = datetime.now(timezone.utc)
        t = 'datetime_geq:"%s",datetime_leq:"%s"' % ((now - timedelta(minutes=75)).strftime("%Y-%m-%dT%H:%M:%SZ"), now.strftime("%Y-%m-%dT%H:%M:%SZ"))
        q = 'query{viewer{accounts(filter:{accountTag:"%s"}){workersInvocationsAdaptive(limit:500,orderBy:[datetimeFiveMinutes_ASC],filter:{scriptName:"justhodl-data-proxy",%s}){sum{requests subrequests} dimensions{datetimeFiveMinutes}}}}}' % (os.environ["CLOUDFLARE_ACCOUNT_ID"], t)
        req = urllib.request.Request("https://api.cloudflare.com/client/v4/graphql", data=json.dumps({"query": q}).encode(), headers={"Authorization": "Bearer " + os.environ["CLOUDFLARE_API_TOKEN"], "Content-Type": "application/json", "User-Agent": "justhodl-ops"})
        with urllib.request.urlopen(req, timeout=40) as h:
            g = json.loads(h.read())["data"]["viewer"]["accounts"][0]["workersInvocationsAdaptive"]
        five = {}
        for x in g:
            a = five.setdefault(x["dimensions"]["datetimeFiveMinutes"][11:16], [0, 0])
            a[0] += x["sum"]["requests"]
            a[1] += x["sum"]["subrequests"]
        for k, v in sorted(five.items()):
            r.log("data proxy %s: %d requests, %d reads behind it" % (k, *v))
        import jh_pass
        base = "https://justhodl-data-proxy.raafouis.workers.dev"
        for what, path in (("economic series", "/series?id=fred:DGS10&nocache=1"), ("symbol search", "/symsearch?q=nvidia&limit=5&nocache=1"), ("watchlist quote", "/quote?ids=fred:DGS2,TVC:DXY&nocache=1"),
                           ("stock chart, warehouse", "/ohlc?ticker=NVDA&span=day&mult=1"), ("stock chart, second source", "/yf-ohlc?symbol=NVDA&range=1y&interval=1d"), ("live stock prices", "/quotes?tickers=NVDA,SPY"), ("a data file", "/data/risk-gate.json")):
            t0 = time.time()
            try:
                h = {"User-Agent": "JustHodl-ops", **(jh_pass.headers(base + path) or {})}
                with urllib.request.urlopen(urllib.request.Request(base + path, headers=h), timeout=60) as a:
                    b, code = a.read(), a.status
            except urllib.error.HTTPError as e:
                b, code = e.read(), e.code
            except Exception as e:  # noqa: BLE001
                b, code = type(e).__name__.encode(), 0
            r.log("%s: answer %s, %d bytes, %.1f s, starts %s" % (what, code, len(b), time.time() - t0, b[:90].decode("utf-8", "replace").replace("\n", " ")))
        d = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName="Throttles", Dimensions=[{"Name": "FunctionName", "Value": FN}], StartTime=now - timedelta(minutes=75), EndTime=now, Period=900, Statistics=["Sum"])["Datapoints"]
        r.log("asks the stopped engine turned away per 15 min: %s" % [(str(x["Timestamp"])[11:16], int(x["Sum"])) for x in sorted(d, key=lambda x: x["Timestamp"])])
        r.ok("read only")


if __name__ == "__main__":
    raise SystemExit(main())

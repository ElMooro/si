"""ops 17251 - READ-ONLY: what the symbol engine costs since it is back on (2026-12-25 20:11:28 UTC): its own run records, who asked, refusals at its limits, the longest
lookup, the spending guard's last looks.  Sealed; public: totals only."""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import json
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
FN, SINCE = "justhodl-symdir", datetime(2026, 12, 25, 20, 11, 28, tzinfo=timezone.utc)
GB_S = 6.0 * 0.0000133334


def main():
    import boto3
    import jh_pass
    from ops_report import report
    import sealed_report
    logs, cw, s3, lam = (boto3.client(n, region_name="us-east-1") for n in ("logs", "cloudwatch", "s3", "lambda"))
    now, out = datetime.now(timezone.utc), {}

    def ask(q):
        i = logs.start_query(logGroupName="/aws/lambda/" + FN, startTime=int(SINCE.timestamp()), endTime=int(now.timestamp()), queryString=q, limit=300)["queryId"]
        while True:
            r = logs.get_query_results(queryId=i)
            if r["status"] not in ("Running", "Scheduled"):
                return [{c["field"]: c["value"] for c in x if c["field"] != "@ptr"} for x in r["results"]]
            time.sleep(2)

    def metric(name, stat):
        d = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=name, Dimensions=[{"Name": "FunctionName", "Value": FN}], StartTime=SINCE, EndTime=now, Period=300, Statistics=[stat])["Datapoints"]
        return sorted((x["Timestamp"].isoformat()[11:16], x[stat]) for x in d)
    with report("ops_17251_symdir_cost_watch") as r:
        r.heading("ops 17251 - the symbol engine since it is back on")
        S = 'filter @type = "REPORT" | stats count(*) as n, sum(@billedDuration) as billed, max(@duration) as longest, max(@maxMemoryUsed)/1000000 as mb'
        out["all"], out["five"], out["short"] = ask(S), ask(S + " by bin(10m) as t | sort t asc"), ask('filter @type = "REPORT" and @duration < 15 | stats count(*) as n, sum(@billedDuration) as billed')
        out["routes"] = ask('filter @message like "[asked]" | parse @message "[asked] * ms=* ids=* by=*" as route, ms, ids, who | stats count(*) as n, sum(ms) as total, max(ms) as longest by route, who | sort total desc')
        out["slowest"] = ask('filter @message like "[asked]" | parse @message "[asked] * ms=* ids=* by=*" as route, ms, ids, who | sort ms desc | display @timestamp, route, ms, ids, who | limit 25')
        out["errors"] = ask('filter @message like /(?i)(task timed out|took longer than|Runtime.ExitError|Traceback|MemoryError)/ | display @timestamp, @message | limit 25')
        out["metrics"] = {k: metric(k, s) for k, s in (("Invocations", "Sum"), ("Throttles", "Sum"), ("Errors", "Sum"), ("ConcurrentExecutions", "Maximum"))}
        n, ms = (float((out["all"] or [{}])[0].get(k) or 0) for k in ("n", "billed"))
        hours, usd = (now - SINCE).total_seconds() / 3600, ms / 1000 * GB_S + n * 2e-7
        st = json.loads(s3.get_object(Bucket="justhodl-ops-private-857687956942", Key="spend-governor/state.json")["Body"].read())
        out["guard"] = {"version": st.get("version"), "at": st.get("updated_at"), "last": st.get("last"), "anomaly": st.get("anomaly") or st.get("anomalies"), "held": [[e["id"], e["stage"]] for e in st["ledger"].values()],
                        "month": ((st.get("meter") or {}).get("mtd") or {}).get(FN)}
        gc = lam.get_function_configuration(FunctionName="justhodl-spend-governor")
        out["governor"] = [gc["LastModified"], gc["Description"], gc["Environment"]["Variables"].get("BUDGET_NAME")]
        out["copies"] = lam.get_function_concurrency(FunctionName=FN).get("ReservedConcurrentExecutions")
        u = "https://justhodl-data-proxy.raafouis.workers.dev/browse?ds=ecb:EXR&limit=20&nocache=1"
        with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "justhodl-ops/17251", **jh_pass.headers(u)}), timeout=90) as h:
            d = json.loads(h.read())
        shut = []
        for path in ("/ohlc?ticker=SPY&span=day&mult=1", "/yf-ohlc?symbol=SPY&range=1y&interval=1d", "/quotes?tickers=SPY", "/series?id=fred:DGS10", "/symsearch?q=spy", "/quote?ids=AMEX:SPY"):
            for base in ("https://justhodl-data-proxy.raafouis.workers.dev", "https://api.justhodl.ai"):
                try:
                    with jh_pass.plain_open(urllib.request.build_opener(), urllib.request.Request(base + path, headers={"User-Agent": "Mozilla/5.0"}), timeout=40) as h:
                        shut.append(h.status)
                except urllib.error.HTTPError as e:
                    shut.append(e.code)
        out["strangers"] = shut
        (r.ok if all(x in (401, 403) for x in shut) else r.fail)("strangers at the roads that lead to it: %d of %d refused" % (sum(x in (401, 403) for x in shut), len(shut)))
        r.log("list of a dataset's series: %d rows" % len(d.get("rows") or []))
        r.log("since 20:11 UTC, %.2f h: %d runs, $%.3f, that is $%.2f a day; longest run %.0f s, memory up to %s MB" % (hours, n, usd, usd / hours * 24, float((out["all"] or [{}])[0].get("longest") or 0) / 1000, (out["all"] or [{}])[0].get("mb", "")[:6]))
        r.log("throttled %d, errors %d, at most %s copies of %s" % (sum(v for _, v in out["metrics"]["Throttles"]), sum(v for _, v in out["metrics"]["Errors"]), max([v for _, v in out["metrics"]["ConcurrentExecutions"]] or [0]), out["copies"]))
        r.log("the guard: stage %s, last look %s, this engine held: %s" % (st.get("stage"), str(st.get("updated_at"))[:16], any(e["id"] == FN for e in st["ledger"].values())))
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(out, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]


if __name__ == "__main__":
    main()

"""ops 18627 - READ-ONLY: the symbol engine's hold of 2027-01-01 16:07 UTC. Who asked (the engine's own lines and the data proxy's request log, by network and program, no address
kept), what fails now, the guard's record of normal days and its older copies. Nothing is changed. Sealed."""
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import gzip
import hashlib
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared", "scripts"):
    sys.path.insert(0, str(ROOT / p))
FN, PRIV = "justhodl-symdir", "justhodl-ops-private-857687956942"
NOW = datetime.now(timezone.utc)
D = lambda h, m=0: datetime(2027, 1, 1, h, m, tzinfo=timezone.utc)  # noqa: E731


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import sealed_report
    import stranger_watch as W
    c = lambda n: boto3.client(n, region_name="us-east-1", config=Config(retries={"max_attempts": 8}))  # noqa: E731
    s3, lam, cw, logs, OUT = c("s3"), c("lambda"), c("cloudwatch"), c("logs"), {}

    def meters():
        out = {}
        for m in ("Invocations", "Throttles", "Errors", "Duration"):
            pts = {}
            for x in cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=m, Dimensions=[{"Name": "FunctionName", "Value": FN}], StartTime=NOW - timedelta(days=4), EndTime=NOW, Period=3600, Statistics=["Sum"])["Datapoints"]:
                pts[x["Timestamp"].strftime("%d %H")] = round(x["Sum"])
            out[m] = dict(sorted(pts.items()))
        return out

    def doors():
        out = {}
        for fn in (FN, "justhodl-edgar-insiders"):
            for m in ("UrlRequestCount", "Url4xxCount", "Url5xxCount", "Invocations", "Throttles"):
                pts = {}
                for x in cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=m, Dimensions=[{"Name": "FunctionName", "Value": fn}], StartTime=D(0), EndTime=NOW, Period=900, Statistics=["Sum"])["Datapoints"]:
                    pts[x["Timestamp"].strftime("%H:%M")] = round(x["Sum"])
                out[fn + " " + m] = dict(sorted(pts.items()))
        return out

    def runs():
        i = logs.start_query(logGroupName="/aws/lambda/" + FN, startTime=int(D(13).timestamp()), endTime=int(NOW.timestamp()), limit=10000, queryString=(
            r"filter @type = 'REPORT' | stats count() as n, sum(@billedDuration)/1000 as s, sum(@billedDuration < 30) as tiny by bin(10m) as h"))["queryId"]
        for _ in range(100):
            r = logs.get_query_results(queryId=i)
            if r["status"] in ("Complete", "Failed", "Cancelled", "Timeout"):
                break
            time.sleep(1)
        return [[x["value"].strip() for x in row] for row in r["results"]]

    def asked():
        i = logs.start_query(logGroupName="/aws/lambda/" + FN, startTime=int(D(13).timestamp()), endTime=int(NOW.timestamp()), limit=10000, queryString=(
            r"filter @message like /\[asked\]/ | parse @message /\[asked\] (?<path>\S+) ms=(?<ms>\d+) ids=(?<ids>\d+) by=(?<kind>.*)/ | stats count() as n, sum(ms)/1000 as s by bin(10m) as h, path, kind"))["queryId"]
        for _ in range(100):
            r = logs.get_query_results(queryId=i)
            if r["status"] in ("Complete", "Failed", "Cancelled", "Timeout"):
                break
            time.sleep(1)
        return [[x["value"].strip() for x in row] for row in r["results"]]

    def callers():
        nets, marks = W.networks(), W.devices()
        ua = W.H + "user-agent"
        out = {}

        def one(a):
            kind, rules, groups, since, until = a
            return kind, since, W.count("justhodl-data-proxy", groups, rules, since, until)
        jobs = []
        t = D(14)
        while t < min(NOW, D(18)):
            u = t + timedelta(minutes=30)
            for kind, rules in (("app key", [W.having("x-jh-app")]), ("pass", [W.having("x-jh-pass")]), ("handed on", [W.having("x-jh-door")]), ("cookie only", [W.having("cookie"), *W.without("x-jh-app", "x-jh-pass", "x-jh-door")]),
                                ("nothing", W.without(*W.CARRIED))):
                jobs.append((kind, rules, [W.STATUS, W.PATHKEY, ua, W.IP] + ([W.H + "x-jh-app"] if kind == "app key" else []), t, u))
            t = u
        with ThreadPoolExecutor(4) as ex:
            for kind, since, rows in ex.map(one, jobs):
                k = Counter()
                for r in rows:
                    n, st, path, agent, ip = r[:5]
                    known = "his app" if len(r) > 5 and W.mark(str(r[5])) in marks else ""
                    k[" | ".join([str(st), "/" + "/".join(str(path).split("/")[1:3])[:40], str(agent)[:110], known or nets.of(ip) or "elsewhere " + hashlib.sha256(("x" + W.around(ip)).encode()).hexdigest()[:6]])] += n
                out.setdefault(since.strftime("%H:%M"), {})[kind] = k.most_common(60)
        return out

    def guard():
        r = lam.invoke(FunctionName="justhodl-spend-governor", Payload=b'{"action":"status"}')
        st = json.loads(r["Payload"].read())
        state = json.loads(s3.get_object(Bucket=PRIV, Key=KEY)["Body"].read())
        vs = [x for p in s3.get_paginator("list_object_versions").paginate(Bucket=PRIV, Prefix=KEY) for x in p.get("Versions", []) if x["Key"] == KEY]
        old = next((v for v in sorted(vs, key=lambda v: v["LastModified"], reverse=True) if v["LastModified"] < datetime(2027, 1, 1, tzinfo=timezone.utc)), None)
        o = json.loads(s3.get_object(Bucket=PRIV, Key=KEY, VersionId=old["VersionId"])["Body"].read()) if old else {}
        dd = lambda s: {d: [len(f), round(sum(v[1] for v in f.values()), 3), (f.get(FN) or []), (f.get("justhodl-edgar-insiders") or [])] for d, f in sorted(((s.get("meter") or {}).get("daily") or {}).items())}  # noqa: E731
        return {"version": st.get("version"), "stage": st.get("stage"), "held": st.get("anomaly_held"), "capped": st.get("capped"), "anomalies": state.get("anomalies"), "ledger_symdir": state["ledger"].get("lambda:" + FN),
                "ledger_stages": Counter(e.get("stage") for e in state["ledger"].values()), "days_now": dd(state), "versions": len(vs), "old": old and [old["VersionId"], str(old["LastModified"])], "days_old": dd(o), "mtd_symdir": state["meter"]["mtd"].get(FN)}

    def events():
        out = []
        for day in ("20261231", "20270101"):
            for p in s3.get_paginator("list_objects_v2").paginate(Bucket=PRIV, Prefix="spend-governor/events/" + day):
                for x in p.get("Contents", []):
                    k = x["Key"].split("/")[-1]
                    out.append([k, json.loads(s3.get_object(Bucket=PRIV, Key=x["Key"])["Body"].read()) if "anomaly" in k or "storm" in k or "fuse" in k else None])
        return out
    KEY = "spend-governor/state.json"
    with report("ops_18627_symdir_hold_who") as r:
        r.heading("ops 18627 - the symbol engine's hold (read only)")
        jobs = {"meters": meters, "asked": asked, "doors": doors, "runs": runs, "callers": callers, "guard": guard, "events": events, "reserved": lambda: lam.get_function_concurrency(FunctionName=FN).get("ReservedConcurrentExecutions")}

        def do(k):
            try:
                OUT[k] = jobs[k]()
            except (Exception, SystemExit) as e:  # noqa: BLE001
                OUT[k] = "%s: %s" % (type(e).__name__, str(e)[:300])
        with ThreadPoolExecutor(8) as ex:
            list(ex.map(do, jobs))
        for k, v in OUT.items():
            r.log("%s: %s" % (k, v[:200] if isinstance(v, str) else "read"))
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(OUT, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        r.ok("read only")


if __name__ == "__main__":
    raise SystemExit(main())

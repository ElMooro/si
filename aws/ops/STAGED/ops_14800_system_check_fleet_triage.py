"""ops 14800 - read-only fleet triage for the whole-system check (Dec 22): every function's runs, errors, throttles and
longest run over four days, every enabled schedule that did not run, the last error lines of each failing engine, and the
last run's own complaint lines for engines that run clean but whose declared documents are old. Nothing is invoked,
written or changed."""
from pathlib import Path
import concurrent.futures as cf
import json
import re
import sys
import time
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
REGION = "us-east-1"
B = "justhodl-dashboard-live"
PRIVATE = re.compile(r"brain|journal|khalid|position-sizer|ticket|portfolio-snapshot|user|auth|stripe", re.I)
COMPLAINT = '?ERROR ?Error ?error ?Traceback ?"Task timed out" ?Exception ?FAILED ?failed ?refus ?"HTTP 4" ?"HTTP 5" ?stale'


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    cfg = Config(retries={"max_attempts": 10, "mode": "adaptive"}, max_pool_connections=24)
    lam = boto3.client("lambda", region_name=REGION, config=cfg)
    cw = boto3.client("cloudwatch", region_name=REGION, config=cfg)
    logs = boto3.client("logs", region_name=REGION, config=cfg)
    sch = boto3.client("scheduler", region_name=REGION, config=cfg)
    ev = boto3.client("events", region_name=REGION, config=cfg)
    s3 = boto3.client("s3", region_name=REGION, config=cfg)
    now = datetime.now(timezone.utc)
    start = now - timedelta(days=4)

    with report("ops_14800_system_check_fleet_triage") as r:
        r.heading("ops 14800 - fleet triage for the whole-system check")
        fns = {}
        for page in lam.get_paginator("list_functions").paginate():
            for f in page["Functions"]:
                fns[f["FunctionName"]] = (f.get("Timeout"), f.get("MemorySize"), f.get("LastModified", "")[:16])
        r.log("functions: %d" % len(fns))

        scheds = {}
        entries = []
        for page in sch.get_paginator("list_schedules").paginate():
            entries += page.get("Schedules", [])

        def one(s):
            fn = (s.get("Target") or {}).get("Arn", "").split(":function:")[-1].split(":")[0]
            d = sch.get_schedule(Name=s["Name"], GroupName=s.get("GroupName", "default"))
            return fn, d.get("State"), d.get("ScheduleExpression"), "S"
        with cf.ThreadPoolExecutor(8) as ex:
            for fn, st, expr, k in ex.map(one, [e for e in entries if ":function:" in (e.get("Target") or {}).get("Arn", "")]):
                scheds.setdefault(fn, []).append((st, expr, k))
        rules = []
        for page in ev.get_paginator("list_rules").paginate():
            rules += [x for x in page["Rules"] if x.get("ScheduleExpression")]

        def rt(x):
            try:
                return x, ev.list_targets_by_rule(Rule=x["Name"]).get("Targets", [])
            except Exception:  # noqa: BLE001
                return x, []
        with cf.ThreadPoolExecutor(6) as ex:
            for x, ts in ex.map(rt, rules):
                for t in ts:
                    if ":function:" in t["Arn"]:
                        scheds.setdefault(t["Arn"].split(":function:")[-1].split(":")[0], []).append((x["State"], x["ScheduleExpression"], "R"))
        try:
            fan = json.loads(s3.get_object(Bucket=B, Key="config/fanout-manifest.json")["Body"].read())
            for tick, members in (fan.get("ticks") or {}).items():
                for m in members:
                    n = m if isinstance(m, str) else (m.get("function") or m.get("fn") or m.get("name"))
                    if n:
                        scheds.setdefault(n, []).append(("ENABLED", "tick:" + str(tick), "F"))
        except Exception as exc:  # noqa: BLE001
            r.warn("fanout manifest: %s" % str(exc)[:150])

        names = sorted(fns)
        stat = {n: {} for n in names}
        metrics = [("Invocations", "Sum"), ("Errors", "Sum"), ("Throttles", "Sum"), ("Duration", "Maximum")]
        q = []
        for i, n in enumerate(names):
            for j, (m, st) in enumerate(metrics):
                q.append({"Id": "q%d_%d" % (i, j), "ReturnData": True, "MetricStat": {"Metric": {"Namespace": "AWS/Lambda", "MetricName": m,
                          "Dimensions": [{"Name": "FunctionName", "Value": n}]}, "Period": 86400, "Stat": st}})
        for a in range(0, len(q), 500):
            kw = {"MetricDataQueries": q[a:a + 500], "StartTime": start, "EndTime": now, "ScanBy": "TimestampDescending"}
            while True:
                o = cw.get_metric_data(**kw)
                for x in o["MetricDataResults"]:
                    i, j = x["Id"][1:].split("_")
                    stat[names[int(i)]].setdefault(metrics[int(j)][0], []).extend([round(v) for v in x["Values"]])
                if not o.get("NextToken"):
                    break
                kw["NextToken"] = o["NextToken"]

        out = {}
        for n in names:
            s = stat[n]
            en = [x[1] for x in scheds.get(n, []) if x[0] == "ENABLED"]
            out[n] = {"i": s.get("Invocations", []), "e": s.get("Errors", []), "t": s.get("Throttles", []), "d": s.get("Duration", []),
                      "to": fns[n][0], "mem": fns[n][1], "mod": fns[n][2], "s": en}
        bad = [n for n in names if sum(out[n]["e"])]
        silent = [n for n in names if out[n]["s"] and not sum(out[n]["i"])]
        near = [n for n in names if out[n]["d"] and max(out[n]["d"]) > 0.85 * fns[n][0] * 1000]
        r.log("with errors in 4 days: %d | scheduled but no run in 4 days: %d | longest run over 85%% of the limit: %d" % (len(bad), len(silent), len(near)))

        def tail(n, pattern, k, hours):
            if PRIVATE.search(n):
                return ["(private engine: lines not copied)"]
            got = []
            kw = dict(logGroupName="/aws/lambda/" + n, startTime=int((now - timedelta(hours=hours)).timestamp() * 1000), filterPattern=pattern, limit=200)
            try:
                for _ in range(6):
                    o = logs.filter_log_events(**kw)
                    got += [(e["timestamp"], e["message"]) for e in o.get("events", [])]
                    if not o.get("nextToken"):
                        break
                    kw["nextToken"] = o["nextToken"]
            except Exception as exc:  # noqa: BLE001
                return ["logs: " + str(exc)[:120]]
            seen, keep = set(), []
            for ts, m in sorted(got, reverse=True):
                m = re.sub(r"\s+", " ", m).strip()
                key = re.sub(r"[0-9a-f-]{8,}|\d+", "#", m)[:90]
                if key in seen:
                    continue
                seen.add(key)
                keep.append(time.strftime("%d %H:%M ", time.gmtime(ts / 1000)) + m[:330])
                if len(keep) >= k:
                    break
            return keep

        r.section("engines with errors")
        with cf.ThreadPoolExecutor(4) as ex:
            lines = list(ex.map(lambda n: tail(n, '?ERROR ?Traceback ?"Task timed out" ?Exception ?Error', 5, 96), bad))
        for n, ls in sorted(zip(bad, lines), key=lambda z: -sum(out[z[0]]["e"])):
            o = out[n]
            r.log("**%s** runs %s errors %s throttles %s longest %s of %ss mem %s" % (n, o["i"], o["e"], o["t"], [round(x / 1000) for x in o["d"]], o["to"], o["mem"]))
            for x in ls:
                r.log("    " + x)

        r.section("scheduled, no run in 4 days")
        for n in silent:
            r.log("%s %s mod %s" % (n, out[n]["s"][:3], out[n]["mod"]))
        r.section("longest run near the limit")
        for n in near:
            r.log("%s %s of %ss errors %s" % (n, [round(x / 1000) for x in out[n]["d"]], out[n]["to"], out[n]["e"]))

        r.section("clean runs, old documents: the run's own complaints")
        man = json.loads(s3.get_object(Bucket=B, Key="data/_freshness-monitor.json")["Body"].read())
        old = {}
        for x in man["results"]:
            if x.get("status") in ("SOURCE_STALE", "MISSING") and x.get("engine"):
                old.setdefault(x["engine"], []).append((x["key"], x.get("age_h")))
        quiet = [n for n in old if n in out and n not in bad and sum(out[n]["i"])]
        with cf.ThreadPoolExecutor(4) as ex:
            lines = list(ex.map(lambda n: tail(n, COMPLAINT, 4, 60), quiet))
        for n, ls in zip(quiet, lines):
            r.log("**%s** runs %s sched %s old %s" % (n, out[n]["i"], out[n]["s"][:2], old[n][:4]))
            for x in ls:
                r.log("    " + x)
        r.section("data")
        r.lines.append("DATA " + json.dumps({k: [v["i"], v["e"], v["t"], v["to"], v["s"]] for k, v in out.items()}, separators=(",", ":")))


if __name__ == "__main__":
    main()

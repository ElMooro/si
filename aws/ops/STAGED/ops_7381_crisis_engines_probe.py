#!/usr/bin/env python3
"""ops 7381 - READ-ONLY: what the crisis and dollar-shortage engines are doing (fix 2 of the 2026-12-11 audit).

For each engine: Lambda settings, 14 days of CloudWatch invocations/errors/duration, recent error log lines,
its published doc (age, size, keys, headline fields) and any history doc (length, first/last date).
Then: which free stress series the warehouse resolver can give (count, first date) and which CISS docs exist.
Nothing is written to AWS; nothing is invoked.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import json
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7381_crisis_engines_probe"
BUCKET = "justhodl-dashboard-live"
RESOLVER = "https://justhodl-data-proxy.raafouis.workers.dev/series?id="

ENGINES = {
    "justhodl-crisis-composite": ["data/crisis-composite.json", "data/crisis-composite-history.json", "data/defcon.json"],
    "justhodl-global-stress": ["data/global-stress.json", "data/global-stress-history.json", "data/gsi-dim-history.json"],
    "justhodl-systemic-stress": ["data/systemic-stress.json"],
    "justhodl-eurodollar-stress": ["data/eurodollar-stress.json"],
    "justhodl-dollar-radar": ["data/dollar-radar.json"],
    "justhodl-credit-stress": ["data/credit-stress.json", "data/credit-stress-history.json"],
    "justhodl-stress-index": ["data/jsi.json", "data/jsi-history.json"],
    "justhodl-canary-warroom": ["data/canary-warroom.json", "data/canary-record.json"],
    "justhodl-usd-funding": ["data/usd-funding.json"],
    "justhodl-funding-plumbing": ["data/funding-plumbing.json"],
    "justhodl-bank-stress": ["data/bank-stress.json", "data/bank-stress-history.json"],
    "justhodl-ciss-stress": ["data/ciss-stress.json", "data/ciss-sovereign.json", "data/ciss-sovereign-history.json",
                             "data/ciss-dollar-shortage.json", "data/ecb-hist/ciss_ea.json"],
    "justhodl-plumbing-gauges": ["data/plumbing-gauges.json"],
    "justhodl-eurodollar-plumbing": ["data/eurodollar-plumbing.json"],
    "justhodl-crisis-plumbing": ["data/crisis-plumbing.json"],
}
SERIES = ["STLFSI4", "STLFSI", "NFCI", "ANFCI", "KCFSI", "SWPT", "TEDRATE", "SOFR", "IORB", "IOER", "DFF", "DCPF3M",
          "DCPN3M", "DTB3", "BAMLH0A0HYM2", "BAMLC0A0CM", "BAMLEMCBPIOAS", "VIXCLS", "VXVCLS", "DTWEXBGS", "DTWEXB",
          "WRESBAL", "RRPONTSYD", "WALCL", "WTREGEN", "DGS2", "DGS10", "T10Y2Y", "TEDRATE", "USD3MTD156N",
          "BAMLH0A1HYBB", "BAMLH0A3HYC", "DEXUSEU", "DEXJPUS", "SP500", "CPFF", "WLCFLPCL", "H41RESPPALDKNWW"]
HEAD = ("composite_score", "score", "level", "regime", "status", "defcon", "band", "contract", "jsi", "value",
        "generated_at", "updated_at", "as_of", "ok", "errors", "verdict", "headline", "stress_score")


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    cw = boto3.client("cloudwatch", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    now = datetime.now(timezone.utc)

    def doc(key):
        o = s3.get_object(Bucket=BUCKET, Key=key)
        b = o["Body"].read()
        try:
            b = gzip.decompress(b)
        except OSError:
            pass
        return o["LastModified"], len(b), json.loads(b)

    def metric(fn, name, stat):
        d = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=name, Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                     StartTime=now - timedelta(days=14), EndTime=now, Period=86400, Statistics=[stat])
        return sorted(((p["Timestamp"].strftime("%m-%d"), round(p[stat], 1)) for p in d["Datapoints"]))

    def dates_in(obj):
        if isinstance(obj, dict):
            for k in ("history", "rows", "series", "points", "data", "obs"):
                if isinstance(obj.get(k), list):
                    return k, obj[k]
            return None, None
        if isinstance(obj, list):
            return "list", obj
        return None, None

    with report(NAME) as r:
        r.heading("ops 7381 - crisis engines probe (read-only)")
        for fn, keys in ENGINES.items():
            r.section(fn)
            try:
                c = lam.get_function_configuration(FunctionName=fn)
                ev = (c.get("Environment") or {}).get("Variables") or {}
                r.log("timeout=%s mem=%s modified=%s runtime=%s env_keys=%s" % (c["Timeout"], c["MemorySize"], c["LastModified"][:19],
                      c.get("Runtime"), sorted(ev)))
            except Exception as e:  # noqa: BLE001
                r.log("lambda read failed: %s" % type(e).__name__)
                continue
            try:
                inv, err, dur = metric(fn, "Invocations", "Sum"), metric(fn, "Errors", "Sum"), metric(fn, "Duration", "Maximum")
                r.log("invocations %s" % inv)
                r.log("errors      %s" % err)
                r.log("dur max ms  %s" % dur)
            except Exception as e:  # noqa: BLE001
                r.log("metrics failed %s" % type(e).__name__)
            try:
                ev = logs.filter_log_events(logGroupName="/aws/lambda/" + fn, startTime=int((now - timedelta(days=14)).timestamp() * 1000),
                                            filterPattern='?"Task timed out" ?ERROR ?Traceback ?Exception ?"errors="', limit=40)
                seen = []
                for e in ev.get("events", []):
                    m = e["message"].strip().replace("\n", " ")[:220]
                    if m not in seen:
                        seen.append(m)
                for m in seen[:12]:
                    r.log("  log: %s" % m)
                ev2 = logs.filter_log_events(logGroupName="/aws/lambda/" + fn, startTime=int((now - timedelta(days=3)).timestamp() * 1000),
                                             filterPattern="REPORT", limit=6)
                for e in ev2.get("events", [])[-4:]:
                    r.log("  report: %s" % e["message"].strip()[:200])
            except Exception as e:  # noqa: BLE001
                r.log("logs failed %s" % type(e).__name__)
            for k in keys:
                try:
                    lm, size, d = doc(k)
                    age = (now - lm).total_seconds() / 3600
                    if isinstance(d, dict):
                        head = {h: d[h] for h in HEAD if h in d and not isinstance(d[h], (dict, list))}
                        nested = {h: list(d[h])[:8] for h in HEAD if isinstance(d.get(h), dict)}
                        r.log("  %s age=%.1fh size=%d keys=%s" % (k, age, size, list(d)[:30]))
                        r.log("     head=%s nested=%s" % (json.dumps(head, default=str)[:400], json.dumps(nested)[:300]))
                    kk, rows = dates_in(d)
                    if rows:
                        def dt(x):
                            if isinstance(x, dict):
                                for f in ("date", "d", "ts", "as_of", "generated_at", "t"):
                                    if f in x:
                                        return str(x[f])[:19]
                            if isinstance(x, list) and x:
                                return str(x[0])[:19]
                            return str(x)[:40]
                        r.log("     %s: n=%d first=%s last=%s sample=%s" % (kk, len(rows), dt(rows[0]), dt(rows[-1]), json.dumps(rows[-1], default=str)[:300]))
                except s3.exceptions.NoSuchKey:
                    r.log("  %s MISSING" % k)
                except Exception as e:  # noqa: BLE001
                    r.log("  %s read failed %s" % (k, type(e).__name__))

        r.section("warehouse resolver (fred)")
        for sid in dict.fromkeys(SERIES):
            try:
                req = urllib.request.Request(RESOLVER + urllib.parse.quote("fred:" + sid, safe=""), headers={"User-Agent": "JustHodl-Ops/1.0"})
                with urllib.request.urlopen(req, timeout=45) as resp:
                    p = json.loads(resp.read())
                obs = p.get("obs") or []
                r.log("%-16s n=%5d first=%s last=%s via=%s" % (sid, len(obs), obs[0][0] if obs else None, obs[-1] if obs else None,
                      str(p.get("source"))[:60]))
            except Exception as e:  # noqa: BLE001
                r.log("%-16s FAILED %s %s" % (sid, type(e).__name__, str(e)[:80]))
            time.sleep(0.5)

        r.section("other free sources from the runner")
        for label, url in (("OFR FSI csv", "https://www.financialresearch.gov/financial-stress-index/data/fsi.csv"),
                           ("ECB CISS EA", "https://data-api.ecb.europa.eu/service/data/CISS/D.U2.Z0Z.4F.EC.SS_CIN.IDX?format=csvdata&startPeriod=2007-01-01"),
                           ("FRED graph csv STLFSI4", "https://fred.stlouisfed.org/graph/fredgraph.csv?id=STLFSI4")):
            try:
                t0 = time.time()
                req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 JustHodl-Ops"})
                with urllib.request.urlopen(req, timeout=60) as resp:
                    b = resp.read()
                lines = b.decode("utf-8", "replace").splitlines()
                r.log("%s: %d bytes %d lines %.1fs head=%s second=%s last=%s" % (label, len(b), len(lines), time.time() - t0,
                      lines[0][:160], lines[1][:120] if len(lines) > 1 else "", lines[-1][:120]))
            except Exception as e:  # noqa: BLE001
                r.log("%s FAILED %s %s" % (label, type(e).__name__, str(e)[:100]))

        r.section("schedules (EventBridge rules naming the engines)")
        ev = boto3.client("events", region_name="us-east-1")
        for fn in ENGINES:
            try:
                arn = lam.get_function_configuration(FunctionName=fn)["FunctionArn"]
                names = ev.list_rule_names_by_target(TargetArn=arn).get("RuleNames", [])
                out = []
                for n in names:
                    d = ev.describe_rule(Name=n)
                    out.append("%s %s %s" % (n, d.get("ScheduleExpression"), d.get("State")))
                r.log("%s: %s" % (fn, out or "no rule"))
            except Exception as e:  # noqa: BLE001
                r.log("%s rules failed %s" % (fn, type(e).__name__))
        r.ok("probe done")


if __name__ == "__main__":
    main()

"""ops 18607 - READ-ONLY, morning of 2026-12-26: where December ends, and what Dec 25 went on (the bucket's log by engine and act, the month by service and act, the guard's own
figures, every engine's Lambda cost a day, what the guard holds). Two Cost Explorer calls more or less ($0.03). Sealed."""
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import unquote
import base64
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/lambdas/justhodl-spend-governor/source"):
    sys.path.insert(0, str(ROOT / p))
import s3_live as sl  # noqa: E402
import storage_writers as sw  # noqa: E402
LIVE, PRIVATE, ACCOUNT, REGION = "justhodl-dashboard-live", "justhodl-ops-private-857687956942", "857687956942", "us-east-1"
LINE = re.compile(r'^\S+ \S+ \[([^\]]+)\] (\S+) (\S+) \S+ (\S+) (\S+) (?:"[^"]*"|-) (\S+) \S+ (\S+) (\S+) \S+ \S+ (?:"[^"]*"|-) "([^"]*)"')


def folder(key):
    k = unquote(unquote(key)).split("/")
    return "/".join(k[:3]) if len(k) > 3 else "/".join(k[:2]) if len(k) > 2 else k[0] if len(k) > 1 else "(top)"


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import sealed_report
    cfg = Config(retries={"max_attempts": 8, "mode": "standard"}, max_pool_connections=40)
    s3, ce, OUT = boto3.client("s3", region_name=REGION, config=cfg), boto3.client("ce", region_name=REGION, config=cfg), {}
    with report("ops_18607_dec_25_and_month_end") as r:
        r.heading("ops 18607 - Dec 25, and where December ends (read only)")
        # 1. one whole day of the access log, two of the sixteen name parts
        lg, day = s3.get_bucket_logging(Bucket=LIVE)["LoggingEnabled"], "2026-12-25"
        sampler = sw.Sampler(5000)
        for part in "3B":
            prefix = "%s%s/%s/%s/%s/%s-00-00-00-%s" % (lg.get("TargetPrefix") or "", ACCOUNT, REGION, LIVE, day.replace("-", "/"), day, part)
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=lg["TargetBucket"], Prefix=prefix):
                for o in page.get("Contents") or []:
                    sampler.add(o["Key"], o["Size"])
        acts, keys, out, ua, codes = Counter(), defaultdict(Counter), Counter(), Counter(), Counter()

        def one(item):
            return s3.get_object(Bucket=lg["TargetBucket"], Key=item[0])["Body"].read().decode("utf-8", "replace"), item[1]
        with ThreadPoolExecutor(32) as ex:
            for text, w in ex.map(one, sampler.picked()):
                for line in text.splitlines():
                    m = LINE.match(line)
                    if not m:
                        continue
                    _at, _ip, req, op, key, code, sent, _size, agent = m.groups()
                    kind, name = sw.writer_of(req) if req != "-" else ("public", "public")
                    f = folder(key)
                    acts[(kind, name, op, f)] += w * 8
                    codes[(kind if kind != "role" else "role", op, code)] += w * 8
                    if op in sl.FINISHED and code[:1] == "2":
                        keys[name][unquote(unquote(key))] += 1
                    if kind != "role" and sent.isdigit():
                        out[(kind, name if kind == "user" else "public", f)] += w * 8 * int(sent) / 1e9
                        ua[(agent[:90])] += w * 8 * int(sent) / 1e9
        OUT["log_files"] = [sampler.n, len(sampler.picked())]
        OUT["acts"] = [[*k, round(v)] for k, v in acts.most_common(500)]
        OUT["codes"] = [[*k, round(v)] for k, v in codes.most_common(60)]
        OUT["out_gb"] = [[*k, round(v, 3)] for k, v in out.most_common(80)]
        OUT["out_ua"] = [[k, round(v, 3)] for k, v in ua.most_common(40)]
        # 2. of the files an engine rewrote, how many hold the same bytes as before
        by = Counter()
        for (kind, name, op, _f), v in acts.items():
            if op in sl.FINISHED:
                by[name] += v
        OUT["writers"] = by.most_common(60)

        def same(key):
            try:
                v = [x for x in s3.list_object_versions(Bucket=LIVE, Prefix=key, MaxKeys=6).get("Versions") or [] if x["Key"] == key]
                return [key, len(v), v[0]["ETag"] == v[1]["ETag"] if len(v) > 1 else None, v[0]["Size"], [x["LastModified"].isoformat()[:16] for x in v[:4]], v[0].get("StorageClass")]
            except Exception as e:  # noqa: BLE001
                return [key, type(e).__name__]
        OUT["same"] = {}
        for name, _ in by.most_common(25):
            some = list(keys[name])
            with ThreadPoolExecutor(16) as ex:
                OUT["same"][name] = list(ex.map(same, some[::max(1, len(some) // 40)][:40]))
        # 3. the month by service and by S3 act
        today, first = date(2026, 12, 26), "2026-12-01"
        per = {"Start": first, "End": (today + timedelta(days=1)).isoformat()}
        d = defaultdict(dict)
        for t in ce.get_cost_and_usage(TimePeriod=per, Granularity="DAILY", Metrics=["UnblendedCost"], GroupBy=[{"Type": "DIMENSION", "Key": "SERVICE"}])["ResultsByTime"]:
            for g in t["Groups"]:
                d[g["Keys"][0]][t["TimePeriod"]["Start"][8:]] = round(float(g["Metrics"]["UnblendedCost"]["Amount"]), 3)
        OUT["services"] = d
        d = defaultdict(dict)
        for t in ce.get_cost_and_usage(TimePeriod={"Start": "2026-12-18", "End": per["End"]}, Granularity="DAILY", Metrics=["UnblendedCost", "UsageQuantity"],
                                       Filter={"Dimensions": {"Key": "SERVICE", "Values": ["Amazon Simple Storage Service"]}},
                                       GroupBy=[{"Type": "DIMENSION", "Key": "USAGE_TYPE"}, {"Type": "DIMENSION", "Key": "OPERATION"}])["ResultsByTime"]:
            for g in t["Groups"]:
                a = float(g["Metrics"]["UnblendedCost"]["Amount"])
                if a > 0.002:
                    d[" ".join(g["Keys"])][t["TimePeriod"]["Start"][8:]] = [round(a, 3), round(float(g["Metrics"]["UsageQuantity"]["Amount"]))]
        OUT["s3_acts"] = d
        # 4. the guard
        st = json.loads(s3.get_object(Bucket=PRIVATE, Key="spend-governor/state.json")["Body"].read())
        OUT["guard"] = {k: st.get(k) for k in ("version", "updated_at", "stage", "last", "observations", "fuse")}
        OUT["guard"]["held"] = [[e.get("id"), e.get("stage"), e.get("lever")] for e in (st.get("ledger") or {}).values()]
        OUT["guard"]["meter"] = {k: (st.get("meter") or {}).get(k) for k in ("mtd", "daily", "rate", "end", "at")}
        OUT["guard"]["s3_live"] = st.get("s3_live")
        OUT["guard"]["ce"] = st.get("ce")
        OUT["control"] = json.loads(s3.get_object(Bucket=PRIVATE, Key="spend-governor/control.json")["Body"].read())
        b = boto3.client("budgets", region_name=REGION)
        OUT["budgets"] = [[x["BudgetName"], x["BudgetLimit"]["Amount"], x["TimeUnit"], (x.get("CalculatedSpend") or {}).get("ActualSpend", {}).get("Amount"),
                           [[n["NotificationType"], n["ComparisonOperator"], n["Threshold"], n.get("ThresholdType")] for n in
                            b.describe_notifications_for_budget(AccountId=ACCOUNT, BudgetName=x["BudgetName"]).get("Notifications", [])]]
                          for x in b.describe_budgets(AccountId=ACCOUNT)["Budgets"]]
        rep = s3.get_bucket_replication(Bucket=LIVE)["ReplicationConfiguration"]["Rules"]
        OUT["archive_rules"] = [{k: x.get(k) for k in ("ID", "Status", "Filter", "Priority")} | {"class": x["Destination"].get("StorageClass")} for x in rep]
        lam = boto3.client("lambda", region_name=REGION, config=cfg)
        c = lam.get_function_configuration(FunctionName="justhodl-symdir")
        OUT["symdir"] = {k: str(c.get(k)) for k in ("Timeout", "MemorySize", "LastModified", "CodeSize", "Description")} | {
            "reserved": lam.get_function_concurrency(FunctionName="justhodl-symdir").get("ReservedConcurrentExecutions")}
        OUT["tv_bars"] = lam.get_function_concurrency(FunctionName="justhodl-tv-bars").get("ReservedConcurrentExecutions")
        OUT["breaches"] = [e for e in (st.get("ledger") or {}).items() if "unknown" in str(e) or "tv-bars" in str(e) or "symdir" in str(e)]
        OUT["trigger_hours"] = {k: str(v)[:3000] for k, v in st.items() if k in ("trigger", "breaches", "trigger_breaches")}
        cw = boto3.client("cloudwatch", region_name=REGION, config=cfg)
        q = [{"Id": "e1", "Period": 86400, "Expression": "SELECT SUM(Duration) FROM SCHEMA(\"AWS/Lambda\", FunctionName) GROUP BY FunctionName ORDER BY SUM() DESC LIMIT 60"}]
        mem = {f["FunctionName"]: (f["MemorySize"], (f.get("Architectures") or ["x86_64"])[0]) for p in lam.get_paginator("list_functions").paginate() for f in p["Functions"]}
        OUT["lambda_days"] = {}
        for back in (3, 2, 1, 0):
            t0 = datetime(2026, 12, 26, tzinfo=timezone.utc) - timedelta(days=back)
            rows = cw.get_metric_data(MetricDataQueries=q, StartTime=t0, EndTime=min(t0 + timedelta(days=1), datetime.now(timezone.utc)))["MetricDataResults"]
            OUT["lambda_days"][str(t0)[:10]] = sorted(((round(sum(x["Values"]) / 1000 * mem.get(x["Label"], (1024, ""))[0] / 1024 * (0.0000133334 if mem.get(x["Label"], (0, ""))[1] == "arm64" else 0.0000166667), 3), x["Label"]) for x in rows), reverse=True)[:40]
        body = json.dumps(OUT, default=str).encode()
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(body)).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        r.ok("read only")


if __name__ == "__main__":
    raise SystemExit(main())

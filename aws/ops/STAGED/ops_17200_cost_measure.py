"""ops 17200 - READ-ONLY: what every service, engine and folder costs in December 2026 (Khalid 2026-12-24 13:54 UTC: "audit my
system ... more efficient in dollar spending wise ... never above the $600 max budget ... without affecting its data and quality").

Reads Cost Explorer (day x service x usage type), every function's daily runs / duration / errors, the bucket's own inventory
(current files, old copies, markers: count, size, age, by folder), every bucket's size, log groups, and the smaller services.
The raw figures go into the report encrypted to this session (the repository is public); nothing is written but the report.
"""
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from multiprocessing import Pool
from pathlib import Path
import concurrent.futures as cf
import base64
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
NAME = "ops_17200_cost_measure"
PRIVATE = "justhodl-ops-private-857687956942"
START = "2026-11-01"
_s3 = None


def client(name, region="us-east-1", **kw):
    import boto3
    from botocore.config import Config
    return boto3.client(name, region_name=region, config=Config(retries={"max_attempts": 8, "mode": "standard"}, read_timeout=90, max_pool_connections=40, **kw))


def costs():
    ce, out, tok = client("ce"), [], {}
    end = (datetime.now(timezone.utc).date() + timedelta(days=1)).isoformat()
    while True:
        a = ce.get_cost_and_usage(TimePeriod={"Start": START, "End": end}, Granularity="DAILY", Metrics=["UnblendedCost", "UsageQuantity"],
                                  Filter={"Not": {"Dimensions": {"Key": "RECORD_TYPE", "Values": ["Credit", "Refund"]}}},
                                  GroupBy=[{"Type": "DIMENSION", "Key": "SERVICE"}, {"Type": "DIMENSION", "Key": "USAGE_TYPE"}], **tok)
        for d in a["ResultsByTime"]:
            for g in d["Groups"]:
                c, q = float(g["Metrics"]["UnblendedCost"]["Amount"]), float(g["Metrics"]["UsageQuantity"]["Amount"])
                if c or q:
                    out.append([d["TimePeriod"]["Start"], g["Keys"][0], g["Keys"][1], round(c, 5), round(q, 3)])
        if not a.get("NextPageToken"):
            break
        tok = {"NextPageToken": a["NextPageToken"]}
    rec = ce.get_cost_and_usage(TimePeriod={"Start": START, "End": end}, Granularity="MONTHLY", Metrics=["UnblendedCost"], GroupBy=[{"Type": "DIMENSION", "Key": "RECORD_TYPE"}])
    return {"rows": out, "record_types": [[d["TimePeriod"]["Start"], g["Keys"][0], g["Metrics"]["UnblendedCost"]["Amount"]] for d in rec["ResultsByTime"] for g in d["Groups"]]}


def functions():
    lam, cw, fns = client("lambda"), client("cloudwatch"), {}
    for page in lam.get_paginator("list_functions").paginate():
        for f in page["Functions"]:
            fns[f["FunctionName"]] = {"mem": f["MemorySize"], "to": f["Timeout"], "arch": f.get("Architectures", ["?"])[0], "rt": f.get("Runtime"), "size": f["CodeSize"],
                                      "eph": f.get("EphemeralStorage", {}).get("Size"), "snap": f.get("SnapStart", {}).get("ApplyOn"), "layers": [x["Arn"].split(":layer:")[-1] for x in f.get("Layers", [])],
                                      "mod": f["LastModified"][:16], "h": f.get("Handler")}
    end = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    start = datetime(2026, 12, 1, tzinfo=timezone.utc)
    names = sorted(fns)

    def part(i):
        q = []
        for j, n in enumerate(names[i:i + 160]):
            for m, k in (("Invocations", "i"), ("Errors", "e"), ("Duration", "d")):
                q.append({"Id": "%s%d" % (k, i + j), "MetricStat": {"Metric": {"Namespace": "AWS/Lambda", "MetricName": m, "Dimensions": [{"Name": "FunctionName", "Value": n}]}, "Period": 86400, "Stat": "Sum"}})
        got, tok = [], {}
        while True:
            a = cw.get_metric_data(MetricDataQueries=q, StartTime=start, EndTime=end, **tok)
            got += [(x["Id"], [t.strftime("%m-%d") for t in x["Timestamps"]], x["Values"]) for x in a["MetricDataResults"]]
            if not a.get("NextToken"):
                return got
            tok = {"NextToken": a["NextToken"]}
    with cf.ThreadPoolExecutor(4) as ex:
        for got in ex.map(part, range(0, len(names), 160)):
            for i, ts, vs in got:
                d = fns[names[int(i[1:])]].setdefault(i[0], {})
                for t, v in zip(ts, vs):
                    d[t] = d.get(t, 0) + round(v)
    return fns


def s3c():
    global _s3
    if _s3 is None:
        _s3 = client("s3")
    return _s3


def fam(key):
    p = key.replace("%2F", "/").split("/")
    if len(p) == 1:
        return "(root)"
    if len(p) == 2:
        return p[0] + "/(files)"
    return "/".join(p[:min(3, len(p) - 1)]) + "/"


def read_part(job):
    key, ik, il, im, iz, idt, today = job
    out, cache = defaultdict(lambda: [0, 0]), {}
    raw = gzip.decompress(s3c().get_object(Bucket=PRIVATE, Key=key)["Body"].read()).decode("utf-8")
    for line in raw.splitlines():
        c = line[1:-1].split('","')
        d = c[ik].rsplit("%2F", 1)[0] if "%2F" in c[ik] else c[ik].rsplit("/", 1)[0] if "/" in c[ik] else c[ik]
        f = cache.get(d)
        if f is None:
            f = cache[d] = fam(c[ik])
        st = "m" if c[im] == "true" else "c" if c[il] == "true" else "o"
        try:
            age = (today - datetime.strptime(c[idt][:10], "%Y-%m-%d").date()).days
        except ValueError:
            age = 999
        band = 2 if age <= 2 else 7 if age <= 7 else 14 if age <= 14 else 30 if age <= 30 else 60 if age <= 60 else 999
        x = out[(f, st, band)]
        x[0] += 1
        x[1] += int(c[iz] or 0)
    return {k: v for k, v in out.items()}


def inventory():
    s3 = s3c()
    mans = [o["Key"] for p in s3.get_paginator("list_objects_v2").paginate(Bucket=PRIVATE, Prefix="inventory/justhodl-dashboard-live/versions-daily/") for o in p.get("Contents", []) if o["Key"].endswith("/manifest.json")]
    m = sorted(mans)[-1]
    man = json.loads(s3.get_object(Bucket=PRIVATE, Key=m)["Body"].read())
    sch = [x.strip() for x in man["fileSchema"].split(",")]
    i = [sch.index(x) for x in ("Key", "IsLatest", "IsDeleteMarker", "Size", "LastModifiedDate")]
    today, tot = datetime.now(timezone.utc).date(), defaultdict(lambda: [0, 0])
    with Pool(4) as pool:
        for a in pool.imap_unordered(read_part, [(f["key"], *i, today) for f in man["files"]]):
            for k, v in a.items():
                tot[k][0] += v[0]
                tot[k][1] += v[1]
    return {"stamp": m.split("/")[-2], "rows": [[*k, *v] for k, v in tot.items()]}


def buckets():
    s3, cw, out = s3c(), client("cloudwatch"), {}
    now = datetime.now(timezone.utc)
    for b in s3.list_buckets()["Buckets"]:
        n = b["Name"]
        row = out[n] = {"made": str(b["CreationDate"])[:10]}
        try:
            row["region"] = s3.get_bucket_location(Bucket=n).get("LocationConstraint") or "us-east-1"
            c = cw if row["region"] == "us-east-1" else client("cloudwatch", row["region"])
            for m in c.list_metrics(Namespace="AWS/S3", Dimensions=[{"Name": "BucketName", "Value": n}])["Metrics"]:
                if m["MetricName"] in ("BucketSizeBytes", "NumberOfObjects"):
                    st = [d["Value"] for d in m["Dimensions"] if d["Name"] == "StorageType"][0]
                    p = c.get_metric_statistics(Namespace="AWS/S3", MetricName=m["MetricName"], Dimensions=m["Dimensions"], StartTime=now - timedelta(days=24), EndTime=now, Period=86400, Statistics=["Average"])["Datapoints"]
                    row[st] = {x["Timestamp"].strftime("%m-%d"): x["Average"] for x in p}
        except Exception as ex:  # noqa: BLE001
            row["error"] = type(ex).__name__
        for what, call in (("versioning", s3.get_bucket_versioning), ("lifecycle", s3.get_bucket_lifecycle_configuration)):
            try:
                a = call(Bucket=n)
                a.pop("ResponseMetadata", None)
                row[what] = a
            except Exception as ex:  # noqa: BLE001
                row[what] = type(ex).__name__
    return out


def logs():
    lg, cw, out = client("logs"), client("cloudwatch"), {}
    for p in lg.get_paginator("describe_log_groups").paginate():
        for g in p["logGroups"]:
            out[g["logGroupName"]] = [g.get("storedBytes", 0), g.get("retentionInDays")]
    names, end = sorted(out), datetime.now(timezone.utc)
    for i in range(0, len(names), 400):
        q = [{"Id": "g%d" % (i + j), "MetricStat": {"Metric": {"Namespace": "AWS/Logs", "MetricName": "IncomingBytes", "Dimensions": [{"Name": "LogGroupName", "Value": n}]}, "Period": 7 * 86400, "Stat": "Sum"}} for j, n in enumerate(names[i:i + 400])]
        for x in cw.get_metric_data(MetricDataQueries=q, StartTime=end - timedelta(days=7), EndTime=end)["MetricDataResults"]:
            out[names[int(x["Id"][1:])]].append(sum(x["Values"]))
    return out


def small():
    out = {}

    def do(k, f):
        try:
            out[k] = f()
        except Exception as ex:  # noqa: BLE001
            out[k] = "%s: %s" % (type(ex).__name__, str(ex)[:160])

    def pages(c, op, key, **kw):
        return [x for p in c.get_paginator(op).paginate(**kw) for x in p.get(key, [])]
    ecr, sm, ec2, ddb, cw = client("ecr"), client("secretsmanager"), client("ec2"), client("dynamodb"), client("cloudwatch")
    do("ecr", lambda: {r["repositoryName"]: [[str(i.get("imagePushedAt"))[:10], i.get("imageSizeInBytes"), i.get("imageTags")] for i in pages(ecr, "describe_images", "imageDetails", repositoryName=r["repositoryName"])] for r in pages(ecr, "describe_repositories", "repositories")})
    do("secrets", lambda: [[s["Name"], str(s.get("LastAccessedDate"))[:10], str(s.get("CreatedDate"))[:10]] for s in pages(sm, "list_secrets", "SecretList")])
    do("ddb", lambda: {t: (lambda d: [d.get("ItemCount"), d.get("TableSizeBytes"), d.get("BillingModeSummary", {}).get("BillingMode"), d.get("ProvisionedThroughput", {}).get("ReadCapacityUnits"), d.get("ProvisionedThroughput", {}).get("WriteCapacityUnits"), bool(d.get("StreamSpecification"))])(ddb.describe_table(TableName=t)["Table"]) for t in pages(ddb, "list_tables", "TableNames")})
    do("alarms", lambda: [[a["AlarmName"], a.get("StateValue"), a.get("Period"), a.get("Namespace"), bool(a.get("Metrics"))] for a in pages(cw, "describe_alarms", "MetricAlarms")])
    do("dashboards", lambda: [d["DashboardName"] for d in pages(cw, "list_dashboards", "DashboardEntries")])
    do("instances", lambda: [[i["InstanceId"], i["State"]["Name"], i["InstanceType"], str(i["LaunchTime"])[:10]] for r in pages(ec2, "describe_instances", "Reservations") for i in r["Instances"]])
    do("volumes", lambda: [[v["VolumeId"], v["Size"], v["VolumeType"], v["State"]] for v in pages(ec2, "describe_volumes", "Volumes")])
    do("snapshots", lambda: [[v["SnapshotId"], v["VolumeSize"], str(v["StartTime"])[:10]] for v in pages(ec2, "describe_snapshots", "Snapshots", OwnerIds=["self"])])
    do("addresses", lambda: len(ec2.describe_addresses()["Addresses"]))
    do("nat", lambda: len(ec2.describe_nat_gateways()["NatGateways"]))
    do("zones", lambda: [[z["Name"], z["ResourceRecordSetCount"], z["Config"].get("PrivateZone")] for z in client("route53").list_hosted_zones()["HostedZones"]])
    do("kms", lambda: len(pages(client("kms"), "list_keys", "Keys")))
    do("queues", lambda: client("sqs").list_queues().get("QueueUrls", []))
    do("rest_apis", lambda: [a["name"] for a in client("apigateway").get_rest_apis()["items"]])
    do("http_apis", lambda: [[a["Name"], a["ProtocolType"]] for a in client("apigatewayv2").get_apis()["Items"]])
    do("sfn", lambda: [m["name"] for m in client("stepfunctions").list_state_machines()["stateMachines"]])
    do("versions", lambda: None)
    do("account", lambda: {k: client("lambda").get_account_settings()[k] for k in ("AccountLimit", "AccountUsage")})
    return out


def main():
    from ops_report import report
    import sealed_report
    jobs = {"costs": costs, "functions": functions, "inventory": inventory, "buckets": buckets, "logs": logs, "small": small}
    with report(NAME) as r:
        r.heading("ops 17200 - what December costs, by service, engine and folder (read-only), %s" % datetime.now(timezone.utc).isoformat(timespec="minutes"))
        doc, t0 = {}, time.time()
        for k, f in jobs.items():
            try:
                doc[k] = f()
                r.log("%s read (%.0f s so far)" % (k, time.time() - t0))
            except Exception as ex:  # noqa: BLE001 - one part missing must not lose the others
                doc[k] = {"error": "%s: %s" % (type(ex).__name__, str(ex)[:300])}
                r.warn("%s: %s" % (k, type(ex).__name__))
        rows = doc["costs"].get("rows", [])
        for mon in ("2026-11", "2026-12"):
            t = Counter()
            for d, s, u, c, q in rows:
                if d.startswith(mon):
                    t[s] += c
            r.log("%s: $%.2f: %s" % (mon, sum(t.values()), ", ".join("%s $%.2f" % (k, v) for k, v in t.most_common(10))))
        body = base64.b64encode(gzip.compress(json.dumps(doc, separators=(",", ":"), default=str).encode())).decode()
        r.lines.append("<!-- SEALED")
        r.lines.append(sealed_report.seal(body, (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()))
        r.lines.append("SEALED-END -->")
        r.ok("read-only; nothing changed")


if __name__ == "__main__":
    main()

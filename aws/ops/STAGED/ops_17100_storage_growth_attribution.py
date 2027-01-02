"""ops 17100 - READ-ONLY: who wrote the +570,339 objects of 2026-12-22 (governor issues #204, #205), and what Dec 23 / 24 look like.

  A. Cost Explorer, December to date: total and services per day, S3 by fee for the last eight days, a month projection;
  B. CloudWatch's daily bucket metrics (the figures the storage fuse reads), Dec 14 onward;
  C. the live bucket's access logs for Dec 20-24 (sampled, scaled to the day): writes per writer, hour and folder;
  D. for the largest folders of Dec 22 and 23: are the written keys NEW files or rewrites, and do the rewrites carry
     changed bytes (newest two versions compared by ETag and size);
  E. the governor's own storage record and the hottest engines of each day in its meter (whom a trip would hold).
Only folder names and counts are printed for private folders. Nothing is written but this report.
"""
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import unquote
import concurrent.futures as cf
import importlib.util
import json
import random
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
_spec = importlib.util.spec_from_file_location("ops6703", str(Path(__file__).resolve().parent / "ops_6703_banks_steady_cost.py"))
B = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(B)
PRIVATE = "justhodl-ops-private-857687956942"
DAYS = ["2026-12-20", "2026-12-21", "2026-12-22", "2026-12-23", "2026-12-24"]
SAMPLE = 5000


def fam(key):
    p = key.split("/")
    return "/".join(p[:4 if p[0] == "data" and len(p) > 5 else 3 if len(p) > 3 else max(1, len(p) - 1)]) + "/" if len(p) > 1 else "(root)"


def day_writes(s3, tb, tp, day):
    base = "%s%s/%s/%s/%s/" % (tp, B.ACCOUNT, B.REGION, B.LIVE, day.replace("-", "/"))
    keys = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=tb, Prefix=base):
        keys += [o["Key"] for o in page.get("Contents", [])]
    if not keys:
        return day, 0, None
    random.seed(7)
    sample = random.sample(keys, min(SAMPLE, len(keys)))
    f = len(keys) / float(len(sample))
    who, folders, hours, keyset, sizes = Counter(), Counter(), Counter(), defaultdict(list), Counter()

    def read(k):
        try:
            return s3.get_object(Bucket=tb, Key=k)["Body"].read().decode("utf-8", "replace")
        except Exception:  # noqa: BLE001
            return ""
    with cf.ThreadPoolExecutor(max_workers=24) as ex:
        for text in ex.map(read, sample):
            for line in text.splitlines():
                m = B.LOG_RE.match(line)
                if not m or m.group(7) not in B.WRITE_OPS or not m.group(10).startswith("2"):
                    continue
                w, key = B.writer(m.group(5)), unquote(m.group(8))
                g = (w, fam(key))
                who[w] += f
                folders[g] += f
                hours[(w, m.group(3)[12:14])] += f
                try:
                    sizes[g] += f * int(m.group(13))
                except ValueError:
                    pass
                if len(keyset[g]) < 60:
                    keyset[g].append(key)
    return day, len(keys), dict(f=f, who=who, folders=folders, hours=hours, keys=keyset, sizes=sizes)


def new_or_rewrite(s3, keys, day):
    out = Counter()

    def one(k):
        try:
            v = [x for x in s3.list_object_versions(Bucket=B.LIVE, Prefix=k, MaxKeys=30).get("Versions", []) if x["Key"] == k]
        except Exception as e:  # noqa: BLE001
            return type(e).__name__, 0
        v.sort(key=lambda x: x["LastModified"])
        that = [i for i, x in enumerate(v) if x["LastModified"].strftime("%Y-%m-%d") == day]
        if not that:
            return "version already gone", len(v)
        i = that[-1]
        if that[0] == 0 and len(that) == 1:
            return "new file", len(v)
        if i == 0:
            return "new file", len(v)
        a, b = v[i - 1], v[i]
        return ("rewritten, same bytes" if a["ETag"] == b["ETag"] and a["Size"] == b["Size"] else "rewritten, same size" if a["Size"] == b["Size"] else "rewritten, changed"), len(v)
    pick = random.sample(sorted(set(keys)), min(16, len(set(keys))))
    n = []
    with cf.ThreadPoolExecutor(max_workers=16) as ex:
        for verdict, c in ex.map(one, pick):
            out[verdict] += 1
            n.append(c)
    return out, sorted(n)[len(n) // 2] if n else 0


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    cfg = Config(retries={"max_attempts": 8, "mode": "standard"}, connect_timeout=10, read_timeout=60, max_pool_connections=160)
    ce = boto3.client("ce", region_name="us-east-1", config=cfg)
    s3 = boto3.client("s3", region_name=B.REGION, config=cfg)
    cw = boto3.client("cloudwatch", region_name=B.REGION, config=cfg)
    now = datetime.now(timezone.utc)
    today = now.date()
    with report("ops_17100_storage_growth_attribution") as r:
        r.heading("ops 17100 - who wrote Dec 22's objects (read-only), %s" % now.isoformat(timespec="minutes"))
        r.section("A. December's bill")
        period = {"Start": today.replace(day=1).isoformat(), "End": (today + timedelta(days=1)).isoformat()}
        nocredit = {"Not": {"Dimensions": {"Key": "RECORD_TYPE", "Values": ["Credit", "Refund"]}}}
        res = ce.get_cost_and_usage(TimePeriod=period, Granularity="DAILY", Metrics=["UnblendedCost"], Filter=nocredit, GroupBy=[{"Type": "DIMENSION", "Key": "SERVICE"}])
        tot, svc = {}, Counter()
        for d in res["ResultsByTime"]:
            rows = {g["Keys"][0]: float(g["Metrics"]["UnblendedCost"]["Amount"]) for g in d["Groups"]}
            day = d["TimePeriod"]["Start"]
            tot[day] = (sum(rows.values()), rows.get("Amazon Simple Storage Service", 0.0), rows.get("AWS Lambda", 0.0))
            svc.update(rows)
        mtd = sum(v[0] for v in tot.values())
        r.log("month to date $%.2f: %s" % (mtd, ", ".join("%s $%.2f" % (k[:30], v) for k, v in svc.most_common(9))))
        r.log("per day total / S3 / Lambda: %s" % ", ".join("%s $%.2f/%.2f/%.2f" % ((d[8:],) + tot[d]) for d in sorted(tot)))
        res = ce.get_cost_and_usage(TimePeriod={"Start": "2026-12-15", "End": period["End"]}, Granularity="DAILY", Metrics=["UnblendedCost", "UsageQuantity"],
                                    Filter={"Dimensions": {"Key": "SERVICE", "Values": ["Amazon Simple Storage Service"]}}, GroupBy=[{"Type": "DIMENSION", "Key": "USAGE_TYPE"}])
        for d in res["ResultsByTime"]:
            rows = sorted(((g["Keys"][0], float(g["Metrics"]["UnblendedCost"]["Amount"]), float(g["Metrics"]["UsageQuantity"]["Amount"])) for g in d["Groups"]), key=lambda x: -x[1])
            r.log("S3 %s: %s" % (d["TimePeriod"]["Start"], ", ".join("%s $%.2f (%s)" % (k, c, "{:,.0f}".format(q)) for k, c, q in rows[:8] if c >= 0.05)))
        r.section("B. the bucket's daily metrics")
        rows = defaultdict(dict)
        for st in ("StandardStorage", "IntelligentTieringFAStorage", "StandardIAStorage", "AllStorageTypes"):
            m = "NumberOfObjects" if st == "AllStorageTypes" else "BucketSizeBytes"
            for p in cw.get_metric_statistics(Namespace="AWS/S3", MetricName=m, Dimensions=[{"Name": "BucketName", "Value": B.LIVE}, {"Name": "StorageType", "Value": st}],
                                              StartTime=now - timedelta(days=12), EndTime=now, Period=86400, Statistics=["Average"])["Datapoints"]:
                rows[p["Timestamp"].strftime("%Y-%m-%d")][st] = p["Average"]
        prev = None
        for d in sorted(rows):
            o = rows[d].get("AllStorageTypes")
            r.log("%s objects %s%s, standard %.1f GB" % (d, "{:,.0f}".format(o) if o else "not in yet", " (%+d)" % (o - prev) if o and prev else "", rows[d].get("StandardStorage", 0) / 2 ** 30))
            prev = o or prev
        r.section("C. who writes, by day (access logs, sampled)")
        lg = s3.get_bucket_logging(Bucket=B.LIVE).get("LoggingEnabled") or {}
        tb, tp = lg.get("TargetBucket"), lg.get("TargetPrefix") or ""
        got = {}
        with cf.ThreadPoolExecutor(max_workers=5) as ex:
            for day, n, x in ex.map(lambda d: day_writes(s3, tb, tp, d), DAYS):
                got[day] = x
                if not x:
                    r.warn("%s: no access logs" % day)
                    continue
                r.log("%s: %d log files, %d read (x%.0f): about %s writes" % (day, n, min(n, SAMPLE), x["f"], "{:,.0f}".format(sum(x["who"].values()))))
                for w, c in x["who"].most_common(14):
                    hrs = sorted(((h, v) for (ww, h), v in x["hours"].items() if ww == w), key=lambda t: -t[1])[:5]
                    r.log("  %-46s %9s  hours UTC %s" % (w, "{:,.0f}".format(c), ", ".join("%s:00 %s" % (h, "{:,.0f}".format(v)) for h, v in hrs)))
        r.section("D. new files or rewrites")
        for day in ("2026-12-22", "2026-12-23"):
            x = got.get(day)
            if not x:
                continue
            for g, c in x["folders"].most_common(22):
                v, med = new_or_rewrite(s3, x["keys"][g], day)
                r.log("%s %-34s %-52s %9s writes, %6.2f GB sent | sample of %d: %s; versions kept (median) %d" % (
                    day[5:], g[0][:34], g[1], "{:,.0f}".format(c), x["sizes"][g] / 2 ** 30, sum(v.values()), ", ".join("%s %d" % kv for kv in v.most_common()), med))
        r.section("E. the governor's record")
        try:
            st = json.loads(s3.get_object(Bucket=PRIVATE, Key="spend-governor/state.json")["Body"].read())
            sto = st.get("storage") or {}
            r.log("storage: %s" % json.dumps({k: sto.get(k) for k in ("day", "last", "warn_days", "trip_days", "versioning")}, default=str)[:900])
            for d, fns in sorted(((st.get("meter") or {}).get("daily") or {}).items())[-4:]:
                top = sorted(fns.items(), key=lambda kv: -kv[1][1])[:8]
                r.log("meter %s: %s" % (d, ", ".join("%s $%.2f (%s runs)" % (k, v[1], v[0]) for k, v in top)))
        except Exception as e:  # noqa: BLE001
            r.warn("governor state: %s" % type(e).__name__)
        r.ok("read-only; nothing changed")
    sys.exit(0)


if __name__ == "__main__":
    try:
        main()
    except Exception as e:  # noqa: BLE001
        print("probe could not run: %s" % type(e).__name__)
        raise
        sys.exit(1)

"""ops 7961 - read-only diagnosis of justhodl-signal-halflife timeouts: outcomes table size and shape, item sizes,
past runs' scanned counts, the last good document's counts."""
from pathlib import Path
import json
import sys
import time
from collections import Counter
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
FN = "justhodl-signal-halflife"
T = "justhodl-outcomes"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    ddb = boto3.client("dynamodb", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    with report("ops_7961_halflife_diag") as r:
        r.heading("ops 7961 - signal-halflife diagnosis")
        r.section("function")
        c = lam.get_function_configuration(FunctionName=FN)
        r.kv(memory=c.get("MemorySize"), timeout=c.get("Timeout"), modified=c.get("LastModified"),
             reserved=str(lam.get_function_concurrency(FunctionName=FN).get("ReservedConcurrentExecutions")))
        r.section("table")
        d = ddb.describe_table(TableName=T)["Table"]
        r.kv(items=d.get("ItemCount"), bytes=d.get("TableSizeBytes"),
             billing=(d.get("BillingModeSummary") or {}).get("BillingMode", "PROVISIONED"),
             rcu=(d.get("ProvisionedThroughput") or {}).get("ReadCapacityUnits"),
             keys=json.dumps(d.get("KeySchema")), gsis=json.dumps([g["IndexName"] for g in d.get("GlobalSecondaryIndexes", [])]),
             ttl=json.dumps(ddb.describe_time_to_live(TableName=T).get("TimeToLiveDescription")))
        r.log("attrs " + json.dumps(d.get("AttributeDefinitions")))
        for g in d.get("GlobalSecondaryIndexes", []):
            r.log("gsi %s %s proj=%s items=%s" % (g["IndexName"], json.dumps(g["KeySchema"]), g["Projection"].get("ProjectionType"), g.get("ItemCount")))
        r.section("sample pages (full items)")
        t0 = time.time()
        o = ddb.scan(TableName=T, Limit=1000, ReturnConsumedCapacity="TOTAL")
        items = o.get("Items", [])
        sizes = [len(json.dumps(i)) for i in items]
        r.kv(page_items=len(items), secs=round(time.time() - t0, 2), consumed=json.dumps(o.get("ConsumedCapacity")),
             avg_json=int(sum(sizes) / max(1, len(sizes))), max_json=max(sizes or [0]))
        kc = Counter(k for i in items for k in i)
        r.log("top-level keys: " + json.dumps(kc.most_common(40)))
        st = Counter((i.get("signal_type") or {}).get("S") for i in items)
        wk = Counter((i.get("window_key") or {}).get("S") for i in items)
        r.log("signal_type sample: " + json.dumps(st.most_common(15)))
        r.log("window_key sample: " + json.dumps(wk.most_common(15)))
        big = sorted(items, key=lambda i: -len(json.dumps(i)))[:1]
        for i in big:
            r.log("largest item shape: " + json.dumps({k: (list(v.keys())[0], len(json.dumps(v))) for k, v in i.items()})[:1500])
        if items:
            r.log("one item (trimmed): " + json.dumps(items[0])[:1500])
        r.section("projected scan speed (10 pages)")
        t0 = time.time()
        n, cap, lk = 0, 0.0, None
        for _ in range(10):
            kw = dict(TableName=T, ProjectionExpression="signal_type, window_key, #c, outcome.return_pct, logged_at",
                      ExpressionAttributeNames={"#c": "correct"}, ReturnConsumedCapacity="TOTAL")
            if lk:
                kw["ExclusiveStartKey"] = lk
            o = ddb.scan(**kw)
            n += len(o.get("Items", []))
            cap += (o.get("ConsumedCapacity") or {}).get("CapacityUnits", 0)
            lk = o.get("LastEvaluatedKey")
            if not lk:
                break
        r.kv(items=n, secs=round(time.time() - t0, 2), rcu=round(cap, 1), done=lk is None)
        r.section("past runs: scanned counts")
        try:
            kw = dict(logGroupName="/aws/lambda/" + FN, startTime=int((now - timedelta(days=60)).timestamp() * 1000),
                      filterPattern='?scanned ?hit_100k_cap ?"computed stats" ?REPORT')
            seen = 0
            while seen < 60:
                o = logs.filter_log_events(**kw)
                for e in o.get("events", []):
                    seen += 1
                    r.log(time.strftime("%m-%d %H:%M:%S", time.gmtime(e["timestamp"] / 1000)) + " " + e["message"][:230].strip())
                if not o.get("nextToken"):
                    break
                kw["nextToken"] = o["nextToken"]
        except Exception as exc:  # noqa: BLE001
            r.warn("logs: %s" % str(exc)[:200])
        r.section("last document")
        try:
            doc = json.loads(s3.get_object(Bucket=B, Key="data/signal-halflife.json")["Body"].read())
            r.kv(computed_at=doc.get("computed_at"), n_outcomes=doc.get("n_outcomes_scanned"), elapsed=doc.get("elapsed_seconds"),
                 summary=json.dumps(doc.get("summary")))
            r.log("top-level keys: " + json.dumps(list(doc.keys())))
            r.log("engine names: " + json.dumps(sorted((doc.get("engines") or {}).keys()))[:1500])
        except Exception as exc:  # noqa: BLE001
            r.warn("doc: %s" % str(exc)[:200])


if __name__ == "__main__":
    main()

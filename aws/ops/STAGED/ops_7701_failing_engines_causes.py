"""ops 7701 - READ-ONLY: find the hidden causes behind four failing engines (Dec 13).

1. cycle-clock / macro-nowcast hide their real exception ("Native ... publication failed"). This op reads the newest
   request status docs, then replays snapshot -> compile -> retain -> publish on the runner with real bucket reads and
   every write kept in memory (a shim client), and prints the traceback. Nothing is written to S3.
2. proven-alpha (512 MB) and morning-intelligence (1536 MB) both run out of memory/time from Dec 11: describe the two
   DynamoDB tables they scan (justhodl-signals, justhodl-outcomes) and count outcome rows checked in the last 7 days.
3. Ages of data/estimate-revisions.json, data/proven-alpha.json, the signal-genealogy outputs and the source sizes.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import io
import sys
import time
import traceback

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
REGION = "us-east-1"
BUCKET = "justhodl-dashboard-live"


class Shim:
    """Real reads, in-memory writes."""

    def __init__(self, real):
        self.real, self.mem, self.puts = real, {}, []

    def get_object(self, Bucket, Key, **kw):
        if Key in self.mem:
            return {"Body": io.BytesIO(self.mem[Key]), "ETag": '"mem"'}
        return self.real.get_object(Bucket=Bucket, Key=Key, **kw)

    def put_object(self, **kw):
        body = kw["Body"]
        self.mem[kw["Key"]] = body if isinstance(body, bytes) else str(body).encode()
        self.puts.append(kw["Key"])
        return {"ETag": '"mem"'}


def replay_engine(r, s3, folder, store_name):
    src = ROOT / "aws" / "lambdas" / folder / "source"
    for p in (str(ROOT / "aws" / "shared"), str(src)):
        if p not in sys.path:
            sys.path.insert(0, p)
    import importlib
    store = importlib.import_module(store_name)
    model = store.model
    r.log("%s PREFIX=%s CURRENT=%s" % (folder, store.PREFIX, store.CURRENT))
    for key in store.SOURCES:
        try:
            h = s3.head_object(Bucket=BUCKET, Key=key)
            r.log("source %s %d bytes, modified %s" % (key, h["ContentLength"], h["LastModified"].isoformat()))
        except Exception as exc:  # noqa: BLE001
            r.log("source %s: %s" % (key, type(exc).__name__))
    # newest request docs
    try:
        objs = []
        kw = {"Bucket": BUCKET, "Prefix": store.PREFIX + "requests/"}
        while True:
            page = s3.list_objects_v2(**kw)
            objs += page.get("Contents") or []
            if not page.get("IsTruncated"):
                break
            kw["ContinuationToken"] = page["NextContinuationToken"]
        objs.sort(key=lambda o: o["LastModified"], reverse=True)
        for o in objs[:6]:
            doc = s3.get_object(Bucket=BUCKET, Key=o["Key"])["Body"].read()[:600].decode("utf-8", "replace")
            r.log("request %s %s: %s" % (o["LastModified"].isoformat(), o["Key"][-12:], doc.replace("\n", " ")))
    except Exception as exc:  # noqa: BLE001
        r.warn("requests list: %s" % exc)
    shim = Shim(s3)
    phase = "snapshot"
    t = time.time()
    try:
        macro = store.snapshot(shim, BUCKET, store.SOURCES[0])
        legacy = {}
        for key in store.SOURCES[1:]:
            try:
                legacy[key] = store.snapshot(shim, BUCKET, key)
            except Exception as exc:  # noqa: BLE001
                if not store.missing(exc):
                    raise
                legacy[key] = None
        contract = "cycle-native-inputs.v1" if "cycle" in store_name else "nowcast-native-inputs.v1"
        inputs = {"contract": contract, "macro": macro, "legacy": legacy, "generated_at": store.now()}
        phase = "compile"
        output = store.compile_output(inputs, store.reader(shim, BUCKET))
        r.log("compile ok in %.1fs: generated_at=%s quality=%s" % (time.time() - t, output.get("generated_at"),
                                                                  str(output.get("quality"))[:300]))
        phase = "retained_replay"
        ref = store.retain(shim, BUCKET, inputs, output)
        phase = "publish"
        published = store.publish(shim, BUCKET, {**output, "replay": ref})
        r.ok("%s full replay ok on the runner; publish would return %s (writes kept in memory: %d)" % (folder, published, len(shim.puts)))
    except Exception:  # noqa: BLE001
        r.fail("%s failed in phase %s after %.1fs:" % (folder, phase, time.time() - t))
        for line in traceback.format_exc().splitlines()[-25:]:
            r.log("    " + line[:400])


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report

    cfg = Config(retries={"max_attempts": 8, "mode": "adaptive"}, connect_timeout=10, read_timeout=120)
    s3 = boto3.client("s3", region_name=REGION, config=cfg)
    ddb = boto3.client("dynamodb", region_name=REGION, config=cfg)
    with report("ops_7701_failing_engines_causes") as r:
        r.heading("ops 7701 - hidden causes for cycle-clock, macro-nowcast, proven-alpha, morning-intelligence (read-only)")
        r.section("cycle-clock replay on the runner")
        replay_engine(r, s3, "justhodl-cycle-clock", "cycle_research_store")
        r.section("macro-nowcast replay on the runner")
        replay_engine(r, s3, "justhodl-macro-nowcast", "nowcast_research_store")

        r.section("DynamoDB tables scanned by proven-alpha and morning-intelligence")
        for table in ("justhodl-signals", "justhodl-outcomes"):
            try:
                d = ddb.describe_table(TableName=table)["Table"]
                r.kv(table=table, items=d.get("ItemCount"), bytes=d.get("TableSizeBytes"),
                     billing=(d.get("BillingModeSummary") or {}).get("BillingMode", "PROVISIONED"),
                     rcu=(d.get("ProvisionedThroughput") or {}).get("ReadCapacityUnits"))
                r.log("%s: %s items, %.1f MB" % (table, d.get("ItemCount"), (d.get("TableSizeBytes") or 0) / 1e6))
            except Exception as exc:  # noqa: BLE001
                r.warn("%s: %s" % (table, exc))
        cutoff = (datetime.now(timezone.utc) - timedelta(days=7)).isoformat()
        t, n, scanned, pages, by_day = time.time(), 0, 0, 0, {}
        kw = {"TableName": "justhodl-outcomes", "FilterExpression": "checked_at >= :c",
              "ExpressionAttributeValues": {":c": {"S": cutoff}}, "ProjectionExpression": "checked_at"}
        while time.time() - t < 240:
            page = ddb.scan(**kw)
            pages += 1
            scanned += page.get("ScannedCount", 0)
            for it in page.get("Items") or []:
                n += 1
                d = it.get("checked_at", {}).get("S", "")[:10]
                by_day[d] = by_day.get(d, 0) + 1
            if "LastEvaluatedKey" not in page:
                break
            kw["ExclusiveStartKey"] = page["LastEvaluatedKey"]
        r.log("justhodl-outcomes: %d rows checked since %s, %d scanned in %d pages, %.0fs, complete=%s"
              % (n, cutoff[:10], scanned, pages, time.time() - t, "ExclusiveStartKey" not in kw or "LastEvaluatedKey" not in page))
        r.log("by day: %s" % sorted(by_day.items()))
        # signals: rows with outcomes and logged per day (sample: first 240 s)
        t, rows, graded, sizes, pages = time.time(), 0, 0, 0, 0
        kw = {"TableName": "justhodl-signals", "ProjectionExpression": "logged_at,outcomes", "ReturnConsumedCapacity": "TOTAL"}
        cap = 0.0
        while time.time() - t < 200:
            page = ddb.scan(**kw)
            pages += 1
            cap += (page.get("ConsumedCapacity") or {}).get("CapacityUnits", 0)
            for it in page.get("Items") or []:
                rows += 1
                o = it.get("outcomes", {}).get("M")
                if o:
                    graded += 1
                    sizes += len(o)
            if "LastEvaluatedKey" not in page:
                break
            kw["ExclusiveStartKey"] = page["LastEvaluatedKey"]
        r.log("justhodl-signals (projection logged_at,outcomes): %d rows, %d with outcomes (%d windows), %d pages, %.0f RCU, %.0fs, complete=%s"
              % (rows, graded, sizes, pages, cap, time.time() - t, "LastEvaluatedKey" not in page))

        r.section("output ages")
        for key in ("data/estimate-revisions.json", "data/proven-alpha.json", "data/cycle-clock.json", "data/macro-nowcast.json",
                    "data/signal-genealogy.json", "learning/morning_run_log.json", "data/portfolio-snapshot.json"):
            try:
                h = s3.head_object(Bucket=BUCKET, Key=key)
                age = (datetime.now(timezone.utc) - h["LastModified"]).total_seconds() / 3600
                r.log("%s %d bytes, %.1f h old" % (key, h["ContentLength"], age))
            except Exception as exc:  # noqa: BLE001
                r.log("%s: %s" % (key, type(exc).__name__))
        g = s3.list_objects_v2(Bucket=BUCKET, Prefix="data/signal-genealogy", MaxKeys=50).get("Contents") or []
        for o in sorted(g, key=lambda o: o["LastModified"], reverse=True)[:12]:
            r.log("genealogy %s %d bytes %s" % (o["Key"], o["Size"], o["LastModified"].isoformat()))


if __name__ == "__main__":
    main()

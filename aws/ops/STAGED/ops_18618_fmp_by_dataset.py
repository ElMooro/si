"""ops 18618 - READ-ONLY: the walker's daily load by dataset (two stored states held against each other), the raw size of every file the bulk bank fetches, and the live asks each engine still sent
past the banks on Dec 30-31. No FMP request. Sealed."""
from collections import defaultdict
from datetime import datetime, timezone, timedelta
from pathlib import Path
import base64
import concurrent.futures as cf
import gzip
import json
import re
import struct
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
LIVE = "justhodl-dashboard-live"


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import sealed_report
    cfg = Config(retries={"max_attempts": 12, "mode": "adaptive"}, max_pool_connections=40)
    s3, logs = boto3.client("s3", config=cfg, region_name="us-east-1"), boto3.client("logs", config=cfg, region_name="us-east-1")
    OUT = {}
    with report("ops_18618_fmp_by_dataset") as r:
        r.heading("ops 18618 - FMP load by dataset")
        k = "data/warm/fmp/_state/state.json"
        vs = sorted((v for p in s3.get_paginator("list_object_versions").paginate(Bucket=LIVE, Prefix=k) for v in p.get("Versions", []) if v["Key"] == k), key=lambda v: v["LastModified"])
        st = []
        for v in vs[-12:]:
            d = json.loads(s3.get_object(Bucket=LIVE, Key=k, VersionId=v["VersionId"])["Body"].read())
            st.append((str(v["LastModified"])[:16], (d.get("last_run") or {}).get("finished_at"), {n: [x.get("bytes", 0), x.get("ok", 0), x.get("empty", 0), x.get("fail", 0)] for n, x in d["datasets"].items()}))
        OUT["walker"] = st

        def raw(key):
            n = int(s3.head_object(Bucket=LIVE, Key=key)["ContentLength"])
            return key, n, struct.unpack("<I", s3.get_object(Bucket=LIVE, Key=key, Range="bytes=%d-%d" % (n - 4, n - 1))["Body"].read())[0]
        cut = datetime.now(timezone.utc) - timedelta(hours=6)
        new = [o["Key"] for p in s3.get_paginator("list_objects_v2").paginate(Bucket=LIVE, Prefix="data/warm/fmp-bank/") for o in p.get("Contents", []) if o["LastModified"] > cut and o["Key"].endswith(".gz") and "/latest" not in o["Key"]]
        with cf.ThreadPoolExecutor(16) as ex:
            OUT["bank"] = sorted(ex.map(raw, new), key=lambda x: -x[2])
        # the walker's own day folders: raw size of everything written today under each dataset, lists included
        day = "2026-12-31"
        by = defaultdict(lambda: [0, 0])
        for ds in ("all-industry-classification", "shares-float-all", "cik-list", "delisted-companies", "latest-financial-statements"):
            ks = [o["Key"] for p in s3.get_paginator("list_objects_v2").paginate(Bucket=LIVE, Prefix="data/warm/fmp/%s/%s/" % (ds, day)) for o in p.get("Contents", [])]
            with cf.ThreadPoolExecutor(16) as ex:
                for _, a, b in ex.map(raw, ks):
                    by[ds][0] += 1
                    by[ds][1] += b
        OUT["pages"] = by
        OUT["latest"] = {}
        for p in s3.get_paginator("list_objects_v2").paginate(Bucket=LIVE, Prefix="data/warm/fmp/", Delimiter="/"):
            for c in p.get("CommonPrefixes", []):
                try:
                    OUT["latest"][c["Prefix"][14:-1]] = raw(c["Prefix"] + "latest.json.gz")[2]
                except Exception:  # noqa: BLE001
                    pass
        # last whole counter line of each engine's invocation
        names = json.loads(s3.get_object(Bucket=LIVE, Key="data/_none.json")["Body"].read()) if False else None
        cen = {}
        groups = [g["logGroupName"] for p in logs.get_paginator("describe_log_groups").paginate(logGroupNamePrefix="/aws/lambda/") for g in p["logGroups"]]
        have = {p.name for p in (ROOT / "aws/lambdas").iterdir() if any("fmp_bankfirst" in q.read_text("utf-8", "replace") for q in p.glob("source/*.py"))}
        since = int((datetime(2026, 12, 31, 1, tzinfo=timezone.utc)).timestamp() * 1000)
        until = int((datetime(2027, 1, 1, 1, tzinfo=timezone.utc)).timestamp() * 1000)

        def lines(g):
            best = {}
            try:
                for p in logs.get_paginator("filter_log_events").paginate(logGroupName=g, startTime=since, endTime=until, filterPattern='"[fmp-bankfirst]"', PaginationConfig={"MaxItems": 600}):
                    for e in p["events"]:
                        m = re.search(r"hits=(\d+) own=\d+ stale=(\d+) misses=(\d+) unshaped=(\d+) passthrough=(\d+) bypassed=(\d+)", e["message"])
                        if m:
                            v = list(map(int, m.groups()))
                            if sum(v) >= sum(best.get(e["logStreamName"], [0])):
                                best[e["logStreamName"]] = v
            except Exception:  # noqa: BLE001
                return g, None
            return g, [sum(x) for x in zip(*best.values())] if best else None
        with cf.ThreadPoolExecutor(8) as ex:
            OUT["asks"] = {g[12:]: v for g, v in ex.map(lines, [g for g in groups if g[12:] in have]) if v}
        r.log("walker states %d, bank files %d, engines with counters %d of %d" % (len(st), len(OUT["bank"]), len(OUT["asks"]), len(have)))
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(OUT, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        r.ok("read")


if __name__ == "__main__":
    raise SystemExit(main())

"""ops 18619 - READ-ONLY: the raw size of what the walker fetches per symbol in each rotating dataset (a sample of stored files x the symbols asked last night). No FMP request. Sealed."""
from pathlib import Path
import base64
import concurrent.futures as cf
import gzip
import json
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
    s3 = boto3.client("s3", config=Config(retries={"max_attempts": 12, "mode": "adaptive"}, max_pool_connections=40), region_name="us-east-1")
    OUT = {}
    with report("ops_18619_fmp_walker_sizes") as r:
        r.heading("ops 18619 - what the walker fetches per symbol")
        d = json.loads(s3.get_object(Bucket=LIVE, Key="data/warm/fmp/_state/state.json")["Body"].read())
        run = (d.get("last_run") or {}).get("datasets") or {}

        def raw(o):
            key, n = o
            return struct.unpack("<I", s3.get_object(Bucket=LIVE, Key=key, Range="bytes=%d-%d" % (n - 4, n - 1))["Body"].read())[0]
        names = sorted({p["Prefix"][14:-1] for pg in s3.get_paginator("list_objects_v2").paginate(Bucket=LIVE, Prefix="data/warm/fmp/", Delimiter="/") for p in pg.get("CommonPrefixes", [])})
        for n in names:
            objs = []
            for i, pg in enumerate(s3.get_paginator("list_objects_v2").paginate(Bucket=LIVE, Prefix="data/warm/fmp/%s/" % n)):
                objs += [(o["Key"], o["Size"]) for o in pg.get("Contents", [])]
                if i > 3:
                    break
            if not objs:
                continue
            pick = objs[::max(1, len(objs) // 60)][:60]
            with cf.ThreadPoolExecutor(24) as ex:
                x = sorted(ex.map(raw, pick))
            OUT[n] = {"files_seen": len(objs), "mean": sum(x) / len(x), "max": x[-1], "asked": (run.get(n) or {}).get("entities"), "newest": max(k for k, _ in objs)[-40:]}
        OUT["_run"] = run
        r.log("datasets %d" % len(OUT))
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(OUT, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        r.ok("read")


if __name__ == "__main__":
    raise SystemExit(main())

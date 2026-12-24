"""ops 17220 - READ-ONLY: what the leaked key of the old user OPENBB read from the live bucket on Dec 3 and 4 2026 (IAM's own record says it was in use then).
Reads the bucket's own access log for those hours in random order for up to nine minutes and says how much of it was read.  The matching log lines are kept in the
private ops bucket, because the log itself expires after 30 days.  Findings are sealed; the public part holds counts only."""
from collections import Counter
from pathlib import Path
import base64
import concurrent.futures as cf
import gzip
import json
import random
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
LIVE, PRIVATE = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
HOURS = ["2026-12-03-%02d" % h for h in range(20, 24)] + ["2026-12-04-%02d" % h for h in range(0, 16)]


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import sealed_report
    s3 = boto3.client("s3", region_name="us-east-1", config=Config(retries={"max_attempts": 8, "mode": "adaptive"}, max_pool_connections=96))
    with report("ops_17220_leaked_key_trail") as r:
        r.heading("ops 17220 - the leaked key's trail in the bucket's log (read only)")
        logged = {}
        for b in s3.list_buckets()["Buckets"]:
            try:
                le = s3.get_bucket_logging(Bucket=b["Name"]).get("LoggingEnabled")
                if le:
                    logged[b["Name"]] = le
            except Exception:  # noqa: BLE001
                pass
        lg = logged[LIVE]
        bucket, base = lg["TargetBucket"], lg["TargetPrefix"]
        root = "%s857687956942/us-east-1/%s/" % (base, LIVE)

        def ls(h):
            y, m, d, hh = h.split("-")
            out = []
            for pre in ("%s%s/%s/%s/%s" % (root, y, m, d, h),):
                for pg in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=pre):
                    out += [o["Key"] for o in pg.get("Contents", [])]
            return out
        with cf.ThreadPoolExecutor(20) as ex:
            files = [k for x in ex.map(ls, HOURS) for k in x]
        random.seed(7)
        random.shuffle(files)
        end, hits, read, who = time.time() + 540, [], 0, Counter()

        def one(k):
            if time.time() > end:
                return None
            t = s3.get_object(Bucket=bucket, Key=k)["Body"].read().decode("utf-8", "replace")
            return [x for x in t.splitlines() if "OPENBB" in x], Counter(m.group(1) for m in re.finditer(r"\] \S+ (\S+) ", t) if m.group(1).startswith("arn:"))
        with cf.ThreadPoolExecutor(96) as ex:
            for got in ex.map(one, files):
                if got is not None:
                    read += 1
                    hits += got[0]
                    who.update({k.split("/")[1] if "/" in k else k: v for k, v in got[1].items()})
        r.log("log files in those hours: %d, read: %d, lines of the leaked key: %d" % (len(files), read, len(hits)))
        if hits:
            s3.put_object(Bucket=PRIVATE, Key="evidence/openbb-key-2026-12-03/live-bucket-log-lines.gz", Body=gzip.compress("\n".join(hits).encode()), ServerSideEncryption="AES256")
            r.log("lines kept in the private bucket")
        out = {"logged": sorted(logged), "files": len(files), "read": read, "hits": len(hits), "lines": hits[:400], "who": who.most_common(40),
               "ops": Counter(re.sub(r"^.*?\] \S+ \S+ \S+ (\S+) .*$", r"\1", x) for x in hits).most_common(20), "ips": Counter(re.sub(r"^.*?\] (\S+) .*$", r"\1", x) for x in hits).most_common(20)}
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(out, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        r.ok("read")


if __name__ == "__main__":
    main()

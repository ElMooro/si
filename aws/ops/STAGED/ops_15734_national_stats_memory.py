#!/usr/bin/env python3
"""ops 15734 (second use) - which publisher takes the memory: the log of the run that was killed, then the big ones read again one at a time."""
import base64
import gzip
import json
import sys
import time
from pathlib import Path

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws/ops"))
from ops_report import report  # noqa: E402

FN = "justhodl-national-stats"


def main():
    logs = boto3.client("logs", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=900, retries={"max_attempts": 0}))
    with report("ops_15734_national_stats_memory") as r:
        import io
        import urllib.request
        import zipfile
        want, t0 = (ROOT / "aws/lambdas/justhodl-national-stats/source/lambda_function.py").read_bytes(), time.time()
        while True:                                                            # the live code must be this commit's
            g = lam.get_function(FunctionName=FN)
            z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(g["Code"]["Location"], timeout=60).read()))
            if g["Configuration"].get("LastUpdateStatus") == "Successful" and z.read("lambda_function.py") == want:
                break
            if time.time() - t0 > 1700:
                sys.exit("not deployed yet")
            time.sleep(20)
        t0 = time.time()
        heavy = [p["slug"] for p in json.loads((ROOT / "aws/lambdas/justhodl-national-stats/source/ns_plans.json").read_text())["publishers"]]   # a whole ordinary day
        x = lam.invoke(FunctionName=FN, LogType="Tail", Payload=json.dumps({"only": heavy}).encode())
        tail = base64.b64decode(x.get("LogResult") or "").decode("utf-8", "replace")
        out = x["Payload"].read()[:600]
        r.log("%.0fs %s | %s" % (time.time() - t0, out, tail[tail.find("REPORT"):][50:210].replace("\t", " ")))
        for line in tail.splitlines():
            if "memory now" in line:
                r.log(line[-120:])
        b = boto3.client("s3", region_name="us-east-1").get_object(Bucket="justhodl-dashboard-live", Key="data/national-stats.json")["Body"].read()
        d = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
        r.log("%s live of %s, %s series, %s readings" % (d["publishers_live"], d["publishers_planned"], d["series"], d["observations"]))
        for p in d["publishers"]:
            if p.get("tables_failed") or p.get("tables_left"):
                r.log("%s failed %s left %s %s" % (p["slug"], p.get("tables_failed"), p.get("tables_left"), str(p.get("errors"))[:200]))
        r.ok("done")


if __name__ == "__main__":
    main()

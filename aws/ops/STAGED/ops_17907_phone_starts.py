#!/usr/bin/env python3
"""ops 17907 - when was the installed phone app started, and did it fetch its update? Read only: the feed engine's own run times
and the newest pieces of the bucket's access log for data/desktop/phone/. The findings leave encrypted."""
import base64
import concurrent.futures as cf
import gzip
import json
import re
import subprocess
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
LIVE = "justhodl-dashboard-live"
LINE = re.compile(r'^\S+ \S+ \[([^\]]+)\] (\S+) (\S+) \S+ (\S+) (\S+) (?:"[^"]*"|-) (\S+) \S+ (\S+) (\S+) \S+ \S+ ("[^"]*"|-) ("[^"]*"|-)')


def runs(boto3):
    lg, out, tok = boto3.client("logs", region_name="us-east-1"), [], None
    since = int((time.time() - 2.2 * 3600) * 1000)
    for _ in range(30):
        a = lg.filter_log_events(logGroupName="/aws/lambda/justhodl-community", startTime=since, **({"nextToken": tok} if tok else {}))
        out += [[datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%H:%M:%S"), e["message"].strip()[:160]] for e in a["events"] if not e["message"].startswith(("START", "END", "INIT"))]
        tok = a.get("nextToken")
        if not tok:
            break
    m = boto3.client("cloudwatch", region_name="us-east-1").get_metric_statistics(Namespace="AWS/Lambda", MetricName="Invocations", Dimensions=[{"Name": "FunctionName", "Value": "justhodl-community"}], StartTime=datetime.now(timezone.utc) - timedelta(hours=3), EndTime=datetime.now(timezone.utc), Period=60, Statistics=["Sum"])["Datapoints"]
    return out + [["m", x["Timestamp"].strftime("%H:%M") + " " + str(int(x["Sum"]))] for x in sorted(m, key=lambda x: x["Timestamp"])]


def bucket(boto3):
    from botocore.config import Config
    s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=64))
    lg = s3.get_bucket_logging(Bucket=LIVE)["LoggingEnabled"]
    now, keys = datetime.now(timezone.utc), []
    root = "%s857687956942/us-east-1/%s/%s/%s-00-00-00-" % (lg.get("TargetPrefix") or "", LIVE, now.strftime("%Y/%m/%d"), now.strftime("%Y-%m-%d"))

    def part(c):
        return [o["Key"] for p in s3.get_paginator("list_objects_v2").paginate(Bucket=lg["TargetBucket"], Prefix=root + c) for o in p.get("Contents", []) if o["LastModified"] > now - timedelta(minutes=125)]
    with cf.ThreadPoolExecutor(64) as ex:
        for l in ex.map(part, "0123456789ABCDEF"):
            keys += l
        rows, last = [], ""

        def one(k):
            m = [x.groups() for x in map(LINE.match, s3.get_object(Bucket=lg["TargetBucket"], Key=k)["Body"].read().decode("utf-8", "replace").splitlines()) if x]
            return max((x[0] for x in m), default=""), [x for x in m if "GET.OBJECT" in x[3] and ("desktop/phone" in x[4] or (x[2] == "-" and any(x[0][12:20] >= f and x[0][12:20] < t for f, t in (("01:16", "01:20"), ("02:40", "02:42"), ("02:44", "02:46"), ("02:50", "02:53")))))]
        for t, l in ex.map(one, keys):
            last = max(last, t)
            rows += l
    return {"files": len(keys), "until": last, "rows": sorted([x[0], x[2] != "-", x[4], x[5], x[6], x[9][:60], x[1].rsplit('.', 2)[0][-7:]] for x in rows)}


def main():
    import boto3
    got = {}
    for n, f in (("runs", runs), ("bucket", bucket)):
        try:
            got[n] = f(boto3)
        except Exception as e:
            got[n] = f"{type(e).__name__} {str(e)[:200]}"
    with tempfile.TemporaryDirectory() as d:
        a, b = Path(d) / "a", Path(d) / "b"
        a.write_bytes(gzip.compress(json.dumps(got).encode()))
        subprocess.run(["openssl", "cms", "-encrypt", "-binary", "-aes-256-cbc", "-outform", "DER", "-in", str(a), "-out", str(b), str(ROOT / "mobile" / "test" / "pictures.pem")], check=True)
        print("sealed notes " + base64.b64encode(b.read_bytes()).decode())


if __name__ == "__main__":
    main()

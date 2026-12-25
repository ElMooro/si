"""ops 17230 - READ-ONLY, after 17229: which symbols and which page kept the symbol engine busy from 10:57 to 14:07 UTC on 2026-12-25. (1) the bucket's own
access log for the engine's reads and writes (the files say which symbols), (2) Cloudflare's own groups for the site's pages and the data proxy in those hours
(program, country, page; never an address), (3) the engine's other log lines. Nothing is changed. Sealed."""
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import concurrent.futures as cf
import gzip
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
CF, LIVE, FN = "https://api.cloudflare.com/client/v4", "justhodl-dashboard-live", "justhodl-symdir"
LINE = re.compile(r'^\S+ \S+ \[([^\]]+)\] (\S+) (\S+) \S+ (\S+) (\S+) (?:"[^"]*"|-) (\S+) \S+ (\S+) (\S+) (\S+) (\S+) ("[^"]*"|-) ("[^"]*"|-)')
A, B = datetime(2026, 12, 25, 10, 50, tzinfo=timezone.utc), datetime(2026, 12, 25, 14, 15, tzinfo=timezone.utc)


def call(path, body=None):
    h = {"Authorization": "Bearer " + os.environ["CLOUDFLARE_API_TOKEN"], "Content-Type": "application/json", "User-Agent": "justhodl-ops"}
    try:
        with urllib.request.urlopen(urllib.request.Request(CF + path, data=json.dumps(body).encode() if body else None, headers=h), timeout=40) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError as e:
        return json.loads(e.read() or b"{}")


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import sealed_report
    s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=64))
    logs, OUT = boto3.client("logs", region_name="us-east-1"), {}

    def do(k, f):
        try:
            OUT[k] = f()
        except Exception as e:  # noqa: BLE001
            OUT[k] = "%s: %s" % (type(e).__name__, str(e)[:240])

    def bucket():
        lg = s3.get_bucket_logging(Bucket=LIVE)["LoggingEnabled"]
        root = "%s857687956942/us-east-1/%s/2026/12/25/" % (lg.get("TargetPrefix") or "", LIVE)
        keys = [o["Key"] for p in s3.get_paginator("list_objects_v2").paginate(Bucket=lg["TargetBucket"], Prefix=root) for o in p.get("Contents", []) if A <= o["LastModified"] <= B + timedelta(hours=1)]
        import random
        random.Random(7).shuffle(keys)
        end, rows, read, others = time.time() + 240, [], [0], Counter()

        def one(k):
            if time.time() > end:
                return []
            read[0] += 1
            out = []
            for m in map(LINE.match, s3.get_object(Bucket=lg["TargetBucket"], Key=k)["Body"].read().decode("utf-8", "replace").splitlines()):
                if m and m.group(3).endswith("/" + FN):
                    out.append((m.group(1)[12:20], m.group(4), m.group(5), m.group(6), m.group(9)))
            return out
        with cf.ThreadPoolExecutor(60) as ex:
            for r in ex.map(one, keys):
                rows += r
        rows.sort()
        fold = Counter((h[:4] + "0", op, "/".join(k.split("/")[:4]) if k.count("/") > 3 else k.rsplit("/", 1)[0]) for h, op, k, c, s in rows)
        return {"files": len(keys), "read": read[0], "rows": len(rows), "folders": [[*k, n] for k, n in fold.most_common(400)],
                "keys": Counter(k for h, op, k, c, s in rows).most_common(300), "sample": rows[:: max(1, len(rows) // 6000)][:6000]}
    names = "clientRequestPath userAgent clientCountryName clientRequestHTTPHost"

    def cloud():
        out, z = {}, call("/zones?name=justhodl.ai")["result"][0]
        t = 'datetime_geq:"%s",datetime_leq:"%s"' % (A.strftime("%Y-%m-%dT%H:%M:%SZ"), B.strftime("%Y-%m-%dT%H:%M:%SZ"))
        for n, dims, more in (("pages", names + " datetimeHour", ',edgeResponseContentTypeName:"html"'), ("agents", "userAgent clientCountryName clientASNDescription datetimeHour", ""), ("busy", "datetimeFiveMinutes userAgent", ""),
                              ("paths", "clientRequestPath userAgent", "")):
            j = call("/graphql", {"query": 'query{viewer{zones(filter:{zoneTag:"%s"}){httpRequestsAdaptiveGroups(limit:2000,orderBy:[count_DESC],filter:{%s%s}){count dimensions{%s}}}}}' % (z["id"], t, more, dims)})
            g = (((j.get("data") or {}).get("viewer") or {}).get("zones") or [{}])[0].get("httpRequestsAdaptiveGroups")
            out[n] = [[x["count"], x["dimensions"]] for x in g] if g is not None else [e.get("message") for e in j.get("errors") or []]
        j = call("/graphql", {"query": 'query{viewer{accounts(filter:{accountTag:"%s"}){workersInvocationsAdaptive(limit:3000,orderBy:[datetimeFiveMinutes_ASC],filter:{%s}){sum{requests subrequests errors} dimensions{scriptName datetimeFiveMinutes status}}}}}' % (z["account"]["id"], t)})
        g = (((j.get("data") or {}).get("viewer") or {}).get("accounts") or [{}])[0].get("workersInvocationsAdaptive")
        out["workers"] = [[x["sum"], x["dimensions"]] for x in g] if g is not None else [e.get("message") for e in j.get("errors") or []]
        return out

    def lines(text):
        i = logs.start_query(logGroupName="/aws/lambda/" + FN, startTime=int(A.timestamp()), endTime=int(B.timestamp()), queryString=text, limit=1000)["queryId"]
        for _ in range(90):
            r = logs.get_query_results(queryId=i)
            if r["status"] in ("Complete", "Failed", "Cancelled", "Timeout"):
                break
            time.sleep(1)
        return [{x["field"]: x["value"][:300] for x in row if x["field"] != "@ptr"} for row in r["results"]]
    with report("ops_17230_symdir_who_asked") as r:
        r.heading("ops 17230 - which symbols and which page kept the symbol engine busy (read only)")
        do("cloudflare", cloud)
        do("other", lambda: lines(r"fields @timestamp, @message | filter @message not like /\[asked\]|START|END RequestId|REPORT|would be refused|INIT_START/ | sort @timestamp asc | limit 1000"))
        do("ended", lambda: lines(r"fields @timestamp, @message | filter @message like /Task timed out|Runtime exited|MemoryError|Error/ | sort @timestamp asc | limit 200"))
        do("bucket", bucket)
        r.log("sealed: %d parts" % len(OUT))
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(OUT, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        r.ok("read only")


if __name__ == "__main__":
    raise SystemExit(main())

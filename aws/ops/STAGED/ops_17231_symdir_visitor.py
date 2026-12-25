"""ops 17231 - READ-ONLY, after 17230: what kind of visitor loaded the chart about 800 times between 10:57 and 14:12 UTC on 2026-12-25 and asked for one ECB
series after another. From the bucket's own access log: the readers that name a program (browser name, the page they came from, the network's name), per five
minutes. Addresses are only used for the network's name and a count, never printed. Sealed."""
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import concurrent.futures as cf
import gzip
import ipaddress
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
LIVE = "justhodl-dashboard-live"
LINE = re.compile(r'^\S+ \S+ \[([^\]]+)\] (\S+) (\S+) \S+ (\S+) (\S+) (?:"[^"]*"|-) (\S+) \S+ (\S+) (\S+) (\S+) (\S+) ("[^"]*"|-) ("[^"]*"|-)')
A, B = datetime(2026, 12, 25, 10, 50, tzinfo=timezone.utc), datetime(2026, 12, 25, 14, 15, tzinfo=timezone.utc)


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
        import socket
        lg = s3.get_bucket_logging(Bucket=LIVE)["LoggingEnabled"]
        root = "%s857687956942/us-east-1/%s/2026/12/25/" % (lg.get("TargetPrefix") or "", LIVE)
        keys = [o["Key"] for p in s3.get_paginator("list_objects_v2").paginate(Bucket=lg["TargetBucket"], Prefix=root) for o in p.get("Contents", []) if A <= o["LastModified"] <= B + timedelta(hours=1)]
        end, read = time.time() + 260, [0]
        who, files, ips, five, sample = Counter(), Counter(), Counter(), Counter(), []

        def one(k):
            if time.time() > end:
                return []
            read[0] += 1
            return [m.groups() for m in map(LINE.match, s3.get_object(Bucket=lg["TargetBucket"], Key=k)["Body"].read().decode("utf-8", "replace").splitlines()) if m and m.group(3) == "-"]
        with cf.ThreadPoolExecutor(60) as ex:
            for rows in ex.map(one, keys):
                for at, ip, _q, op, key, code, sent, _s, _t, _u, ref, ua in rows:
                    ref = ref.strip('"').split("?")[0].split("#")[0][:90]
                    who[(ua.strip('"')[:170], ref, code)] += 1
                    five[(at[12:16] + "0", ua.strip('"')[:60])] += 1
                    ips[(ip, ua.strip('"')[:110])] += 1
                    files[(ua.strip('"')[:60], key[:90])] += 1
                    if "Mozilla" in ua and len(sample) < 1500:
                        sample.append((at[12:20], key[:120], ref, ua[-60:]))
        nets = []
        for url, pick in (("https://ip-ranges.amazonaws.com/ip-ranges.json", lambda j: [(x["ip_prefix"], "AWS " + x["region"]) for x in j["prefixes"]]),
                          ("https://api.github.com/meta", lambda j: [(x, "GitHub runner") for x in j["actions"] if ":" not in x])):
            try:
                with urllib.request.urlopen(url, timeout=20) as h:
                    nets += [(ipaddress.ip_network(c), n) for c, n in pick(json.loads(h.read()))]
            except Exception as e:  # noqa: BLE001
                OUT["nets_" + url[8:20]] = str(e)[:100]
        out = []
        for (ip, ua), n in ips.most_common(45):
            try:
                host = socket.gethostbyaddr(ip)[0]
            except Exception as e:  # noqa: BLE001
                host = type(e).__name__
            net = next((n for c, n in nets if ipaddress.ip_address(ip) in c), "-") if ":" not in ip else "v6"
            out.append([".".join(host.split(".")[-4:]), net, ua, n])
        return {"files": len(keys), "read": read[0], "who": [[*k, n] for k, n in who.most_common(150)], "five": [[*k, n] for k, n in sorted(five.items())][:2500], "nets": out, "keys": [[*k, n] for k, n in files.most_common(150)], "sample": sample}

    def tags():
        """The caller words the engines' own door noted (site and program only)."""
        o = {}
        for g in ("/aws/lambda/justhodl-provider-series", "/aws/lambda/justhodl-eia-series", "/aws/lambda/justhodl-regsho", "/aws/lambda/justhodl-tv-bars"):
            try:
                i = logs.start_query(logGroupName=g, startTime=int(A.timestamp()), endTime=int(B.timestamp()), queryString="filter @message like /would be refused/ | stats count() as n by substr(@message,0,150) as who | sort n desc | limit 20", limit=20)["queryId"]
                for _ in range(40):
                    r = logs.get_query_results(queryId=i)
                    if r["status"] == "Complete":
                        break
                    time.sleep(1)
                o[g] = [{x["field"]: x["value"] for x in row} for row in r["results"]]
            except Exception as e:  # noqa: BLE001
                o[g] = str(e)[:120]
        return o
    with report("ops_17231_symdir_visitor") as r:
        r.heading("ops 17231 - what kind of visitor kept the symbol engine busy (read only)")
        do("doors", tags)
        do("bucket", bucket)
        r.log("sealed: %d parts" % len(OUT))
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(OUT, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        r.ok("read only")


if __name__ == "__main__":
    raise SystemExit(main())

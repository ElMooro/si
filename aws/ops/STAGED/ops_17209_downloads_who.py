"""ops 17209 (Khalid 2026-12-24 13:54 UTC) - read only: who downloads from the public side of the bucket today, hour by hour, and what (sampled from the
access log, one of its 16 name parts).  Everything is sealed."""
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
import base64
import concurrent.futures as cf
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/lambdas/justhodl-spend-governor/source"):
    sys.path.insert(0, str(ROOT / p))
LIVE = "justhodl-dashboard-live"
LINE = re.compile(r'^\S+ \S+ \[([^\]]+)\] (\S+) (\S+) \S+ (\S+) (\S+) (?:"[^"]*"|-) (\S+) \S+ (\S+) (\S+) \S+ \S+ ("[^"]*"|-) ("[^"]*"|-)')


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import sealed_report
    import storage_writers as sw
    s3 = boto3.client("s3", region_name="us-east-1", config=Config(retries={"max_attempts": 8, "mode": "adaptive"}, max_pool_connections=32))
    now = datetime.now(timezone.utc)
    with report("ops_17209_downloads_who") as r:
        r.heading("ops 17209 - who downloads today (read only, sampled)")
        lg = s3.get_bucket_logging(Bucket=LIVE)["LoggingEnabled"]
        from datetime import timedelta
        keys = []
        for back in range(4):
            part, day = "5", (now - timedelta(days=back)).date().isoformat()
            prefix = "%s857687956942/us-east-1/%s/%s/%s-00-00-00-%s" % (lg.get("TargetPrefix") or "", LIVE, day.replace("-", "/"), day, part)
            for p in s3.get_paginator("list_objects_v2").paginate(Bucket=lg["TargetBucket"], Prefix=prefix):
                keys += [(o["Key"], o["Size"]) for o in p.get("Contents", [])]
        smp = sw.Sampler(2500)
        for k, n in keys:
            smp.add(k, n)
        by = {k: defaultdict(float) for k in ("day", "who_day", "who_key", "who_net", "hour", "key", "ua", "ref", "ip", "status", "kind")}
        cnt = defaultdict(float)

        def one(item):
            return item[1], s3.get_object(Bucket=lg["TargetBucket"], Key=item[0])["Body"].read().decode("utf-8", "replace")
        with cf.ThreadPoolExecutor(32) as ex:
            for w, text in ex.map(one, smp.picked()):
                for line in text.splitlines():
                    m = LINE.match(line)
                    if not m:
                        continue
                    ts, ip, req, op, key, code, sent, _size, ref, ua = m.groups()
                    kind = sw.writer_of(req)[0] if req != "-" else "public"
                    if kind == "role" or not sent.isdigit():
                        continue
                    gb = w * int(sent) * 16 / 1024 ** 3
                    who = "worker" if ref != '"-"' and ua == '"-"' else ("browser145" if "Chrome/145.0.0.0" in ua else ("urllib" if "urllib" in ua else (
                        "browser" if "Mozilla" in ua else ("runner" if kind == "user" else ua[:24]))))
                    by["day"][ts[:2]] += gb
                    by["who_day"][who + " " + ts[:2]] += gb
                    by["who_key"][who + " " + re.sub(r"\d{4}-\d\d-\d\d", "D", key)[:80]] += gb
                    by["who_net"][who + " " + ".".join(ip.split(".")[:2])] += gb
                    by["hour"][ts[:14]] += gb
                    by["kind"][kind] += gb
                    by["key"][re.sub(r"\d{4}-\d\d-\d\d", "D", key)[:90]] += gb
                    by["ua"][ua[:140]] += gb
                    by["ref"][ref[:90].split("?")[0]] += gb
                    by["ip"][ip] += gb
                    by["status"][code] += gb
                    cnt[ts[12:14]] += w * 16
        res = {k: sorted(((a, round(b, 3)) for a, b in v.items()), key=lambda x: -x[1])[:90] for k, v in by.items()}
        res.update(requests=dict(cnt), files=len(keys), ips=len(by["ip"]))
        cf_ = boto3.client("cloudfront")
        try:
            res["cloudfront"] = [[d["Id"], d["DomainName"], d["Enabled"], [o["DomainName"] for o in d["Origins"]["Items"]]] for d in cf_.list_distributions().get("DistributionList", {}).get("Items", [])]
        except Exception as e:  # noqa: BLE001
            res["cloudfront"] = type(e).__name__ + str(getattr(e, "response", {}).get("Error", {}).get("Code"))
        r.log("log files seen: %d" % len(keys))
        r.lines.append("<!-- SEALED")
        r.lines.append(sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(res, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()))
        r.lines.append("SEALED-END -->")
        r.ok("read")


if __name__ == "__main__":
    main()

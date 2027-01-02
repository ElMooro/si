"""ops 18608 - READ-ONLY: what left AWS since Dec 25 12:00 UTC, hour by hour: who, with which program, from which folder (the bucket's own access log, a sample of its files). Sealed."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import unquote
import base64
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/lambdas/justhodl-spend-governor/source"):
    sys.path.insert(0, str(ROOT / p))
import storage_writers as sw  # noqa: E402
LIVE, ACCOUNT, REGION = "justhodl-dashboard-live", "857687956942", "us-east-1"
LINE = re.compile(r'^\S+ \S+ \[([^\]]+)\] (\S+) (\S+) \S+ (\S+) (\S+) (?:"[^"]*"|-) (\S+) \S+ (\S+) (\S+) \S+ \S+ (?:"[^"]*"|-) "([^"]*)"')


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import sealed_report
    cfg = Config(retries={"max_attempts": 8, "mode": "standard"}, max_pool_connections=40)
    s3, OUT = boto3.client("s3", region_name=REGION, config=cfg), {}
    with report("ops_18608_downloads_since_the_lock") as r:
        r.heading("ops 18608 - what left AWS, hour by hour (read only)")
        lg = s3.get_bucket_logging(Bucket=LIVE)["LoggingEnabled"]
        hour, who, n = Counter(), Counter(), Counter()
        for day, hours in (("2026-12-25", range(12, 24)), ("2026-12-26", range(0, 10))):
            sampler = sw.Sampler(6000)
            head = "%s%s/%s/%s/%s/" % (lg.get("TargetPrefix") or "", ACCOUNT, REGION, LIVE, day.replace("-", "/"))
            keys = []
            for part in "0123456789ABCDEF":
                for page in s3.get_paginator("list_objects_v2").paginate(Bucket=lg["TargetBucket"], Prefix="%s%s-00-00-00-%s" % (head, day, part)):
                    keys += [(o["Key"], o["Size"]) for o in page.get("Contents") or []]
            OUT[day] = [len(keys)]
            for k in keys:
                sampler.add(*k)

            def one(item):
                return s3.get_object(Bucket=lg["TargetBucket"], Key=item[0])["Body"].read().decode("utf-8", "replace"), item[1]
            with ThreadPoolExecutor(32) as ex:
                for text, w in ex.map(one, sampler.picked()):
                    for line in text.splitlines():
                        m = LINE.match(line)
                        if not m:
                            continue
                        at, _ip, req, op, key, code, sent, _size, agent = m.groups()
                        h = int(at[12:14])
                        if h not in hours or not sent.isdigit():
                            continue
                        kind, name = sw.writer_of(req) if req != "-" else ("public", "public")
                        if kind == "role" and name.startswith("justhodl"):
                            continue
                        f = "/".join(unquote(unquote(key)).split("/")[:3])
                        gb = w * int(sent) / 1e9
                        hour[(day[8:], h, kind, name[:40])] += gb
                        who[(day[8:], kind, name[:40], agent[:110], f[:70])] += gb
                        n[(day[8:], kind, name[:40], agent[:110], f[:70])] += w
        OUT["hour"] = [[*k, round(v, 3)] for k, v in sorted(hour.items()) if v > 0.02]
        OUT["who"] = [[*k, round(v, 3), round(n[k])] for k, v in who.most_common(120)]
        r.log("counted %.1f GB in %d hours" % (sum(hour.values()), len({k[:2] for k in hour})))
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(OUT, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]


if __name__ == "__main__":
    raise SystemExit(main())

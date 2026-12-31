"""ops 18614 - READ-ONLY proof: the corrected reading on the very hour of the false alarm, the engine's own long reading and its time, what really left AWS on Dec 30 (63 GB billed), and
whether the page, its data and the stored files still answer to the app. Sealed."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import unquote
import base64
import gzip
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared", "aws/lambdas/justhodl-spend-governor/source"):
    sys.path.insert(0, str(ROOT / p))
import s3_live as sl  # noqa: E402
import storage_writers as sw  # noqa: E402
LIVE, ACCOUNT, REGION = "justhodl-dashboard-live", "857687956942", "us-east-1"
LINE = re.compile(r'^\S+ \S+ \[([^\]]+)\] (\S+) (\S+) \S+ (\S+) (\S+) (?:"[^"]*"|-) (\S+) \S+ (\S+) (\S+) \S+ \S+ (?:"[^"]*"|-) "([^"]*)"')


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import jh_pass
    import sealed_report
    s3 = boto3.client("s3", region_name=REGION, config=Config(retries={"max_attempts": 8, "mode": "standard"}, max_pool_connections=80))
    lam, OUT = boto3.client("lambda", region_name=REGION, config=Config(read_timeout=500, retries={"max_attempts": 0})), {}
    with report("ops_18614_downloads_read_twice") as r:
        r.heading("ops 18614 - the corrected reading (read only)")
        t1 = datetime(2026, 12, 31, 4, 37, 39, tzinfo=timezone.utc)
        OUT["quick"] = [sl.measure(s3, LIVE, t1 - timedelta(hours=1), t1, ACCOUNT, REGION, k=400, budget_s=100).get("gb_out") for _ in range(12)]
        OUT["whole"] = []
        for _ in range(3):
            t = time.monotonic()
            m = sl.measure(s3, LIVE, t1 - timedelta(hours=1), t1, ACCOUNT, REGION, k=6000, budget_s=170, workers=48, whole=True)
            OUT["whole"].append([m.get("ok"), m.get("reason"), m.get("gb_out"), m.get("log_files"), round(time.monotonic() - t, 1)])
        r.log("the hour of the alarm, quick: %s GB; whole: %s" % (OUT["quick"], OUT["whole"]))
        for _ in range(40):
            c = lam.get_function_configuration(FunctionName="justhodl-spend-backstop")
            if c["MemorySize"] == 1024 and c.get("LastUpdateStatus") != "InProgress":
                break
            time.sleep(15)
        OUT["engine"] = json.loads(lam.invoke(FunctionName="justhodl-spend-backstop", Payload=b'{"action":"whole"}')["Payload"].read())
        OUT["engine_look"] = json.loads(lam.invoke(FunctionName="justhodl-spend-backstop", Payload=b'{"action":"look"}')["Payload"].read())
        r.log("the engine itself (%d MB): %s | %s" % (c["MemorySize"], json.dumps(OUT["engine"]), OUT["engine_look"].get("notes")))
        for u in ("https://justhodl.ai/chart.html", "https://justhodl.ai/data/top-band.json", "https://justhodl.ai/data/market-map.json", "https://justhodl-dashboard-live.s3.amazonaws.com/data/top-band.json"):
            try:
                q = urllib.request.Request(u, headers=jh_pass.headers(u))
                with urllib.request.urlopen(q, timeout=60) as x:
                    r.log("%s answers %d, %d bytes" % (u, x.status, len(x.read())))
            except Exception as e:  # noqa: BLE001
                r.log("%s: %s" % (u, str(e)[:120]))
        lg = s3.get_bucket_logging(Bucket=LIVE)["LoggingEnabled"]
        day = "2026-12-30"
        head = "%s%s/%s/%s/%s/%s-00-00-00-" % (lg.get("TargetPrefix") or "", ACCOUNT, REGION, LIVE, day.replace("-", "/"), day)
        sam = sw.Sampler(40000)
        with ThreadPoolExecutor(48) as ex:
            for z in ex.map(lambda q: [(o["Key"], o["Size"]) for page in s3.get_paginator("list_objects_v2").paginate(Bucket=lg["TargetBucket"], Prefix=head + q) for o in page.get("Contents") or []],
                            [a + b for a in "0123456789ABCDEF" for b in "0123456789ABCDEF"]):
                for k in z:
                    sam.add(*k)
            hour, who, n = Counter(), Counter(), Counter()
            for text, w in ex.map(lambda i: (s3.get_object(Bucket=lg["TargetBucket"], Key=i[0])["Body"].read().decode("utf-8", "replace"), i[1]), sam.picked()):
                for line in text.splitlines():
                    m = LINE.match(line)
                    if not m or not m.group(7).isdigit():
                        continue
                    at, ip, req, op, key, code, sent, _s, agent = m.groups()
                    kind, name = sw.writer_of(req) if req != "-" else ("public", "public")
                    if kind == "role" or name.startswith("s3-replication"):
                        continue
                    gb = w * int(sent) / 1024 ** 3
                    f = "/".join(unquote(unquote(key)).split("/")[:3])[:70]
                    hour[(at[12:14], kind)] += gb
                    who[(kind, name[:30], re.sub(r"[\d.]+", "#", agent)[:60], f)] += gb
                    n[(kind, name[:30], re.sub(r"[\d.]+", "#", agent)[:60], f)] += w
        OUT["dec30"] = {"gb": round(sum(hour.values()), 1), "hour": [[*k, round(v, 2)] for k, v in sorted(hour.items()) if v > .3], "who": [[*k, round(v, 2), round(n[k])] for k, v in who.most_common(45)]}
        r.log("Dec 30: %.0f GB counted" % OUT["dec30"]["gb"])
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(OUT, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]


if __name__ == "__main__":
    raise SystemExit(main())

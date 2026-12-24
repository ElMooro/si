"""ops 17104 - READ-ONLY: what left the live bucket on Dec 21, 22 and 23 (S3 billed $3.45 of data out on Dec 22 against about
$1.30 on a usual day, half of what put S3 over its $10 line, governor issue #204). Access logs, sampled and scaled to the day:
bytes by kind of reader and by folder. Readers are named by kind (Cloudflare, a browser, the GitHub runner), never by address.
"""
from collections import Counter
from pathlib import Path
from urllib.parse import unquote
import concurrent.futures as cf
import importlib.util
import random
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
_spec = importlib.util.spec_from_file_location("ops6703", str(Path(__file__).resolve().parent / "ops_6703_banks_steady_cost.py"))
B = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(B)
SAMPLE = 6000


def kind(req, ua):
    if "assumed-role" in req:
        return None                       # an engine inside the region: no data-out fee
    if ":user/" in req:
        return "runner, signed"
    u = ua.lower()
    for k, n in (("headlesschrome", "browser check (headless)"), ("electron", "desktop app"), ("justhodl", "own script"), ("python", "python script"), ("curl", "curl"),
                 ("node", "node script"), ("mozilla", "browser")):
        if k in u:
            return n
    return "no name given (Cloudflare worker or other)" if ua in ("-", "") else "other: " + ua[:24]


def day_out(s3, tb, tp, day):
    base = "%s%s/%s/%s/%s/" % (tp, B.ACCOUNT, B.REGION, B.LIVE, day.replace("-", "/"))
    keys = [o["Key"] for p in s3.get_paginator("list_objects_v2").paginate(Bucket=tb, Prefix=base) for o in p.get("Contents", [])]
    random.seed(11)
    pick = random.sample(keys, min(SAMPLE, len(keys)))
    f = len(keys) / float(len(pick) or 1)
    who, fam, n = Counter(), Counter(), Counter()

    def read(k):
        try:
            return s3.get_object(Bucket=tb, Key=k)["Body"].read().decode("utf-8", "replace")
        except Exception:  # noqa: BLE001
            return ""
    with cf.ThreadPoolExecutor(max_workers=24) as ex:
        for text in ex.map(read, pick):
            for line in text.splitlines():
                m = B.LOG_RE.match(line)
                if not m or m.group(7) != "REST.GET.OBJECT" or not m.group(12).isdigit():
                    continue
                k = kind(m.group(5), m.group(17))
                if k:
                    b = f * int(m.group(12)) / 2 ** 30
                    who[k] += b
                    n[k] += f
                    fam[(k, B.family(unquote(m.group(8))))] += b
    return day, len(keys), who, n, fam


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name=B.REGION, config=Config(retries={"max_attempts": 8, "mode": "standard"}, read_timeout=60, max_pool_connections=80))
    with report("ops_17104_data_out_dec22") as r:
        r.heading("ops 17104 - what left the bucket on Dec 21-23 (read-only)")
        lg = s3.get_bucket_logging(Bucket=B.LIVE).get("LoggingEnabled") or {}
        with cf.ThreadPoolExecutor(max_workers=3) as ex:
            for day, k, who, n, fam in ex.map(lambda d: day_out(s3, lg.get("TargetBucket"), lg.get("TargetPrefix") or "", d), ["2026-12-21", "2026-12-22", "2026-12-23"]):
                r.section("%s (%d log files): about %.1f GB" % (day, k, sum(who.values())))
                for w, b in who.most_common(8):
                    r.log("%-44s %6.2f GB in %s reads" % (w, b, "{:,.0f}".format(n[w])))
                for (w, f), b in fam.most_common(12):
                    r.log("    %6.2f GB  %s  <- %s" % (b, f, w))
        r.ok("read-only; nothing changed")
    sys.exit(0)


if __name__ == "__main__":
    main()

"""ops 17201 - READ-ONLY: who writes to, reads from and pulls data out of the live bucket on ordinary days (Dec 20, 21, 23), from its
own access logs, sampled and scaled: writes per engine and folder, read requests per engine, data out per kind of reader and per
file (the fees behind S3's part of the bill). Readers are named by kind, never by address. Raw figures are sealed.
"""
from collections import Counter
from multiprocessing import Pool
from pathlib import Path
from urllib.parse import unquote
import base64
import concurrent.futures as cf
import gzip
import importlib.util
import json
import random
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))


def load(name):
    spec = importlib.util.spec_from_file_location(name[:9], str(Path(__file__).resolve().parent / name))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


B = load("ops_6703_banks_steady_cost.py")
OUT = load("ops_17104_data_out_dec22.py")
DAYS = ["2026-12-20", "2026-12-21", "2026-12-23"]
SAMPLE = 7500


def s3c():
    import boto3
    from botocore.config import Config
    return boto3.client("s3", region_name=B.REGION, config=Config(retries={"max_attempts": 8, "mode": "standard"}, read_timeout=60, max_pool_connections=60))


def one(job):
    tb, tp, day = job
    s3 = s3c()
    base = "%s%s/%s/%s/%s/" % (tp, B.ACCOUNT, B.REGION, B.LIVE, day.replace("-", "/"))
    keys = [o["Key"] for p in s3.get_paginator("list_objects_v2").paginate(Bucket=tb, Prefix=base) for o in p.get("Contents", [])]
    random.seed(17)
    pick = random.sample(keys, min(SAMPLE, len(keys)))
    f = len(keys) / float(len(pick) or 1)
    w, wf, g, ops, eg, egk, egn, st = (Counter() for _ in range(8))

    def read(k):
        try:
            return s3.get_object(Bucket=tb, Key=k)["Body"].read().decode("utf-8", "replace")
        except Exception:  # noqa: BLE001
            return ""
    with cf.ThreadPoolExecutor(32) as ex:
        for text in ex.map(read, pick):
            for line in text.splitlines():
                m = B.LOG_RE.match(line)
                if not m:
                    continue
                req, op, key, code, size, ua = m.group(5), m.group(7), unquote(m.group(8)), m.group(10), m.group(12), m.group(17)
                who = B.writer(req) if "assumed-role" in req or ":user/" in req else "outside: " + (OUT.kind(req, ua) or "?")
                ops[op] += f
                st[(op, code)] += f
                if op in B.WRITE_OPS and code.startswith("2"):
                    w[who] += f
                    wf[(who, B.family(key))] += f
                elif op.startswith(("REST.GET", "REST.HEAD")):
                    g[(who, op)] += f
                if op == "REST.GET.OBJECT" and size.isdigit() and "assumed-role" not in req:
                    b = f * int(size) / 2 ** 30
                    kind = OUT.kind(req, ua) or "?"
                    eg[kind] += b
                    egn[(kind, "%s" % ("bytes" if code == "206" else code))] += f
                    egk[(kind, key)] += b
    top = lambda c, n: [[list(k) if isinstance(k, tuple) else k, round(v, 3)] for k, v in c.most_common(n)]  # noqa: E731
    return {"day": day, "files": len(keys), "scale": round(f, 1), "writes": top(w, 60), "write_folders": top(wf, 90), "gets": top(g, 80), "ops": top(ops, 40),
            "status": top(st, 40), "out_gb": top(eg, 20), "out_reads": top(egn, 30), "out_files": top(egk, 120)}


def main():
    from ops_report import report
    import sealed_report
    with report("ops_17201_reads_and_writes") as r:
        r.heading("ops 17201 - reads, writes and data out of the live bucket on ordinary days (read-only)")
        lg = s3c().get_bucket_logging(Bucket=B.LIVE).get("LoggingEnabled") or {}
        with Pool(3) as p:
            res = p.map(one, [(lg.get("TargetBucket"), lg.get("TargetPrefix") or "", d) for d in DAYS])
        for x in res:
            r.log("%s: %s writes, %.1f GB out" % (x["day"], "{:,.0f}".format(sum(v for _, v in x["writes"])), sum(v for _, v in x["out_gb"])))
        r.lines.append("<!-- SEALED")
        r.lines.append(sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(res).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()))
        r.lines.append("SEALED-END -->")
        r.ok("read-only; nothing changed")


if __name__ == "__main__":
    main()

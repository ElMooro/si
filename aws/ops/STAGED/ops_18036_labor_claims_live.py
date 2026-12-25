#!/usr/bin/env python3
"""ops 18036 - weekly jobless claims from the Labor Department's open data service (Khalid, 2026-12-25: "I got my api key from
there").  Waits until the key is saved, runs justhodl-direct-sources once and sets the claims beside FRED's.  Never prints a key."""
from pathlib import Path
import gzip
import json
import os
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
import boto3
from botocore.config import Config

FN, NAME, BUCKET = "justhodl-direct-sources", "/justhodl/dol/api-key", "justhodl-dashboard-live"
IDS = ("ICSA", "ICNSA", "IC4WSA", "CCSA", "CC4WSA", "IURSA")
WAIT_S = 45                                          # short: this lane runs one script at a time and others wait behind it


def main():
    from ops_report import report
    from _lambda_deploy_helpers import build_zip
    with report("ops_18036_labor_claims_live") as r:
        ssm, s3 = boto3.client("ssm", region_name="us-east-1"), boto3.client("s3", region_name="us-east-1")
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=60, retries={"max_attempts": 0}))

        def doc(k):
            b = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
            return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)

        def saved():                                                      # the service's own name filter missed it: the whole list is read
            return [(p["Name"], p["Type"], p["LastModifiedDate"].isoformat()[:19]) for g in ssm.get_paginator("describe_parameters").paginate() for p in g["Parameters"] if p["Name"].startswith("/justhodl/dol")]
        t0 = time.time()
        while not any(n == NAME for n, _, _ in saved()) and time.time() - t0 < WAIT_S:
            time.sleep(15)
        p = saved()
        r.log("saved under /justhodl/dol: %s" % p)
        if not any(n == NAME for n, _, _ in p):
            r.log("the key is not saved yet: the daily run at 21:40 UTC looks for it too")
            return
        g = ssm.get_parameter(Name=NAME, WithDecryption=True)["Parameter"]
        r.log("%s: type %s, blank or line break around it: %s, inside it: %s, long enough to be a key: %s" % (NAME, g["Type"], g["Value"] != g["Value"].strip(), len(g["Value"].split()) > 1, len(g["Value"].strip()) >= 20))
        # fresh code = fresh containers: one that looked before the key was there remembers that there was none
        lam.update_function_code(FunctionName=FN, ZipFile=build_zip(ROOT / "aws/lambdas" / FN / "source"), Architectures=["arm64"])
        for _ in range(40):
            if lam.get_function_configuration(FunctionName=FN)["LastUpdateStatus"] != "InProgress":
                break
            time.sleep(3)
        was = doc("data/direct-sources.json")["generated_at"]
        lam.invoke(FunctionName=FN, InvocationType="Event", Payload=json.dumps({"force": ["dol_api:claims"]}).encode())
        d, t1 = None, time.time()
        while time.time() - t1 < 900:
            time.sleep(10)
            d = doc("data/direct-sources.json")
            if d["generated_at"] != was:
                break
        r.log("run %s -> %s, %s" % (was, d["generated_at"], json.dumps(d["counts"])))
        r.log("file: %s" % json.dumps(d["files"].get("dol_api:claims")))
        rows, good = {x["id"]: x for x in d["series"]}, 0
        fkey = os.environ.get("FRED_API_KEY") or ssm.get_parameter(Name="/justhodl/fred/api-key", WithDecryption=True)["Parameter"]["Value"]
        import urllib.request
        for i in IDS:
            x = rows.get(i)
            if not x:
                r.fail("%s is not on the list" % i)
                continue
            good += bool(x["same"])
            r.lines.append("- " + "|".join(str(x.get(k)) for k in ("id", "native", "first", "last", "value", "fred_last", "fred_value", "same", "shared", "off")))
            obs = dict(map(tuple, doc("data/warm/direct/s/%s.json.gz" % i)["obs"]))
            try:
                with urllib.request.urlopen("https://api.stlouisfed.org/fred/series/observations?series_id=%s&file_type=json&api_key=%s" % (i, fkey), timeout=60) as q:
                    f = {o["date"]: float(o["value"]) for o in json.loads(q.read())["observations"] if o["value"] not in (".", "")}
            except Exception as e:  # noqa: BLE001 - the address holds the key
                r.log("%s: FRED's whole history could not be read (%s)" % (i, type(e).__name__))
                continue
            both = sorted(set(f) & set(obs))
            off = [k for k in both if abs(f[k] - obs[k]) > max(1e-6 * abs(f[k]), 1e-9)]
            r.lines.append("-   whole history: %d weeks on both sides, %d differ, newest %s; only FRED %s; only the Department %s" % (
                len(both), len(off), [(k, f[k], obs[k]) for k in off[-4:]], sorted(set(f) - set(obs))[-3:], sorted(set(obs) - set(f))[-3:]))
        late = doc("data/direct-late.json")["series"]
        r.log("late: %s" % {i: late[i] for i in IDS if i in late})
        r.log("still named as refused: %s" % [(g["owner"], len(g["ids"])) for g in d["refused_by_the_publisher"]])
        (r.ok if good == len(IDS) else r.log)("%d of %d carry FRED's numbers" % (good, len(IDS)))


if __name__ == "__main__":
    main()

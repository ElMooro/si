#!/usr/bin/env python3
"""ops 17402 - first live run of justhodl-fed-buying (Khalid Dec 24 14:21 UTC, the Fed's buying of US Treasuries).

  1. waits until the engine is deployed at the version in the repository
  2. retries 0; its daily schedule goes into the bucket's schedule manifest (backup in the private bucket) and is on
  3. runs it once and compares what it wrote with the New York Fed's own answers, asked again here
Prints no keys."""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import io
import json
import re
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME, FN = "ops_17402_fed_buying_first_run", "justhodl-fed-buying"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
API, T0 = "https://markets.newyorkfed.org/api", time.time()


def ask(u):
    with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "JustHodl-research/1.0"}), timeout=60) as r:
        return r.read().decode("utf-8", "replace")


def compare(r, check, doc):
    """what the engine wrote against the New York Fed's own answers, asked again"""
    d, h = doc("data/fed-buying.json"), doc("data/fed-buying/history.json")
    check(not d["notes"], "every source answered: %s" % json.dumps(d["notes"]))
    for k in ("last_day", "plan", "totals", "purposes", "owns", "programmes", "tests", "years", "count", "read"):
        r.log("%s: %s" % (k, json.dumps(d[k])[:2600]))
    # the New York Fed's own numbers, asked again
    y = datetime.now(timezone.utc).year
    rows = [o for o in json.loads(ask(API + "/tsy/purchases/results/summary/search.json?startDate=%d-01-01&endDate=%d-12-31" % (y, y)))["treasury"]["auctions"] if "agency" not in o["operationType"].lower()]
    total = sum(float(o["totalParAmtAccepted"]) for o in rows) / 1e9
    ytd = next(t for t in d["totals"] if t["id"] == "ytd")
    check(abs(total - ytd["bought"]) < 0.006, "bought this year: %.3f from the New York Fed, %.2f here, %d operations" % (total, ytd["bought"], len(rows)))
    last = max(rows, key=lambda o: o["operationDate"])
    check(last["operationDate"] == d["last_day"]["d"] and abs(float(last["totalParAmtAccepted"]) / 1e9 - d["last_day"]["ops"][-1]["bn"]) < 0.001, "last operation %s %s" % (last["operationDate"], last["totalParAmtAccepted"]))
    check(abs(sum(i["bn"] for o in d["last_day"]["ops"] for i in o["items"]) - d["last_day"]["bought"] - d["last_day"]["sold"]) < 0.01, "its securities add up")
    w = json.loads(ask(API + "/soma/summary.json"))["soma"]["summary"][-1]
    own = sum(float(w[k] or 0) for k in ("bills", "notesbonds", "tips", "tipsInflationCompensation", "frn")) / 1e9
    check(w["asOfDate"] == d["owns"]["d"] and abs(own - d["owns"]["kinds"][0]["bn"]) < 0.06, "owns %.2f on %s" % (own, w["asOfDate"]))
    check(h["d"][0] < "1996-01-01" and abs(h["own"][-1] - d["owns"]["kinds"][0]["bn"]) < 0.2 and all(len(v) == len(h["d"]) for v in h["left"].values()), "history %s to %s, %s weeks" % (h["d"][0], h["d"][-1], len(h["d"])))
    i = len(h["d"]) - 1
    check(abs(sum(v[i] for v in h["left"].values()) - h["own"][i]) < 1, "the maturities add up to the total: %.1f" % sum(v[i] for v in h["left"].values()))


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    fails = []
    want = re.search(r'VERSION = "[^"]+", "([^"]+)"', (ROOT / "aws/lambdas" / FN / "source/lambda_function.py").read_text()).group(1)
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:3000])
            if not ok:
                fails.append(text)
            return ok
        s3, sch = boto3.client("s3", region_name="us-east-1"), boto3.client("scheduler", region_name="us-east-1")
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=310, retries={"max_attempts": 0}))

        def doc(k):
            raw = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        def deployed():
            try:
                g = lam.get_function(FunctionName=FN)
                if g["Configuration"].get("LastUpdateStatus") != "Successful" or g["Configuration"]["State"] != "Active":
                    return False
                z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(g["Code"]["Location"], timeout=60).read()))
                return '"%s"' % want in z.read("lambda_function.py").decode()
            except Exception:  # noqa: BLE001
                return False
        while not deployed() and time.time() - T0 < 900:
            time.sleep(10)
        if not check(deployed(), "%s %s is deployed" % (FN, want)):
            sys.exit(1)
        lam.put_function_event_invoke_config(FunctionName=FN, MaximumRetryAttempts=0)
        mine = [x for x in json.loads((ROOT / "config/schedule-manifest.json").read_text())["schedules"] if x["name"] == FN + "-daily"]
        raw = s3.get_object(Bucket=BUCKET, Key="config/schedule-manifest.json")["Body"].read()
        m = json.loads(raw)
        if mine[0]["name"] not in {x["name"] for x in m["schedules"]}:
            s3.put_object(Bucket=PRIV, Key="backups/fed-buying-%s/schedule-manifest.json" % datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"), Body=raw)
            m["schedules"] += mine
            s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
            r.log("schedule added to the bucket's manifest")
        g = sch.get_schedule(Name=mine[0]["name"])
        check(g["State"] == "ENABLED" and g["ScheduleExpression"] == mine[0]["expr"], "schedule %s %s" % (g["State"], g["ScheduleExpression"]))
        a = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", LogType="Tail", Payload=b"{}")
        out = a["Payload"].read().decode()
        r.log(base64.b64decode(a.get("LogResult", "")).decode()[-1500:])
        if not check(not a.get("FunctionError"), "the run finished: %s" % out[:1500]):
            sys.exit(1)
        compare(r, check, doc)
        pub = [k["Key"] for k in s3.list_objects_v2(Bucket=BUCKET, Prefix="fed-buying-bank/").get("Contents", [])]
        r.log("bank: %s" % pub)
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

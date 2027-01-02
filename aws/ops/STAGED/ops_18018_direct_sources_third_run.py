#!/usr/bin/env python3
"""ops 18018 - live runs of justhodl-direct-sources 1.1.2 (claims and daily oil and gas left with FRED: their sites refuse the reader) (Khalid Dec 24 23:41 UTC: FRED's numbers straight from their main sources too).

  1. waits until the engine is deployed at the version in the repository
  2. retries 0; its daily schedule goes into the bucket's schedule manifest (backup in the private bucket) and is on
  3. runs it until every series has been compared with FRED (a run compares about 420), then compares every stored history with
     the whole history FRED gave on Dec 25 (ops 18002), and lists what the publishers have that FRED does not have yet
Prints no keys."""
from concurrent.futures import ThreadPoolExecutor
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
sys.path.insert(0, str(ROOT / "scripts" / "direct_sources"))
NAME, FN = "ops_18018_direct_sources_third_run", "justhodl-direct-sources"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
T0 = time.time()


def whole(r, check, doc):
    """every stored series against FRED's whole history as read on Dec 25."""
    import match as M
    fred, d, late = doc("data/warm/fred-direct/_fred_now.json.gz"), doc("data/direct-sources.json"), doc("data/direct-late.json")["series"]

    def one(x):
        try:
            return x, doc("data/warm/direct/s/%s.json.gz" % x["id"])
        except Exception:  # noqa: BLE001
            return x, None
    with ThreadPoolExecutor(24) as ex:
        got = list(ex.map(one, d["series"]))
    r.log("counts %s" % json.dumps(d["counts"]))
    r.section("files that did not answer")
    for k, f in d["files"].items():
        if f.get("error"):
            r.lines.append("- %s: %s" % (k, f["error"]))
    (ROOT / "aws/ops/reports/18018-direct-sources.json").write_text(json.dumps({"counts": d["counts"], "series": [{k: x.get(k) for k in ("id", "first", "last", "fred_last", "same")} for x in d["series"]]}, separators=(",", ":")))
    same = part = 0
    r.section("not the same as FRED now, or missing: id | source | shared | off | FRED last | own last | used")
    for x, s in got:
        if s is None or not x["same"]:
            r.lines.append("|".join(str(x.get(k)) for k in ("id", "source", "native", "shared", "off", "fred_last", "fred_value", "last", "value", "used")))
    r.section("whole history: series with days that differ: id | source | days shared | equal | largest gap | last different days | FRED from | own from")
    for x, s in got:
        if s is None or x["id"] not in fred:
            continue
        c = M.compare(fred[x["id"]], s["obs"])
        if c and c["eq"] == c["n"]:
            same += 1
        elif c:
            part += 1
            r.lines.append("|".join(map(str, (x["id"], x["source"], c["n"], c["eq"], c["gap"], ",".join(c["bad"]), c["f"][0], c["d"][0]))))
    r.log("whole history equal on every shared day: %d; a few days differ: %d" % (same, part))
    r.section("newer at the publisher than at FRED: id | source | FRED's last day and value | the publisher's newer readings | used by")
    by = {x["id"]: x for x in d["series"]}
    for k, v in sorted(late.items(), key=lambda t: -by[t[0]]["used"]):
        r.lines.append("%s | %s | %s %s | %s | %d" % (k, v["source"], v["after"], by[k]["fred_value"], v["rows"][-3:], by[k]["used"]))
    check(d["counts"]["same_as_fred"] >= 0.95 * d["counts"]["series"], "%d of %d series carry FRED's numbers" % (d["counts"]["same_as_fred"], d["counts"]["series"]))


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
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=910, retries={"max_attempts": 0}))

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
            s3.put_object(Bucket=PRIV, Key="backups/direct-sources-%s/schedule-manifest.json" % datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"), Body=raw)
            m["schedules"] += mine
            s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
            r.log("schedule added to the bucket's manifest")
        g = sch.get_schedule(Name=mine[0]["name"])
        check(g["State"] == "ENABLED" and g["ScheduleExpression"] == mine[0]["expr"], "schedule %s %s" % (g["State"], g["ScheduleExpression"]))
        for turn in range(3):
            a = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", LogType="Tail", Payload=json.dumps({"checks": 900}).encode())
            out = a["Payload"].read().decode()
            tail = base64.b64decode(a.get("LogResult", "")).decode()
            r.log(" ".join(x for x in tail.splitlines() if x.startswith(("REPORT", "bls", "eia", "bis", "claims")))[-900:])
            if not check(not a.get("FunctionError"), "run %d finished: %s" % (turn + 1, out[:900])):
                sys.exit(1)
            d = doc("data/direct-sources.json")
            if d["counts"]["compared_today"] < 850 or time.time() - T0 > 2700:
                break
        whole(r, check, doc)
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

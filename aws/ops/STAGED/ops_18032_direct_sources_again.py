#!/usr/bin/env python3
"""ops 18032 - live runs of justhodl-direct-sources 1.2.2 with some 590 more series (Khalid, 2026-12-25: "Try to improve
the number of data we get directly from sources").  Waits for the deploy, checks the schedule, runs the engine until every
series has been compared with FRED, and lists what is equal, what goes on after FRED stopped and what differs.  Prints no keys."""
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
NAME, FN = "ops_18032_direct_sources_again", "justhodl-direct-sources"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
T0 = time.time()


def look(r, check, doc):
    d, late = doc("data/direct-sources.json"), doc("data/direct-late.json")["series"]
    r.log("counts %s" % json.dumps(d["counts"]))
    r.section("files that did not answer")
    for k, f in d["files"].items():
        if f.get("error"):
            r.lines.append("- %s: %s" % (k, f["error"]))
    (ROOT / "aws/ops/reports/18032-direct-sources.json").write_text(json.dumps({"counts": d["counts"], "series": [{k: x.get(k) for k in ("id", "source", "first", "last", "fred_last", "same", "goes_on", "stopped_on_fred", "checked")} for x in d["series"]]}, separators=(",", ":")))
    r.section("neither the same as FRED nor carrying it on: id | source | native | shared | off | FRED last | value | own last | value | used")
    for x in d["series"]:
        if not x["same"] and not x.get("goes_on"):
            r.lines.append("|".join(str(x.get(k)) for k in ("id", "source", "native", "shared", "off", "fred_last", "fred_value", "last", "value", "used")))
    r.section("FRED's copy has stopped, the publisher goes on: id | FRED last | value | own last | value")
    for x in d["series"]:
        if x.get("stopped_on_fred"):
            r.lines.append("|".join(str(x.get(k)) for k in ("id", "fred_last", "fred_value", "last", "value")))
    st = [k for k, v in late.items() if v.get("whole")]
    r.log("late file: %d series, %d of them whole" % (len(late), len(st)))
    s = doc("data/warm/direct/s/%s.json.gz" % (st[0] if st else "GDP"))
    r.log("one of them: %s" % {k: v for k, v in s.items() if k != "obs"})
    c = d["counts"]
    check(c["same_as_fred"] + c["revised_since"] >= 0.97 * c["series"], "%d equal FRED and %d carry it on, of %d series" % (c["same_as_fred"], c["revised_since"], c["series"]))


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
        for turn in range(2):                                            # started and watched, never held open: a quiet line is cut after some minutes
            before = doc("data/direct-sources.json")["generated_at"]
            a = lam.invoke(FunctionName=FN, InvocationType="Event", Payload=json.dumps({"checks": 900}).encode())
            t1 = time.time()
            while time.time() - t1 < 960 and doc("data/direct-sources.json")["generated_at"] == before:
                time.sleep(15)
            d = doc("data/direct-sources.json")
            if not check(a["StatusCode"] == 202 and d["generated_at"] != before, "run %d: %d s, %d compared, version %s" % (turn + 1, time.time() - t1, d["counts"]["compared_today"], d["version"])):
                sys.exit(1)
            if d["counts"]["same_as_fred"] + d["counts"]["revised_since"] >= 0.985 * d["counts"]["series"]:
                break
        lam.invoke(FunctionName="justhodl-canary-grid", InvocationType="Event", Payload=b"{}")
        time.sleep(150)
        for c in re.findall(r'\{"key": "(?:swiss_reserves|ea_reserves|euribor3m)".*?\}', json.dumps(doc("data/canary-grid.json"))):
            r.lines.append("- " + c[:420])
        look(r, check, doc)
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""ops 15802 - first live run of justhodl-em-baskets (Khalid Dec 23 03:47 UTC, emerging and frontier market baskets).

  1. waits until the engine is deployed at the version in the repository
  2. retries 0; its daily schedule goes into the bucket's schedule manifest (backup in the private bucket) and is on
  3. runs it once and checks what it wrote; then provider series builds the "embaskets" series for search and the chart
Prints no keys."""
from datetime import datetime, timezone
from pathlib import Path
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
NAME, FN = "ops_15802_em_baskets_first_run", "justhodl-em-baskets"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
T0 = time.time()


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    fails = []
    want = re.search(r'VERSION = "[^"]+", "([^"]+)"', (ROOT / "aws/lambdas" / FN / "source/lambda_function.py").read_text()).group(1)
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1800])
            if not ok:
                fails.append(text)
            return ok
        s3, sch = boto3.client("s3", region_name="us-east-1"), boto3.client("scheduler", region_name="us-east-1")
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=620, retries={"max_attempts": 0}))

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
        while not deployed() and time.time() - T0 < 600:
            time.sleep(15)
        if not check(deployed(), "%s %s is deployed" % (FN, want)):
            sys.exit(1)
        lam.put_function_event_invoke_config(FunctionName=FN, MaximumRetryAttempts=0)
        mine = [x for x in json.loads((ROOT / "config/schedule-manifest.json").read_text())["schedules"] if x["name"] == FN + "-daily"]
        raw = s3.get_object(Bucket=BUCKET, Key="config/schedule-manifest.json")["Body"].read()
        m = json.loads(raw)
        if mine[0]["name"] not in {x["name"] for x in m["schedules"]}:
            s3.put_object(Bucket=PRIV, Key="backups/em-baskets-%s/schedule-manifest.json" % datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"), Body=raw)
            m["schedules"] += mine
            s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
            r.log("schedule added to the bucket's manifest")
        g = sch.get_schedule(Name=mine[0]["name"])
        check(g["State"] == "ENABLED" and g["ScheduleExpression"] == mine[0]["expr"], "schedule %s %s" % (g["State"], g["ScheduleExpression"]))
        a = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", LogType="Tail", Payload=b"{}")
        import base64
        out = a["Payload"].read().decode()
        r.log(base64.b64decode(a.get("LogResult", "")).decode()[-3000:])
        if not check(not a.get("FunctionError"), "the run finished: %s" % out[:3500]):
            sys.exit(1)
        d = doc("data/em-baskets.json")
        q = d["lines"]
        for k in d["order"]:
            x = q[k]
            r.log("%s | %s | now %s on %s | since %s, daily %s | %s | n %s missing %s" % (k, x["short"], x["v"], x["date"], x["from"], x["daily_from"], json.dumps(x["moves"]), x.get("n"), x.get("missing")))
        r.log(json.dumps({k: {n: [t["now"], t["verdict"]] for n, t in v.items()} for k, v in d["tests"].items()}))
        check(d["head"] == ["EMFX", "EMUSD", "FMFX", "FMUSD"], "the four baskets: %s" % " ".join(d["read"]))
        check(q["EMFX"]["from"] <= "1994-12-31" and q["EMUSD"]["from"] <= "1993-12-31" and q["FMFX"]["from"] <= "1994-12-31", "history from %s" % {k: q[k]["from"] for k in d["head"]})
        check(all(c["corr"] >= 0.8 for c in d["checks"]) and len(d["checks"]) >= 3, "against other publishers: %s" % json.dumps(d["checks"]))
        check(not d["notes"], "notes: %s" % json.dumps(d["notes"]))
        t1 = datetime.now(timezone.utc).isoformat()
        lam.invoke(FunctionName="justhodl-provider-series", InvocationType="Event", Payload=json.dumps({"providers": ["embaskets"], "force": True}).encode())
        v = {}
        while time.time() - T0 < 1500:
            time.sleep(10)
            v = (doc("data/library/x/index.json").get("providers") or {}).get("embaskets") or {}
            if (v.get("built_at") or "") > t1:
                break
        check(v.get("status") == "built" and (v.get("built_at") or "") > t1, "search and chart: %s series %s" % (v.get("series"), [(c["name"], c["n"]) for c in v.get("categories") or []]))
        if (v.get("built_at") or "") > t1:
            lam.invoke(FunctionName="justhodl-search-library", InvocationType="Event", Payload=b"{}")
            r.log("search library asked to rebuild")
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

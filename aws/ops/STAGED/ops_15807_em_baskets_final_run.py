#!/usr/bin/env python3
"""ops 15807 - one run of justhodl-em-baskets 1.2.1 once it is deployed (Khalid Dec 23 03:47 UTC): the Fed's currency index is read and compared,
countries with no local yield in the last 18 months are left out, search and the chart are rebuilt from it.  Prints no keys."""
from pathlib import Path
from datetime import datetime, timezone
import base64
import io
import json
import re
import sys
import time
import urllib.request
import zipfile

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
FN, B, T0 = "justhodl-em-baskets", "justhodl-dashboard-live", time.time()


def main():
    from ops_report import report
    want, fails = re.search(r'"justhodl-em-baskets", "([\d.]+)"', (ROOT / "aws/lambdas" / FN / "source/lambda_function.py").read_text()).group(1), []
    with report("ops_15807_em_baskets_final_run") as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:1500])
            if not ok:
                fails.append(t)
            return ok
        s3 = boto3.client("s3", region_name="us-east-1")
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=620, retries={"max_attempts": 0}))

        def doc(k):
            return json.loads(s3.get_object(Bucket=B, Key=k)["Body"].read())
        code = lam.get_function(FunctionName=FN)["Code"]["Location"]
        z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(code, timeout=60).read()))
        if not check('"%s"' % want in z.read("lambda_function.py").decode(), "%s %s is deployed" % (FN, want)):
            sys.exit(1)
        a = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", LogType="Tail", Payload=b"{}")
        out = a["Payload"].read().decode()
        if not check(not a.get("FunctionError"), "the run finished: %s" % out[:900]):
            r.log(base64.b64decode(a.get("LogResult", "")).decode()[-1500:])
            sys.exit(1)
        d = doc("data/em-baskets.json")
        check(d["version"] == want and not d["notes"], "%s, notes %s" % (d["version"], json.dumps(d["notes"])))
        check(len(d["checks"]) >= 5 and all(c["corr"] >= 0.8 for c in d["checks"]), "against other publishers: %s" % json.dumps(d["checks"]))
        loc = [(x["name"], x["y"], x["date"]) for x in d["members"]["local_fm"]]
        check(len(loc) >= 10 and min(x[2] for x in loc) >= "2025-01", "frontier local yields: %d countries %s" % (len(loc), loc))
        r.log(json.dumps({k: [d["lines"][k]["v"], d["lines"][k]["date"], d["lines"][k]["from"]] for k in d["order"]}))
        t1 = datetime.now(timezone.utc).isoformat()
        lam.invoke(FunctionName="justhodl-provider-series", InvocationType="Event", Payload=json.dumps({"providers": ["embaskets"], "force": True}).encode())
        v, t2 = {}, time.time()
        while time.time() - t2 < 300:
            time.sleep(8)
            v = (doc("data/library/x/index.json").get("providers") or {}).get("embaskets") or {}
            if (v.get("built_at") or "") > t1:
                break
        check(v.get("status") == "built" and (v.get("built_at") or "") > t1, "search and chart: %s series" % v.get("series"))
        r.kv(problems=len(fails), seconds=round(time.time() - T0))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

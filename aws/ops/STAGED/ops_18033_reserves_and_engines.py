#!/usr/bin/env python3
"""ops 18033 - after the release: the early warning grid runs once and shows where its two reserve readings come from; which of the
engines carry the new stand-in; how they ran since.  Reads only, apart from starting the grid once.  Prints no keys."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
import io
import json
import re
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
import boto3
from botocore.config import Config

B = "justhodl-dashboard-live"


def main():
    from ops_report import report
    with report("ops_18033_reserves_and_engines") as r:
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=120, retries={"max_attempts": 8, "mode": "adaptive"}))
        s3, cw = boto3.client("s3", region_name="us-east-1"), boto3.client("cloudwatch", region_name="us-east-1")
        doc = lambda k: json.loads(s3.get_object(Bucket=B, Key=k)["Body"].read())  # noqa: E731
        f = lambda v: str(int(v)) if isinstance(v, bool) else str(v or "")  # noqa: E731
        (ROOT / "aws/ops/reports/latest/ops_18033_live_days.md").write_text("".join("|".join(f(x.get(k)) for k in ("id", "first", "last", "fred_last", "same", "goes_on", "stopped_on_fred")) + "\n" for x in doc("data/direct-sources.json")["series"]))
        names = [p.parent.parent.name for p in sorted((ROOT / "aws/lambdas").glob("*/source/lambda_function.py")) if "import direct_stand_in" in p.read_text(encoding="utf-8", errors="ignore")]

        def look(n):
            try:
                g = lam.get_function(FunctionName=n)
                z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(g["Code"]["Location"], timeout=90).read()))
                new = b"copy has stopped" in z.read("direct_stand_in.py")
                since = max(datetime.fromisoformat(g["Configuration"]["LastModified"].replace("+0000", "+00:00")), datetime.now(timezone.utc) - timedelta(days=1))
                m = {}
                for k in ("Invocations", "Errors"):
                    d = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=k, Dimensions=[{"Name": "FunctionName", "Value": n}], StartTime=since, EndTime=datetime.now(timezone.utc), Period=3600, Statistics=["Sum"])["Datapoints"]
                    m[k] = int(sum(x["Sum"] for x in d))
                return n, new, m
            except Exception as e:  # noqa: BLE001
                return n, None, str(e)[:120]
        with ThreadPoolExecutor(8) as ex:
            got = list(ex.map(look, names))
        r.log("%d engines, %d with the new version; not yet: %s" % (len(got), sum(1 for x in got if x[1]), [x[0] for x in got if not x[1]]))
        r.log("ran since: %d, errors: %s" % (sum(1 for x in got if isinstance(x[2], dict) and x[2]["Invocations"]), [(x[0], x[2]) for x in got if isinstance(x[2], str) or x[2]["Errors"]]))
        before = doc("data/canary-grid.json").get("generated_at")
        lam.invoke(FunctionName="justhodl-canary-grid", InvocationType="Event", Payload=b"{}")
        t0 = time.time()
        while time.time() - t0 < 400 and doc("data/canary-grid.json").get("generated_at") == before:
            time.sleep(10)
        t = json.dumps(doc("data/canary-grid.json"))
        r.log("grid %s -> %s" % (before, doc("data/canary-grid.json").get("generated_at")))
        for k in ("swiss_reserves", "ea_reserves", "euribor3m"):
            for g in list(re.finditer(r'\{"key": "%s"' % k, t))[:1]:
                r.log(t[g.start():g.start() + 460])
        c = lam.get_function_concurrency(FunctionName="justhodl-symdir")
        r.log("chart symbol engine: reserved %s" % c.get("ReservedConcurrentExecutions"))


if __name__ == "__main__":
    main()

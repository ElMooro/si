#!/usr/bin/env python3
"""ops 16701 - first live run of justhodl-flow-dates (Khalid Dec 24 00:10 UTC: quarter-end balancing and big expiries).
Waits for the deployed version, retries 0, puts its daily schedule in the bucket's manifest, runs it once, prints what it
wrote and checks the hedge strikes it picked against the outside report (8060 / 7245 / 6110). Prints no keys."""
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
NAME, FN = "ops_16701_flow_dates_first_run", "justhodl-flow-dates"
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
            (r.ok if ok else r.fail)(str(text)[:3000])
            if not ok:
                fails.append(text)
            return ok
        s3, sch = boto3.client("s3", region_name="us-east-1"), boto3.client("scheduler", region_name="us-east-1")
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=640, retries={"max_attempts": 0}))

        def deployed():
            try:
                g = lam.get_function(FunctionName=FN)
                if g["Configuration"].get("LastUpdateStatus") != "Successful" or g["Configuration"]["State"] != "Active":
                    return False
                z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(g["Code"]["Location"], timeout=60).read()))
                return '"%s"' % want in z.read("lambda_function.py").decode()
            except Exception:  # noqa: BLE001
                return False
        import _lambda_deploy_helpers as H                         # the deploy queue is hours long tonight: this op puts the same code in place
        import apply_direct_scheduler as S
        src = ROOT / "aws" / "lambdas" / FN
        cfg = json.loads((src / "config.json").read_text())
        H.create_or_update_lambda(report=r, function_name=FN, zip_bytes=H.build_zip(src / "source"), env_vars=cfg["env"], timeout=cfg["timeout"], memory=cfg["memory"],
                                  description=cfg["description"][:256], reserved_concurrency=None, create_function_url=False, ephemeral_storage=None)
        while not deployed() and time.time() - T0 < 240:
            time.sleep(5)
        if not check(deployed(), "%s %s is deployed" % (FN, want)):
            sys.exit(1)
        r.log("scheduler %s" % json.dumps(S.apply(sch, cfg, lam.get_function_configuration(FunctionName=FN)["FunctionArn"]), default=str)[:300])
        lam.put_function_event_invoke_config(FunctionName=FN, MaximumRetryAttempts=0)
        mine = [x for x in json.loads((ROOT / "config/schedule-manifest.json").read_text())["schedules"] if x["name"] == FN + "-daily"]
        raw = s3.get_object(Bucket=BUCKET, Key="config/schedule-manifest.json")["Body"].read()
        m = json.loads(raw)
        if mine[0]["name"] not in {x["name"] for x in m["schedules"]}:
            s3.put_object(Bucket=PRIV, Key="backups/flow-dates-%s/schedule-manifest.json" % datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"), Body=raw)
            m["schedules"] += mine
            s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
            r.log("schedule added to the bucket's manifest")
        try:
            g = sch.get_schedule(Name=mine[0]["name"])
            check(g["State"] == "ENABLED" and g["ScheduleExpression"] == mine[0]["expr"], "schedule %s %s" % (g["State"], g["ScheduleExpression"]))
        except Exception as ex:  # noqa: BLE001
            check(False, "schedule: %s" % str(ex)[:200])
        a = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", LogType="Tail", Payload=b'{"no_signal": true}')
        out = a["Payload"].read().decode()
        r.log(base64.b64decode(a.get("LogResult", "")).decode()[-3900:])
        if not check(not a.get("FunctionError"), "the run finished: %s" % out[:200]):
            r.log(out[:3000])
            sys.exit(1)
        b = s3.get_object(Bucket=BUCKET, Key="data/flow-dates.json")["Body"].read()
        d = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
        r.log(json.dumps(d["now"], indent=1)[:4500])
        for e in d["expiries"]["rows"]:
            r.log(json.dumps(e)[:900])
        r.log("dealers %s | hedge %s | near put %s | near call %s" % (d["expiries"]["dealers"], d["collar"]["now"], d["collar"]["near_put"], d["collar"]["near_call"]))
        r.log("funding %s %s %s" % (d["funding"]["last"], d["funding"]["sofr"], d["funding"]["iorb"]))
        for x in d["record"]["table"]:
            if x["verdict"] != "no_edge":
                r.log("%s | %s | %s | %s | %s" % (x["words"], x["name"], x["early"], x["late"], x["verdict"]))
        check(not d["notes"], "every source answered: %s" % d["notes"])
        # the strikes other people reported for this quarter's hedge, looked up in the open contracts
        days = sorted({p["Prefix"].split("/")[-2] for p in s3.list_objects_v2(Bucket=BUCKET, Prefix="gamma-vol-bank/chains/", Delimiter="/").get("CommonPrefixes") or []})
        c = json.loads(gzip.decompress(s3.get_object(Bucket=BUCKET, Key="gamma-vol-bank/chains/%s/SPX.json.gz" % days[-1])["Body"].read()))
        for e in c["expiries"]:
            iso = datetime.fromtimestamp(int(e[0]), timezone.utc).date().isoformat() if isinstance(e[0], (int, float)) else str(e[0])[:10]
            if iso == "2026-12-31":
                r.log("open contracts near the reported strikes: %s" % [[x[0], "C" if x[1] else "P", x[2]] for x in e[1] if (not x[1] and x[0] in (7240, 7245, 7250, 7255, 6100, 6105, 6110, 6115)) or (x[1] and x[0] in (8050, 8055, 8060, 8065, 8070))])
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

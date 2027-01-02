#!/usr/bin/env python3
"""ops 17407 - justhodl-pick-models 1.3.1 put in place and run (Khalid Dec 24 14:21 UTC: the Windows app's new version, with the Fed
buying icon, waits for this page's check).  1.3.0 judged every stock model on the survivor-free bank, which keeps month-end prices
only, so the two models that need daily swings (distance to default, low volatility) lost their record and left the scorecard.
Prints no keys, aggregates only."""
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME, FN, VERSION = "ops_17407_pick_models_two_back", "justhodl-pick-models", "1.3.1"


def main():
    import gzip
    import boto3
    from botocore.config import Config
    from ops_report import report
    from _lambda_deploy_helpers import build_zip
    fails = []
    with report(NAME) as r:
        s3 = boto3.client("s3", region_name="us-east-1")
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=240, retries={"max_attempts": 0}))

        def doc(k):
            raw = s3.get_object(Bucket="justhodl-dashboard-live", Key=k)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        old = {m["id"]: m for m in doc("data/pick-models.json")["models"]}
        lam.update_function_code(FunctionName=FN, ZipFile=build_zip(ROOT / "aws/lambdas" / FN / "source"))
        lam.get_waiter("function_updated_v2").wait(FunctionName=FN)
        lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
        t0 = time.time()
        while time.time() - t0 < 600:
            time.sleep(10)
            d = doc("data/pick-models.json")
            if d.get("version") == VERSION:
                break
        new = {m["id"]: m for m in d["models"]}
        r.log("published %s after %d s, %s seconds of work, test source %s" % (d.get("version"), time.time() - t0, d.get("elapsed_seconds"), d["test_source"]))

        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:2000])
            if not ok:
                fails.append(t)
        check(d.get("version") == VERSION and {"dd", "lowvol"} <= set(new), "distance to default and low volatility are back: %s" % sorted(set(new) - set(old)))
        for k in ("dd", "lowvol"):
            if k in new:
                r.log("%s: %s %s" % (k, new[k].get("verdict"), json.dumps(new[k].get("record"))[:900]))
        moved = {k: (old[k].get("verdict"), new[k].get("verdict")) for k in old if k in new and old[k].get("verdict") != new[k].get("verdict")}
        check(not moved and set(old) <= set(new), "every other verdict is as it was: %s" % moved)
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

"""ops 9978 - money map 3.1.0: ETF Global's fund-flow feed stopped at 2026-12-09, so the money map refused to publish
(newest day 8+ days old). 3.1.0 carries each fund on with the ETF universe's series from the issuers' own files.
1) dry run of the repo's flow_map against the live warehouse (writes nothing);
2) only if it would publish: put justhodl-global-flow-desk's code in place, run {"map_only": true}, read the document back.
No keys or links are printed."""
from pathlib import Path
import gzip
import json
import os
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
SRC = ROOT / "aws" / "lambdas" / "justhodl-global-flow-desk" / "source"
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
FN = "justhodl-global-flow-desk"
BUCKET = "justhodl-dashboard-live"


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import _lambda_deploy_helpers as H
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_9978_money_map_carry_on_live") as r:
        r.heading("ops 9978 - money map carried on past ETF Global, dry run then live")
        t = subprocess.run([sys.executable, "-m", "unittest", "discover", "-s", "tests", "-p", "test_flow_map.py"], cwd=str(SRC.parent),
                           env=dict(os.environ, PYTHONPATH=str(SRC)), capture_output=True, text=True)
        r.log("engine tests: %s" % ((t.stdout + t.stderr).strip().splitlines() or ["?"])[-1])
        if t.returncode != 0:
            r.fail(t.stdout[-1200:] + t.stderr[-600:])
            sys.exit(1)
        sys.path.insert(0, str(SRC))
        import flow_map as M
        r.section("dry run (repo code, live warehouse)")
        lines = []
        summary, (doc, _f, _h, _s) = M.run(s3, BUCKET, dry_run=True, log=lines.append)
        for x in lines:
            r.log(x[:600])
        q = doc["quality"]
        r.kv(version=M.VERSION, as_of=doc["as_of"], funds_current=q["funds_current"], funds_late=q["funds_late"],
             assets_current_bn=round((q["assets_current_usd"] or 0) / 1e9, 1), refused=summary["refused"])
        r.log("late largest: %s" % q["late_largest"][:10])
        tot = doc.get("totals") or {}
        r.log("totals: %s" % json.dumps(tot, default=str)[:900])
        if summary["refused"]:
            r.warn("the dry run would still refuse: %s; nothing deployed" % summary["refused"])
            return
        r.section("code in place and a live map_only run")
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=900, connect_timeout=30, retries={"max_attempts": 0}))
        z = H.build_zip(SRC)
        for _ in range(10):
            try:
                lam.update_function_code(FunctionName=FN, ZipFile=z)
                break
            except lam.exceptions.ResourceConflictException:
                time.sleep(15)
        c = {}
        for _ in range(60):
            time.sleep(5)
            c = lam.get_function_configuration(FunctionName=FN)
            if c.get("State") == "Active" and c.get("LastUpdateStatus") in (None, "Successful"):
                break
        if c.get("LastUpdateStatus") != "Successful":
            r.fail("code update did not settle: %s" % c.get("LastUpdateStatus"))
            sys.exit(1)
        r.ok("code in place, %d bytes, modified %s" % (len(z), c.get("LastModified")))
        t0 = time.time()
        out = lam.invoke(FunctionName=FN, Payload=json.dumps({"map_only": True}).encode())
        body = json.loads(out["Payload"].read())
        mm = json.loads(body.get("body") or "{}").get("money_map") if isinstance(body, dict) else None
        r.log("invoke %.0f s, function error %s, money map %s" % (time.time() - t0, out.get("FunctionError"), json.dumps(mm, default=str)[:900]))
        h = s3.head_object(Bucket=BUCKET, Key=M.OUT)
        live = json.loads(gzip.decompress(s3.get_object(Bucket=BUCKET, Key=M.OUT)["Body"].read()))
        r.kv(written=h["LastModified"].isoformat(), live_version=live.get("version"), live_as_of=live.get("as_of"),
             carried=json.dumps(live.get("quality", {}).get("carried_on"))[:300])
        if mm and mm.get("published") and live.get("as_of") == doc["as_of"]:
            r.ok("money map published live, as of %s" % live["as_of"])
        else:
            r.fail("money map not published")
            sys.exit(1)


if __name__ == "__main__":
    main()

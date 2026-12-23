"""ops 9993 - cycle clock: its input data/eps-revision-velocity.json passed the 32 MB read limit on Dec 21, so every
run since stopped at the snapshot step (ops 9992). The read limit is now 64 MB, the same limit the earnings revision
engine publishes under, and memory goes from 512 to 1024 MB. This op puts the code and memory in place, runs the
engine once live and reads data/cycle-clock.json back. No keys are printed."""
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
FN = "justhodl-cycle-clock"
BUCKET = "justhodl-dashboard-live"


def settle(lam):
    c = {}
    for _ in range(60):
        time.sleep(5)
        c = lam.get_function_configuration(FunctionName=FN)
        if c.get("State") == "Active" and c.get("LastUpdateStatus") in (None, "Successful"):
            return c
    return c


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import _lambda_deploy_helpers as H
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=360, connect_timeout=20, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_9993_cycle_clock_bound_live") as r:
        r.heading("ops 9993 - cycle clock reads its 33 MB input again")
        src = (ROOT / "aws" / "lambdas" / FN / "source" / "cycle_research_store.py").read_text()
        if "MAX=64*1024*1024" not in src:
            r.fail("main does not carry the 64 MB limit")
            sys.exit(1)
        z = H.build_zip(ROOT / "aws" / "lambdas" / FN / "source")
        for _ in range(10):
            try:
                lam.update_function_code(FunctionName=FN, ZipFile=z)
                break
            except lam.exceptions.ResourceConflictException:
                time.sleep(15)
        c = settle(lam)
        for _ in range(10):
            try:
                lam.update_function_configuration(FunctionName=FN, MemorySize=1024)
                break
            except lam.exceptions.ResourceConflictException:
                time.sleep(15)
        c = settle(lam)
        if c.get("LastUpdateStatus") != "Successful":
            r.fail("update did not settle: %s" % c.get("LastUpdateStatus"))
            sys.exit(1)
        r.ok("code in place (%d bytes), memory %s MB, modified %s" % (len(z), c.get("MemorySize"), c.get("LastModified")))
        h0 = s3.head_object(Bucket=BUCKET, Key="data/eps-revision-velocity.json")
        r.log("input data/eps-revision-velocity.json is %.1f MB" % (h0["ContentLength"] / 1e6))
        t0 = time.time()
        out = lam.invoke(FunctionName=FN, Payload=b"{}")
        body = json.loads(out["Payload"].read())
        res = json.loads(body.get("body") or "{}") if isinstance(body, dict) else {}
        r.kv(seconds=round(time.time() - t0), function_error=out.get("FunctionError"), status=res.get("status"), phase=res.get("phase"),
             published=res.get("published"), generated_at=res.get("generated_at"))
        h = s3.head_object(Bucket=BUCKET, Key="data/cycle-clock.json")
        live = json.loads(s3.get_object(Bucket=BUCKET, Key="data/cycle-clock.json")["Body"].read())
        r.kv(written=h["LastModified"].isoformat(), live_generated=live.get("generated_at"), quality=json.dumps(live.get("quality"), default=str)[:300])
        if res.get("status") == "complete" and str(live.get("generated_at", ""))[:10] >= time.strftime("%Y-%m-%d", time.gmtime()):
            r.ok("cycle clock published live")
        else:
            r.fail("cycle clock not published")
            sys.exit(1)


if __name__ == "__main__":
    main()

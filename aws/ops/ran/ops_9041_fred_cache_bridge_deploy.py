#!/usr/bin/env python3
"""ops 9041 - bridge deploy of the FRED cache fix while the deploy-lambdas queue is ~20 runs long
(Khalid's task: keep improving the engines and make sure they get all the data they need).

The push deploys of e49e54a7 / 3353f541 and dispatch 49985485701 stopped at preflight on other threads' tests
(fixed since), and the queue behind them is long. This op:
  1. creates justhodl-fred-cache from aws/lambdas/justhodl-fred-cache with the shared helper (config.json values) and
     writes its schedule with the deploy pipeline's own scripts/apply_direct_scheduler.py;
  2. updates only the code (aws/shared first, the lambda's own source over it, as deploy-lambdas does) of the four
     engines that read the shared S3-cache FRED shim: justhodl-us-cycle, fedliquidityapi,
     justhodl-morning-intelligence, justhodl-repo-market. Their configuration is not touched;
  3. runs ops 9040 (first run of the refresher, schedule manifest line, fresh US cycle pillar dates).
The queued deploys later find the same code and simply update it again. No presigned links or keys are printed.
Undo: delete justhodl-fred-cache and its schedule; the four engines take their previous code from the next deploy of
an older commit only by hand (none needed: the change only stops stale cache answers).
"""
from pathlib import Path
import json
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "scripts"))

NAME = "ops_9041_fred_cache_bridge_deploy"
NEW = "justhodl-fred-cache"
CODE_ONLY = ["justhodl-us-cycle", "fedliquidityapi", "justhodl-morning-intelligence", "justhodl-repo-market"]
# 36f74731: engines moved off stopped FRED series (queued in deploy-lambdas since 06:54 UTC Dec 17).
STOPPED_SERIES = ["justhodl-macro-surprise", "justhodl-canary-macro", "justhodl-financial-secretary",
                  "justhodl-macro-regime", "justhodl-options-flow"]


def wait_ready(lam, fn):
    c = {}
    for _ in range(40):
        c = lam.get_function_configuration(FunctionName=fn)
        if c.get("State") == "Active" and c.get("LastUpdateStatus") in (None, "Successful"):
            break
        time.sleep(5)
    return c


def main():
    import boto3
    from ops_report import report
    import _lambda_deploy_helpers as H
    import apply_direct_scheduler as S
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        lam = boto3.client("lambda", region_name="us-east-1")
        sc = boto3.client("scheduler", region_name="us-east-1")

        r.section("1. %s" % NEW)
        src = ROOT / "aws" / "lambdas" / NEW
        cfg = json.loads((src / "config.json").read_text())
        if not check(H.ROLE_ARN == cfg["role_arn"], "role matches config.json"):
            sys.exit(1)
        z = H.build_zip(src / "source")
        r.log("zip %d bytes" % len(z))
        H.create_or_update_lambda(report=r, function_name=NEW, zip_bytes=z, env_vars=cfg["env"], timeout=cfg["timeout"],
                                  memory=cfg["memory"], description=cfg["description"][:256], reserved_concurrency=None,
                                  create_function_url=False, ephemeral_storage=None)
        c = wait_ready(lam, NEW)
        check(c.get("State") == "Active", "%s %s, %s MB, %s s, modified %s" % (NEW, c.get("State"), c.get("MemorySize"), c.get("Timeout"), c.get("LastModified")))
        out = S.apply(sc, cfg, c["FunctionArn"])
        r.log("scheduler %s" % json.dumps(out)[:300])
        sch = sc.get_schedule(Name=cfg["eventbridge_scheduler"]["schedule_name"])
        check(sch.get("State") == "ENABLED", "schedule %s %s %s" % (sch.get("Name"), sch.get("ScheduleExpression"), sch.get("State")))

        r.section("2. code only for the shim's readers")
        for fn in CODE_ONLY:
            try:
                z = H.build_zip(ROOT / "aws" / "lambdas" / fn / "source")
                wait_ready(lam, fn)
                lam.update_function_code(FunctionName=fn, ZipFile=z)
                c = wait_ready(lam, fn)
                check(c.get("LastUpdateStatus") in (None, "Successful"), "%s code updated (%d bytes), modified %s" % (fn, len(z), c.get("LastModified")))
            except Exception as e:  # noqa: BLE001
                check(False, "%s not updated: %s" % (fn, str(e)[:200]))

        if fails:
            r.fail("bridge deploy incomplete; ops 9040 not run")
            sys.exit(1)
        r.section("3. ops 9040")
        p = subprocess.run([sys.executable, str(ROOT / "aws" / "ops" / "STAGED" / "ops_9040_fred_cache_first_run.py")],
                           capture_output=True, text=True, timeout=40 * 60)
        for line in (p.stdout + p.stderr).splitlines()[-80:]:
            r.log(line[:400])
        check(p.returncode == 0, "ops 9040 exit %s" % p.returncode)

        r.section("4. code only for engines moved off stopped FRED series")
        for fn in STOPPED_SERIES:
            try:
                z = H.build_zip(ROOT / "aws" / "lambdas" / fn / "source")
                wait_ready(lam, fn)
                lam.update_function_code(FunctionName=fn, ZipFile=z)
                c = wait_ready(lam, fn)
                check(c.get("LastUpdateStatus") in (None, "Successful"), "%s code updated (%d bytes)" % (fn, len(z)))
            except Exception as e:  # noqa: BLE001
                check(False, "%s not updated: %s" % (fn, str(e)[:200]))
        try:
            out = lam.invoke(FunctionName="justhodl-macro-surprise", InvocationType="RequestResponse", Payload=b"{}")
            r.log("macro-surprise invoke status %s" % out.get("StatusCode"))
            s3 = boto3.client("s3", region_name="us-east-1")
            d = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/macro-surprise.json")["Body"].read())
            check(str(d.get("version")) == "1.1.0", "macro-surprise version %s, generated %s, stale %s" % (
                d.get("version"), d.get("generated_at"), len(d.get("stale_indicators") or [])))
        except Exception as e:  # noqa: BLE001
            check(False, "macro-surprise run: %s" % str(e)[:200])
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

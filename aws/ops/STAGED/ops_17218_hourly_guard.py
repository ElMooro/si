"""ops 17218 (Khalid 2026-12-24 13:54 UTC: "no anomaly would ever drive my monthly spending above the $600 max budget") - the hourly look at downloads and
database use moves inside AWS (engine justhodl-spend-backstop), because GitHub's timer fires only every 4 to 8 hours.  Creates the engine and its hourly
schedule from its config.json, lets the governor leave it alone, and runs it.  The engine's role may not change who reads the bucket (first run of this
script, 15:48 UTC: AccessDenied), so it only asks; that the GitHub sign-in may refuse an address (192.0.2.1, one that nobody has) and take it back is proven from here.
Way back: delete the schedule justhodl-spend-backstop-hourly and the function; the GitHub run then takes the checks over by itself."""
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
FN, PRIVATE, CONTROL = "justhodl-spend-backstop", "justhodl-ops-private-857687956942", "spend-governor/control.json"


def main():
    import boto3
    from _lambda_deploy_helpers import build_zip
    from ops_report import report
    from botocore.config import Config
    lam, sch, s3 = (boto3.client(x, region_name="us-east-1", config=Config(read_timeout=300, retries={"max_attempts": 0 if x == "lambda" else 4})) for x in ("lambda", "scheduler", "s3"))
    with report("ops_17218_hourly_guard") as r:
        r.heading("ops 17218 - the hourly guard inside AWS")
        cfg = json.loads((ROOT / "aws/lambdas" / FN / "config.json").read_text())
        z = build_zip(ROOT / "aws/lambdas" / FN / "source")
        try:
            lam.get_function(FunctionName=FN)
            lam.update_function_code(FunctionName=FN, ZipFile=z, Architectures=cfg["architectures"])
            r.log("engine updated")
        except lam.exceptions.ResourceNotFoundException:
            lam.create_function(FunctionName=FN, Runtime=cfg["runtime"], Role=cfg["role"], Handler=cfg["handler"], Code={"ZipFile": z}, Description=cfg["description"],
                                Timeout=cfg["timeout"], MemorySize=cfg["memory"], Architectures=cfg["architectures"])
            r.log("engine created")
        for _ in range(60):
            c = lam.get_function_configuration(FunctionName=FN)
            if c["State"] == "Active" and c.get("LastUpdateStatus") != "InProgress":
                break
            time.sleep(1.5)
        lam.put_function_concurrency(FunctionName=FN, ReservedConcurrentExecutions=1)
        control = json.loads(s3.get_object(Bucket=PRIVATE, Key=CONTROL)["Body"].read())
        s = cfg["eventbridge_scheduler"]
        was = json.dumps(control, sort_keys=True)
        fns = control.get("exempt_functions") or ["justhodl-guardrail-notify", "justhodl-supabase-keepalive", "justhodl-dr-snapshot"]
        control["exempt_functions"] = fns + [x for x in [FN] if x not in fns]
        cad = control.get("cadence_exempt") or []
        control["cadence_exempt"] = cad + [x for x in ["sched:" + s["schedule_name"]] if x not in cad]
        if json.dumps(control, sort_keys=True) != was:
            s3.put_object(Bucket=PRIVATE, Key=CONTROL, Body=json.dumps(control, indent=1, sort_keys=True).encode(), ContentType="application/json", ServerSideEncryption="AES256")
            r.log("the governor leaves the guard and its hourly schedule alone")

        def ask(payload):
            x = lam.invoke(FunctionName=FN, Payload=json.dumps(payload).encode())
            body = json.loads(x["Payload"].read())
            return {"ok": False, "failed": str(body.get("errorType"))} if x.get("FunctionError") else body
        sys.path.insert(0, str(ROOT / "scripts"))
        import spend_backstop as sb
        here = sb.Run(sb.utc_now(), key=sb.FLOW)
        had, before = list(here.state.get("denied") or []), here.policy()
        try:
            here.deny(had + ["192.0.2.1"])
            refused = any(x.get("Sid") == sb.SID and "192.0.2.1" in str(x["Condition"]) for x in here.policy()["Statement"])
        finally:
            here.deny(had)
        same = here.policy() == before
        r.log("the run outside AWS may refuse an address on the live bucket: %s; policy afterwards as before: %s" % (refused, same))
        look, run = ask({"action": "look"}), ask({})
        r.log("the engine's look: ok %s, %s" % (run.get("ok"), "; ".join(run.get("notes") or [])))
        if not (refused and same and look.get("ok") and run.get("ok")):
            r.fail("the guard is not proven, so no schedule was made")
            return 1
        kw = dict(Name=s["schedule_name"], ScheduleExpression=s["cron"], ScheduleExpressionTimezone=s["timezone"], FlexibleTimeWindow={"Mode": "OFF"}, Description=s["description"], State="ENABLED",
                  Target={"Arn": c["FunctionArn"], "RoleArn": s["role_arn"], "Input": json.dumps(s["input"]), "RetryPolicy": {"MaximumRetryAttempts": 2, "MaximumEventAgeInSeconds": 1800}})
        try:
            sch.create_schedule(**kw)
        except sch.exceptions.ConflictException:
            sch.update_schedule(**kw)
        r.ok("hourly schedule on: %s" % sch.get_schedule(Name=s["schedule_name"])["State"])


if __name__ == "__main__":
    raise SystemExit(main())

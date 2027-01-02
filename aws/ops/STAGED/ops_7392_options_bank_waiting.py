#!/usr/bin/env python3
"""ops 7392 - justhodl-options-bank 2.0 (Alpaca lane) is deployed, scheduled and waiting for Khalid's keys.

  1. first_light.prepare(): the function is the repo's byte for byte, Active, equal to config.json; its schedule
     justhodl-options-bank-daily is live; Lambda's own retry is 0; the deployed schedule manifest gains this schedule
     (backup in the private bucket).
  2. The execution role may read the two key parameters (IAM policy simulation, nothing is read).
  3. Whether the two parameters exist (names only from describe_parameters; no value is read or printed).
  4. ONE synchronous run with {"dry_run": true}: without keys it must say it is waiting and write nothing; with keys
     it reads SPY only and writes nothing (dry run).
"""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7392_options_bank_waiting"
FN = "justhodl-options-bank"
ROLE = "arn:aws:iam::857687956942:role/lambda-execution-role"
PARAMS = ["/justhodl/alpaca/api-key-id", "/justhodl/alpaca/api-secret-key"]
ACCOUNT = "857687956942"


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import first_light as FL
    fails = []
    with report(NAME) as r:
        r.heading("Options bank 2.0: deployed, scheduled, waiting for Alpaca's keys")

        def say(t):
            r.log(str(t)[:1800])

        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:1800])
            if not ok:
                fails.append(t)
            return ok

        def stop(t):
            r.fail(str(t)[:900])
            r.kv(failed_checks=len(fails) + 1)
            raise SystemExit(0)

        FL.prepare(r, say, check, stop, FN, ["lambda_function.py", "ob_build.py"])

        r.section("The role may read the keys")
        iam = boto3.client("iam")
        arns = ["arn:aws:ssm:us-east-1:%s:parameter%s" % (ACCOUNT, p) for p in PARAMS]
        try:
            res = iam.simulate_principal_policy(PolicySourceArn=ROLE, ActionNames=["ssm:GetParameter"], ResourceArns=arns)
            for e in res["EvaluationResults"]:
                check(e["EvalDecision"] == "allowed", "%s on %s: %s" % (e["EvalActionName"], e["EvalResourceName"].split("parameter")[-1], e["EvalDecision"]))
        except Exception as e:                       # noqa: BLE001
            r.warn("policy simulation not available to the runner: %s" % type(e).__name__)

        r.section("The key parameters (names only)")
        ssm = boto3.client("ssm", region_name="us-east-1")
        got = ssm.describe_parameters(ParameterFilters=[{"Key": "Name", "Option": "Equals", "Values": PARAMS}]).get("Parameters") or []
        have = {p["Name"]: p.get("Type") for p in got}
        for p in PARAMS:
            say("%s: %s" % (p, ("stored as %s" % have[p]) if p in have else "not stored yet"))
        stored = len(have) == 2

        r.section("One dry run")
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(retries={"max_attempts": 0}, read_timeout=900, connect_timeout=20))
        resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse",
                          Payload=json.dumps({"dry_run": True, "symbols": ["SPY"]}).encode())
        out = json.loads(resp["Payload"].read() or b"{}")
        check(not resp.get("FunctionError"), "the run ended without an error (%s)" % (resp.get("FunctionError") or "none"))
        shown = {k: out.get(k) for k in ("version", "session", "dry_run", "waiting_for_keys", "kept", "not_kept", "contracts", "snapshots_read", "no_session", "stopped", "seconds")}
        say(json.dumps(shown)[:1500])
        if stored:
            check(out.get("kept") == 1 or out.get("no_session"), "with the keys stored, SPY's chain was read and passed the checks (or the day had no session)")
            sample = (out.get("sample") or {}).get("SPY") or {}
            say("SPY sample: %s" % json.dumps({k: sample.get(k) for k in ("contracts", "quoted", "with_iv", "with_delta", "with_open_interest", "traded", "open_interest", "volume", "expirations")}))
        else:
            check(bool(out.get("waiting_for_keys")) and out.get("kept") is None, "without keys the run asks nothing, writes nothing and says it is waiting")
        r.kv(version=out.get("version"), keys_stored=stored, failed_checks=len(fails))
    sys.exit(0)


if __name__ == "__main__":
    main()

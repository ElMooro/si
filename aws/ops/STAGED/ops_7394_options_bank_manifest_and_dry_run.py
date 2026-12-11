#!/usr/bin/env python3
"""ops 7394 - finish what ops 7392 stopped at: declare justhodl-options-bank-daily in the DEPLOYED schedule manifest,
then the checks 7392 did not reach (key permission, key parameters by name, one dry run).

The deployed manifest did not end the way first_light expects, so it is patched as JSON here: parsed, the one entry
from the repo's manifest appended to "schedules", written back in the deployed file's own layout - and only when
re-serialising the deployed manifest unchanged reproduces it byte for byte (so nothing else in it can move). A backup
of the deployed text goes to the private bucket first. Anything unexpected stops before the write.
"""
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7394_options_bank_manifest_and_dry_run"
FN = "justhodl-options-bank"
SCHED = "justhodl-options-bank-daily"
LIVE, PRIVATE, MANIFEST = "justhodl-dashboard-live", "justhodl-ops-private-857687956942", "config/schedule-manifest.json"
ROLE = "arn:aws:iam::857687956942:role/lambda-execution-role"
PARAMS = ["/justhodl/alpaca/api-key-id", "/justhodl/alpaca/api-secret-key"]


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    fails = []
    with report(NAME) as r:
        r.heading("Options bank: the schedule declared, the keys' permission, one dry run")

        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:1800])
            if not ok:
                fails.append(t)
            return ok

        s3 = boto3.client("s3", region_name="us-east-1")
        r.section("1. The deployed schedule manifest")
        old = s3.get_object(Bucket=LIVE, Key=MANIFEST)["Body"].read().decode("utf-8")
        r.log("deployed manifest: %d bytes; ends %r" % (len(old), old[-60:]))
        doc = json.loads(old)
        r.log("sections: %s; schedules %d, rules %d" % (list(doc), len(doc.get("schedules") or []), len(doc.get("rules") or [])))
        layout = None
        for ind in (1, 2, None):
            for ea in (False, True):
                for nl in ("\n", ""):
                    if json.dumps(doc, indent=ind, ensure_ascii=ea) + nl == old:
                        layout = (ind, ea, nl)
        r.log("layout that reproduces it byte for byte: %s" % (layout,))
        have = [e for e in doc.get("schedules") or [] if e.get("name") == SCHED]
        repo = json.loads((ROOT / MANIFEST).read_text(encoding="utf-8"))
        mine = [e for e in repo["schedules"] if e.get("name") == SCHED]
        if have:
            check(have[0].get("expr") == mine[0]["expr"], "the deployed manifest already declares %s %s" % (SCHED, have[0].get("expr")))
        elif not check(layout is not None and len(mine) == 1, "the deployed manifest can be patched without moving anything else"):
            pass
        else:
            doc["schedules"].append(mine[0])
            new = json.dumps(doc, indent=layout[0], ensure_ascii=layout[1]) + layout[2]
            again = json.loads(new)
            same = again["schedules"][:-1] == json.loads(old)["schedules"] and all(again[k] == json.loads(old)[k] for k in again if k != "schedules")
            if check(same and again["schedules"][-1] == mine[0], "the patched manifest is the deployed one plus this schedule"):
                stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
                s3.put_object(Bucket=PRIVATE, Key="backups/schedule-manifest/%s/schedule-manifest.json" % stamp, Body=old.encode("utf-8"), ServerSideEncryption="AES256")
                s3.put_object(Bucket=LIVE, Key=MANIFEST, Body=new.encode("utf-8"), ContentType="application/json", CacheControl="no-cache")
                r.ok("manifest uploaded with %s %s; backup backups/schedule-manifest/%s/ in the private bucket" % (SCHED, mine[0]["expr"], stamp))

        r.section("2. The role may read the keys")
        try:
            res = boto3.client("iam").simulate_principal_policy(
                PolicySourceArn=ROLE, ActionNames=["ssm:GetParameter"],
                ResourceArns=["arn:aws:ssm:us-east-1:857687956942:parameter%s" % p for p in PARAMS])
            for e in res["EvaluationResults"]:
                check(e["EvalDecision"] == "allowed", "ssm:GetParameter on %s: %s" % (e["EvalResourceName"].split("parameter")[-1], e["EvalDecision"]))
        except Exception as e:                       # noqa: BLE001
            r.warn("policy simulation not available to the runner: %s" % type(e).__name__)

        r.section("3. The key parameters (names only, no value is read)")
        got = boto3.client("ssm", region_name="us-east-1").describe_parameters(
            ParameterFilters=[{"Key": "Name", "Option": "Equals", "Values": PARAMS}]).get("Parameters") or []
        have = {p["Name"]: p.get("Type") for p in got}
        for p in PARAMS:
            r.log("%s: %s" % (p, ("stored as %s" % have[p]) if p in have else "not stored yet"))
        stored = len(have) == 2

        r.section("4. One dry run of SPY")
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(retries={"max_attempts": 0}, read_timeout=900, connect_timeout=20))
        resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=json.dumps({"dry_run": True, "symbols": ["SPY"]}).encode())
        out = json.loads(resp["Payload"].read() or b"{}")
        check(not resp.get("FunctionError"), "the run ended without an error (%s)" % (resp.get("FunctionError") or "none"))
        r.log(json.dumps({k: out.get(k) for k in ("version", "session", "dry_run", "waiting_for_keys", "kept", "not_kept", "contracts", "snapshots_read", "no_session", "stopped", "seconds")})[:1500])
        if stored:
            check(out.get("kept") == 1 or bool(out.get("no_session")), "with the keys stored, SPY's chain was read and passed the checks (or the day had no session)")
            r.log("SPY sample: %s" % json.dumps((out.get("sample") or {}).get("SPY") or {})[:1200])
        else:
            check(bool(out.get("waiting_for_keys")) and out.get("kept") is None, "without keys the run asks nothing, writes nothing and says it is waiting")
        r.kv(version=out.get("version"), keys_stored=stored, failed_checks=len(fails))
    sys.exit(0)


if __name__ == "__main__":
    main()

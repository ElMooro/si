"""ops 18417 (read only) - failing-engines task, Dec 27: do the risk sizer and the portfolio snapshot run from a published
version or alias whose settings were frozen before the Dec 25 secret change? Lists aliases, versions (with whether their
setting equals the current secret, as a boolean), the EventBridge rules / Scheduler schedules that start them and the ARN they
call. No value is printed."""
from pathlib import Path
import hashlib
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
H = lambda v: hashlib.sha256((v or "").encode()).hexdigest()  # noqa: E731


def main():
    import boto3
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    ev = boto3.client("events", region_name="us-east-1")
    sch = boto3.client("scheduler", region_name="us-east-1")
    cur = H(boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/api-admin/token", WithDecryption=True)["Parameter"]["Value"])
    with report("ops_18417_frozen_version_check") as r:
        r.heading("ops 18417 - frozen versions")
        for fn in ("justhodl-risk-sizer", "justhodl-portfolio-snapshot", "justhodl-watchlist"):
            r.section(fn)
            for a in lam.list_aliases(FunctionName=fn).get("Aliases", []):
                r.log("alias %s -> version %s" % (a["Name"], a["FunctionVersion"]))
            for v in lam.list_versions_by_function(FunctionName=fn).get("Versions", [])[-6:]:
                env = (v.get("Environment") or {}).get("Variables") or {}
                r.log("version %s modified=%s secret_current=%s" % (v["Version"], v.get("LastModified", "")[:16], H(env.get("JH_SERVICE_TOKEN")) == cur if "JH_SERVICE_TOKEN" in env else "no setting"))
            arn = lam.get_function_configuration(FunctionName=fn)["FunctionArn"]
            for name in ev.list_rule_names_by_target(TargetArn=arn).get("RuleNames", []):
                r.log("rule (unqualified target) %s" % name)
            try:
                pol = json.loads(lam.get_policy(FunctionName=fn)["Policy"])
                for s in pol.get("Statement", []):
                    r.log("may be invoked by %s from %s" % (s.get("Principal"), str((s.get("Condition") or {}).get("ArnLike", ""))[:160]))
            except Exception as e:  # noqa: BLE001
                r.log("policy: %s" % type(e).__name__)
        r.section("scheduler schedules naming these engines")
        for page in sch.get_paginator("list_schedules").paginate():
            for s in page["Schedules"]:
                t = (s.get("Target") or {}).get("Arn", "")
                if "risk-sizer" in t or "portfolio-snapshot" in t or "risk-sizer" in s["Name"] or "portfolio-snapshot" in s["Name"]:
                    r.log("%s %s -> %s" % (s["Name"], s.get("State"), t.split(":function:")[-1]))


if __name__ == "__main__":
    main()

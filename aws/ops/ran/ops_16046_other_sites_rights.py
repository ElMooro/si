"""ops 16046 - read-only: the roles in the account that a site host or a builder may take on (not JustHodl's own by name), what they may do, and whether that reaches JustHodl's
data; and all engines of Amazon's other US regions. Findings sealed."""
from pathlib import Path
import json
import sys
import urllib.parse

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws/ops/checks"), str(ROOT / "aws/ops")]
import sealed_report  # noqa: E402
from ops_report import report  # noqa: E402
from reach import Reach  # noqa: E402


def main():
    s, out = boto3.Session(region_name="us-east-1"), []
    r = Reach(s)
    with report("ops_16046_other_sites_rights") as rep:
        for x in [x for p in r.iam.get_paginator("list_roles").paginate() for x in p["Roles"]]:
            t = x["AssumeRolePolicyDocument"]
            t = t if isinstance(t, dict) else json.loads(urllib.parse.unquote(t))
            who = json.dumps([q.get("Principal") for q in t["Statement"]])
            if any(h in who for h in ("amplify", "codebuild", "apprunner", "ec2.amazonaws", "ecs-tasks", "elasticbeanstalk", "lightsail")) or x["CreateDate"].isoformat() > "2026-12-24":
                try:
                    names = [a["PolicyName"] for a in r.iam.list_attached_role_policies(RoleName=x["RoleName"])["AttachedPolicies"]] + r.iam.list_role_policies(RoleName=x["RoleName"])["PolicyNames"]
                except Exception as e:  # noqa: BLE001
                    names = [type(e).__name__]
                out.append(" ".join(map(str, ("role", x["RoleName"], x["CreateDate"].date(), who, names, "last used", (x.get("RoleLastUsed") or {}).get("LastUsedDate")))))
        for region in ("us-east-2", "us-west-1", "us-west-2"):
            try:
                out.append("%s engines %s" % (region, [f["FunctionName"] for p in s.client("lambda", region_name=region).get_paginator("list_functions").paginate() for f in p["Functions"]][:40]))
            except Exception as e:  # noqa: BLE001
                out.append("%s %s" % (region, type(e).__name__))
        rep.lines.append("```\n" + sealed_report.seal("\n".join(out)) + "```\n")
        rep.log("done, sealed: %d lines" % len(out))


if __name__ == "__main__":
    main()

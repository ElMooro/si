"""ops 16052 - the undo of ops 16051: takes the one inline policy off the other site's two hosting roles; what they could do before is back at once. Run it only on Khalid's word."""
from pathlib import Path
import sys

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws/ops/checks"), str(ROOT / "aws/ops")]
import keep_out as k  # noqa: E402
from ops_report import report  # noqa: E402


def main():
    iam = boto3.client("iam")
    with report("ops_16052_let_the_other_site_in_again") as rep:
        for r in [r["RoleName"] for p in iam.get_paginator("list_roles").paginate() for r in p["Roles"] if r["RoleName"].startswith(k.HOST)]:
            if k.POLICY in iam.list_role_policies(RoleName=r)["PolicyNames"]:
                iam.delete_role_policy(RoleName=r, PolicyName=k.POLICY)
                rep.log("taken off one role")


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""ops 7422 - AWS step 1 for support case 179695706500222: make the flagged access key of IAM user OPENBB
INACTIVE (AWS asks to disable, not delete; it can be switched back on in the IAM console if something breaks).

Khalid 2026-12-11 04:24 UTC: "Run the read only check to investigate the openbb key ... and do whatever aws want
us to do to fix this situation". ops 7421 (read-only) showed no JustHodl engine, workflow or worker uses this user.

Nothing is deleted. Re-runnable: changes nothing once the key is inactive. Proof: the key's status is read back.
"""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7422_openbb_key_deactivate"
FLAGGED = "AKIA...SCQWI"  # masked 2026-12-11 after the key was deleted (ops 7423); secret scan blocks full key ids
USER = "OPENBB"


def main():
    import boto3
    from ops_report import report
    iam = boto3.client("iam")
    ok = False
    with report(NAME) as r:
        r.heading("ops 7422 - make the flagged OPENBB access key inactive")
        keys = {k["AccessKeyId"]: k for k in iam.list_access_keys(UserName=USER)["AccessKeyMetadata"]}
        if FLAGGED not in keys:
            r.fail("flagged key not found on user %s (keys: %d)" % (USER, len(keys)))
        else:
            before = keys[FLAGGED]["Status"]
            r.log("before: %s" % before)
            if before != "Inactive":
                iam.update_access_key(UserName=USER, AccessKeyId=FLAGGED, Status="Inactive")
                r.log("update_access_key Status=Inactive sent")
            after = {k["AccessKeyId"]: k["Status"] for k in
                     iam.list_access_keys(UserName=USER)["AccessKeyMetadata"]}[FLAGGED]
            r.log("after (read back): %s" % after)
            others = [("..." + k[-4:], v["Status"]) for k, v in keys.items() if k != FLAGGED]
            r.log("other keys on %s: %s" % (USER, others))
            ok = after == "Inactive"
            if ok:
                r.ok("flagged key is inactive; nothing deleted")
            else:
                r.fail("key still %s" % after)
    if not ok:
        sys.exit(1)


if __name__ == "__main__":
    main()

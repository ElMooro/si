#!/usr/bin/env python3
"""ops 7423 - finish AWS support case 179695706500222 (compromised OPENBB key).

Khalid 2026-12-11 04:46 UTC, answering "Should I delete it? The old OpenBB user also has a second key unused since
February and two stopped servers from May 2025, which I can remove too.":
  "Yes remove both of them and send aws the response and do all the steps necessary to resolve this manner"

Steps (each read back):
  1. delete the flagged access key AKIA...SCQWI of IAM user OPENBB (already Inactive since ops 7422)
  2. delete the OPENBB user's other access key (unused since 2026-02-20)
  3. terminate the two STOPPED us-east-1 instances named "web server" and "OpenBB Server" (launched May 2025),
     recording what they were first (type, AMI, volumes, key pair, Elastic IPs)
  4. only if 1-3 all succeeded: post the reply Khalid saw on the support case, with one added sentence saying 1-3
     were done; read the case's communications back.
The OPENBB user itself, its policies, key pairs and anything else are left alone.
Public repo: other key ids are shown as ...last4, IPs masked.
"""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7423_openbb_cleanup_and_case_reply"
FLAGGED = "AKIA...SCQWI"  # masked 2026-12-11 after the key was deleted (ops 7423); secret scan blocks full key ids
USER = "OPENBB"
SERVER_NAMES = {"web server", "OpenBB Server"}
CASE_DISPLAY_ID = "179695706500222"

BODY = """Hello,

I have made the exposed access key AKIA...SCQWI for IAM user OPENBB inactive. None of my systems use that user, so no replacement key was needed.

I reviewed the account's IAM users, roles and policies and found no users, access keys, login profiles, roles or policies that I didn't create. I checked every region for EC2 instances, spot requests, fleets, launch templates and Lambda functions and found nothing unexpected. My charges this month look normal, about $5 to $10 a day, all in us-east-1. MFA is enabled on the root user.

I have since deleted the exposed key and the other, unused access key on the OPENBB user, and terminated two old stopped EC2 instances from May 2025 that I no longer use.

Please let me know if you need anything else to lift the restrictions on my account.

Khalid"""


def mask_ip(ip):
    p = (ip or "").split(".")
    return ".".join(p[:2] + ["x", "x"]) if len(p) == 4 else "?"


def name_of(inst):
    for t in inst.get("Tags") or []:
        if t["Key"] == "Name":
            return t["Value"]
    return ""


def main():
    import boto3
    from ops_report import report
    iam = boto3.client("iam")
    ec2 = boto3.client("ec2", region_name="us-east-1")
    done = {"flagged": False, "second": False, "servers": False}
    with report(NAME) as r:
        r.heading("ops 7423 - delete OPENBB keys, terminate 2 old servers, reply on case %s" % CASE_DISPLAY_ID)

        r.section("1-2. OPENBB access keys")
        try:
            keys = iam.list_access_keys(UserName=USER)["AccessKeyMetadata"]
            r.log("before: %s" % [(k["AccessKeyId"] if k["AccessKeyId"] == FLAGGED else "..." + k["AccessKeyId"][-4:],
                                   k["Status"]) for k in keys])
            for k in keys:
                kid = k["AccessKeyId"]
                label = kid if kid == FLAGGED else "..." + kid[-4:]
                if kid != FLAGGED:
                    lu = iam.get_access_key_last_used(AccessKeyId=kid)["AccessKeyLastUsed"]
                    r.log("%s last used %s %s" % (label, lu.get("LastUsedDate"), lu.get("ServiceName")))
                iam.delete_access_key(UserName=USER, AccessKeyId=kid)
                r.log("deleted %s" % label)
            after = iam.list_access_keys(UserName=USER)["AccessKeyMetadata"]
            r.log("after (read back): %d keys on %s" % (len(after), USER))
            ids = {k["AccessKeyId"] for k in after}
            done["flagged"] = FLAGGED not in ids
            done["second"] = len(after) == 0
            if done["flagged"] and done["second"]:
                r.ok("both OPENBB access keys deleted")
            else:
                r.fail("keys still present: %d" % len(after))
        except Exception as e:
            r.fail("keys: %s" % e)

        r.section("3. Two stopped servers from May 2025")
        try:
            res = ec2.describe_instances(Filters=[{"Name": "tag:Name", "Values": sorted(SERVER_NAMES)}])
            insts = [i for rv in res["Reservations"] for i in rv["Instances"]
                     if i["State"]["Name"] != "terminated"]
            targets = []
            for i in insts:
                nm = name_of(i)
                vols = [(m["Ebs"]["VolumeId"][-6:], m["Ebs"].get("DeleteOnTermination")) for m in i.get("BlockDeviceMappings", [])]
                sizes = []
                for m in i.get("BlockDeviceMappings", []):
                    v = ec2.describe_volumes(VolumeIds=[m["Ebs"]["VolumeId"]])["Volumes"][0]
                    sizes.append("%sGB %s" % (v["Size"], v["VolumeType"]))
                r.log("%s | %s | %s | state %s | launched %s | AMI %s | key %s | volumes %s %s | public ip %s" % (
                    nm, "..." + i["InstanceId"][-6:], i["InstanceType"], i["State"]["Name"], i["LaunchTime"],
                    i.get("ImageId"), i.get("KeyName"), vols, sizes, mask_ip(i.get("PublicIpAddress"))))
                if i["State"]["Name"] == "stopped" and str(i["LaunchTime"]).startswith("2025") and nm in SERVER_NAMES:
                    targets.append(i["InstanceId"])
            eips = ec2.describe_addresses()["Addresses"]
            for a in eips:
                r.log("Elastic IP %s associated with %s" % (mask_ip(a.get("PublicIp")),
                                                           ("..." + a["InstanceId"][-6:]) if a.get("InstanceId") else "nothing"))
            if len(targets) != 2:
                r.fail("expected 2 stopped 2025 servers, found %d; terminated nothing" % len(targets))
            else:
                out = ec2.terminate_instances(InstanceIds=targets)["TerminatingInstances"]
                for t in out:
                    r.log("terminate ...%s: %s -> %s" % (t["InstanceId"][-6:], t["PreviousState"]["Name"],
                                                          t["CurrentState"]["Name"]))
                states = {i["InstanceId"]: i["State"]["Name"] for rv in
                          ec2.describe_instances(InstanceIds=targets)["Reservations"] for i in rv["Instances"]}
                r.log("read back: %s" % {"..." + k[-6:]: v for k, v in states.items()})
                done["servers"] = all(v in ("shutting-down", "terminated") for v in states.values())
                if done["servers"]:
                    r.ok("both old servers terminating")
                else:
                    r.fail("servers not terminating: %s" % states)
        except Exception as e:
            r.fail("servers: %s" % e)

        r.section("4. Reply on support case %s" % CASE_DISPLAY_ID)
        if not all(done.values()):
            r.warn("not sent: steps 1-3 did not all succeed (%s)" % done)
        else:
            try:
                sup = boto3.client("support", region_name="us-east-1")
                cases = sup.describe_cases(displayId=CASE_DISPLAY_ID, includeResolvedCases=True)["cases"]
                if not cases:
                    r.fail("case not found by display id")
                else:
                    c = cases[0]
                    r.log("case: %s | status %s | subject %s" % (c.get("displayId"), c.get("status"), c.get("subject")))
                    sup.add_communication_to_case(caseId=c["caseId"], communicationBody=BODY)
                    r.log("communication added")
                    comms = sup.describe_communications(caseId=c["caseId"], maxResults=5)["communications"]
                    mine = [x for x in comms if x.get("body", "").strip().startswith("Hello,") and FLAGGED in x.get("body", "")]
                    r.log("read back: %d recent communications, ours present: %s (submitted %s)" % (
                        len(comms), bool(mine), mine[0].get("timeCreated") if mine else None))
                    if mine:
                        r.ok("reply posted on the case")
                    else:
                        r.fail("reply not found on read back")
            except Exception as e:
                r.fail("support: %s" % e)
    if not all(done.values()):
        sys.exit(1)


if __name__ == "__main__":
    main()

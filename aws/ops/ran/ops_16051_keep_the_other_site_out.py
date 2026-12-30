"""ops 16051 - Khalid, 2026-12-30 15:50 UTC, asked whether to block the other site's hosting permission from JustHodl's data and leave the rest of its access as it is: "Yes, block it".
Puts one inline policy of refusals (aws/ops/checks/keep_out.py) on its two hosting roles. Before: a copy of what they may do now goes to the private bucket, and Amazon's own simulator
must say that everything of JustHodl's would be refused and everything else stays as it was; otherwise nothing is changed. After: the same questions to the real roles.
Undo: ops_16052_let_the_other_site_in_again.py (takes the one policy off). Findings sealed."""
from datetime import datetime, timezone
from pathlib import Path
import json
import sys
import time

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws/ops/checks"), str(ROOT / "aws/ops")]
import keep_out as k  # noqa: E402
import sealed_report  # noqa: E402
from ops_report import report  # noqa: E402

PRIVATE = "justhodl-ops-private-857687956942"


def main():
    s = boto3.Session(region_name="us-east-1")
    c = lambda n: s.client(n)  # noqa: E731
    iam, account, out = c("iam"), c("sts").get_caller_identity()["Account"], []
    names = lambda cl, op, key, f=None, **q: [x if f is None else x[f] for p in cl.get_paginator(op).paginate(**q) for x in p[key]]  # noqa: E731
    with report("ops_16051_keep_the_other_site_out") as rep:
        def end(word):
            rep.lines.append("```\n" + sealed_report.seal("\n".join(map(str, out))) + "```\n")
            rep.log(word)
        roles = [r for r in names(iam, "list_roles", "Roles", "RoleName") if r.startswith(k.HOST)]
        site = roles[0][len(k.HOST):].split("-")[0] if roles else ""
        if len(roles) != 2 or len(site) < 3 or any(not r.startswith(k.HOST + site + "-") for r in roles):
            return end("nothing changed: these are not the two roles of one site")
        have = {"buckets": [b["Name"] for b in c("s3").list_buckets()["Buckets"]], "tables": names(c("dynamodb"), "list_tables", "TableNames"), "secrets": names(c("secretsmanager"), "list_secrets", "SecretList", "Name"),
                "functions": names(c("lambda"), "list_functions", "Functions", "FunctionName"), "domains": names(c("sagemaker"), "list_domains", "Domains", "DomainId"),
                "machines": names(c("stepfunctions"), "list_state_machines", "stateMachines", "name")}
        words = {site}
        for f in have["functions"]:                                          # another project's engine says so by its tag
            if not k.OURS.match(f):
                words.add(c("lambda").list_tags(Resource="arn:aws:lambda:us-east-1:%s:function:%s" % (account, f)).get("Tags", {}).get("project"))
        words = sorted(w for w in words if w and not k.OURS.match(w))
        theirs = k.others(words)
        out.append("other projects: %s" % words)
        ec2 = [i for p in c("ec2").get_paginator("describe_instances").paginate() for r in p["Reservations"] for i in r["Instances"]]
        have["disks"] = ["instance/" + i["InstanceId"] for i in ec2] + ["volume/" + v["VolumeId"] for p in c("ec2").get_paginator("describe_volumes").paginate() for v in p["Volumes"]]
        params = names(c("ssm"), "describe_parameters", "Parameters", "Name")
        doc = k.policy(account, have, theirs)
        text = json.dumps(doc, separators=(",", ":"))
        out += ["roles %s" % roles, "policy of %d characters" % len(text), json.dumps(doc, indent=0)]
        ar = lambda service, kind, n: "arn:aws:%s:us-east-1:%s:%s%s" % (service, account, kind, n)  # noqa: E731
        ours = lambda x: [n for n in x if not theirs.search(n)]  # noqa: E731
        must_refuse = [(["s3:GetObject", "s3:PutObject"], ["arn:aws:s3:::%s/data/x.json" % n for n in ours(have["buckets"])]), (["s3:ListBucket", "s3:PutBucketPolicy", "s3:DeleteBucketPolicy"], ["arn:aws:s3:::" + n for n in ours(have["buckets"])]),
                       (["dynamodb:GetItem", "dynamodb:Scan", "dynamodb:ExportTableToPointInTime"], [ar("dynamodb", "table/", n) for n in ours(have["tables"])]),
                       (["ssm:GetParameter", "ssm:GetParametersByPath", "ssm:GetParameterHistory", "ssm:PutParameter"], [ar("ssm", "parameter", n if n.startswith("/") else "/" + n) for n in ours(params)]), (["ssm:GetParametersByPath"], [ar("ssm", "parameter", "")]),
                       (["secretsmanager:GetSecretValue"], [ar("secretsmanager", "secret:", n + "-AbCdEf") for n in ours(have["secrets"])]),
                       (["lambda:InvokeFunction", "lambda:GetFunction", "lambda:GetFunctionConfiguration", "lambda:UpdateFunctionCode", "lambda:AddPermission"], [ar("lambda", "function:", n) for n in ours(have["functions"])]),
                       (["lambda:ListFunctions"], ["*"]), (["logs:FilterLogEvents", "logs:GetLogEvents"], [ar("logs", "log-group:/aws/lambda/", n + ":*") for n in have["functions"] if k.OURS.match(n)][:200]),
                       (["ec2:StartInstances"], [ar("ec2", "", n) for n in have["disks"] if n.startswith("instance")]), (["ec2:CreateSnapshot"], [ar("ec2", "", n) for n in have["disks"] if n.startswith("volume")]),
                       (["states:StartExecution"], [ar("states", "stateMachine:", n) for n in have["machines"]])]
        can_never = [(["iam:DeleteRolePolicy", "iam:PutRolePolicy", "iam:DetachRolePolicy", "iam:AttachRolePolicy", "iam:UpdateAssumeRolePolicy", "iam:CreateRole", "iam:CreateUser", "iam:CreateAccessKey", "iam:PassRole"], ["*"])]
        must_stay = [(["amplify:CreateDeployment", "amplify:StartDeployment", "amplify:GetApp", "cloudfront:CreateInvalidation", "cloudfront:GetDistribution", "acm:DescribeCertificate", "route53:ListHostedZones", "s3:ListAllMyBuckets", "s3:CreateBucket",
                       "logs:DescribeLogGroups", "cloudwatch:PutMetricData", "cloudformation:CreateStack", "lambda:CreateFunction", "ssm:DescribeParameters", "kms:Decrypt", "sts:GetCallerIdentity", "iam:CreateServiceLinkedRole", "iam:ListRoles"], ["*"]),
                     (["s3:GetObject", "s3:PutObject"], ["arn:aws:s3:::%s-files/x" % site, "arn:aws:s3:::amplify-%s/x" % site, "arn:aws:s3:::usgs-lidar-public/x"]), (["logs:CreateLogStream", "logs:PutLogEvents", "logs:GetLogEvents"], [ar("logs", "log-group:/aws/amplifygen3/" + site, ":*")]),
                     (["dynamodb:PutItem"], [ar("dynamodb", "table/", site + "-leads")]), (["ssm:GetParameter", "ssm:PutParameter"], [ar("ssm", "parameter/", site + "/KEY")]), (["secretsmanager:GetSecretValue"], [ar("secretsmanager", "secret:", site + "-AbCdEf")]),
                     (["lambda:InvokeFunction", "lambda:UpdateFunctionCode"], [ar("lambda", "function:", site + "-server")])]

        def ask(questions, how):
            said = {}
            for acts, res in questions:
                for i in range(0, len(res), 40):
                    m, more = {}, True
                    while more:
                        x = how(ActionNames=acts, ResourceArns=res[i:i + 40], **m)
                        said.update({(e["EvalActionName"], q["EvalResourceName"]): q["EvalResourceDecision"] for e in x["EvaluationResults"] for q in (e.get("ResourceSpecificResults") or [{"EvalResourceName": e["EvalResourceName"], "EvalResourceDecision": e["EvalDecision"]}])})
                        more = x.get("IsTruncated")
                        m = {"Marker": x["Marker"]} if more else {}
            return said

        def verdict(how):
            a, b, n = ask(must_refuse, how), ask(must_stay, how), ask(can_never, how)
            bad = ["STILL OPEN %s %s" % x for x, y in a.items() if y != "explicitDeny"] + ["LOST %s %s" % x for x, y in b.items() if y != "allowed"] + ["COULD LIFT IT %s %s" % x for x, y in n.items() if y == "allowed"]
            return len(a), len(b), len(n), bad
        attached = {r: iam.list_attached_role_policies(RoleName=r)["AttachedPolicies"] for r in roles}
        inline = {r: {n: iam.get_role_policy(RoleName=r, PolicyName=n)["PolicyDocument"] for n in iam.list_role_policies(RoleName=r)["PolicyNames"]} for r in roles}
        if len(roles) != 2 or len(text) > 10000 or any(set(v) - {k.POLICY} for v in inline.values()) or any([p["PolicyName"] for p in v] != ["PowerUserAccess"] for v in attached.values()):
            out.append("not as expected: %s %s" % (attached, inline))
            return end("nothing changed: the roles or the policy's size are not as expected (%d roles, %d characters)" % (len(roles), len(text)))
        arn = attached[roles[0]][0]["PolicyArn"]
        full = json.dumps(iam.get_policy_version(PolicyArn=arn, VersionId=iam.get_policy(PolicyArn=arn)["Policy"]["DefaultVersionId"])["PolicyVersion"]["Document"])
        n = verdict(lambda **q: iam.simulate_custom_policy(PolicyInputList=[full, text], **q))
        out += ["before, simulated: %d must be refused, %d must stay, %d never" % n[:3], *n[3][:60]]
        if n[3]:
            return end("nothing changed: the simulator found %d answers that are not as wanted" % len(n[3]))
        key = "backups/other-site-roles/%s.json" % datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        c("s3").put_object(Bucket=PRIVATE, Key=key, Body=json.dumps({r: {"role": iam.get_role(RoleName=r)["Role"], "attached": attached[r], "inline": inline[r]} for r in roles}, default=str, indent=1).encode(), ContentType="application/json")
        out.append("copy: " + key)
        for r in sorted(roles):                                              # the preview one first
            iam.put_role_policy(RoleName=r, PolicyName=k.POLICY, PolicyDocument=text)
        time.sleep(20)
        bad = 0
        for r in roles:
            n = verdict(lambda **q: iam.simulate_principal_policy(PolicySourceArn=iam.get_role(RoleName=r)["Role"]["Arn"], **q))
            out += ["%s: %d refused as wanted, %d stay, %d never; not as wanted %d" % (r, n[0], n[1], n[2], len(n[3])), *n[3][:60]]
            bad += len(n[3])
        end("the policy is on %d roles; Amazon's simulator on the real roles: %d questions about our data and keys refused each, %d other rights unchanged, %d answers not as wanted; undo is ops 16052" % (len(roles), n[0], n[1], bad))


if __name__ == "__main__":
    main()

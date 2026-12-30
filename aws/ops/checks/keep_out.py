"""Keep another project's roles out of JustHodl's data and keys, and leave the rest of what they may do as it is (Khalid, 2026-12-30: "Yes, block it").

One inline policy of refusals. It names what is JustHodl's: everything in the account that isn't another project's by name. Names are read from the account when the policy is made,
never written here."""
from collections import defaultdict
import re

POLICY = "keep-out-of-justhodl"
HOST = "AmplifyGen3Execution-"                                                   # how the site host names the roles that it takes on
OURS = re.compile(r"^/?(justhodl|jh)", re.I)


def others(words):
    """What belongs to the account's other projects or to Amazon itself: words = the other projects' own names, read from the account."""
    return re.compile("|".join([*map(re.escape, words), r"amplify", r"^/?aws([-/]|$)"]), re.I)


def short(names, theirs):
    """JustHodl's names as few patterns: its own beginnings, and for older names the words that several share (two words at least), else the name itself."""
    names = sorted({n for n in names if not theirs.search(n)})
    out, groups = {m.group(0).lower() + "*" for m in map(OURS.match, names) if m}, defaultdict(list)
    for n in names:
        if not OURS.match(n):
            w = re.split(r"(?<=[-_/])", n)
            groups["".join(w[:2]) if len(w) > 2 else n].append(n)
    return sorted(out) + sorted((k + "*" if len(v) > 1 else v[0] + "*") for k, v in groups.items())


def policy(account, have, theirs):
    a = lambda service, kind, names: ["arn:aws:%s:*:%s:%s%s" % (service, account, kind, n) for n in short(names, theirs)]  # noqa: E731
    rules = [("Files", "s3:*", ["arn:aws:s3:::" + n for n in short(have["buckets"], theirs)]),
             ("Tables", "dynamodb:*", a("dynamodb", "table/", have["tables"] + ["justhodl-"])),
             ("Keys", ["ssm:*Parameter*"], a("ssm", "parameter/", ["justhodl/"]) + a("ssm", "parameter/", []) + ["arn:aws:ssm:*:%s:parameter/" % account]),
             ("Secrets", "secretsmanager:*", a("secretsmanager", "secret:", have["secrets"] + ["justhodl"])),
             ("Engines", "lambda:*", a("lambda", "function:", have["functions"])),
             ("SettingsOfAllEnginesAtOnce", "lambda:ListFunctions", ["*"]),
             ("Logs", "logs:*", ["arn:aws:logs:*:%s:log-group:/aws/%s*" % (account, k) for k in ("lambda/justhodl", "lambda/jh", "lambda/openbb", "sagemaker/")]),
             ("Models", "sagemaker:*", ["arn:aws:sagemaker:*:%s:*/%s*" % (account, k) for k in ["jh", "justhodl", *have["domains"]]]),
             ("Workers", ["states:*", "codebuild:*", "sns:*", "sqs:*"], ["arn:aws:states:*:%s:*:%s*" % (account, n) for n in have["machines"]] + ["arn:aws:codebuild:*:%s:project/%s*" % (account, k) for k in ("justhodl", "jh")]
              + ["arn:aws:%s:*:%s:%s*" % (s, account, k) for s in ("sns", "sqs") for k in ("justhodl", "jh-")]),
             ("OldComputers", "ec2:*", ["arn:aws:ec2:*:%s:%s" % (account, x) for x in have["disks"]])]
    return {"Version": "2012-10-17", "Statement": [{"Sid": sid, "Effect": "Deny", "Action": act, "Resource": res} for sid, act, res in rules if res]}

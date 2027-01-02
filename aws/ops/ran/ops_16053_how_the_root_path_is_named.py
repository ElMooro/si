"""ops 16053 - read-only: asks Amazon's policy simulator how a refusal of reading every setting at once from the root path has to be written. Made-up names only."""
from pathlib import Path
import json
import sys

import boto3

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "aws/ops"))
from ops_report import report  # noqa: E402

P, A = "arn:aws:ssm:us-east-1:111122223333:parameter", "ssm:GetParametersByPath"


def main():
    iam = boto3.client("iam")
    with report("ops_16053_how_the_root_path_is_named") as rep:
        for name, rule in {"the root itself": {"Resource": [P + "/"]}, "root, any region": {"Resource": ["arn:aws:ssm:*:111122223333:parameter/"]}, "without the slash": {"Resource": [P]}, "both": {"Resource": [P, P + "/"]},
                           "all but toy": {"NotResource": [P + "/toy*"]}, "everything": {"Resource": "*"}}.items():
            docs = [json.dumps({"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": "*", "Resource": "*"}, {"Sid": "no", "Effect": "Deny", "Action": A, **rule}]})]
            said = []
            for res in (P + "/", P, P + "/toy", P + "/toy/a", P + "/ours", P + "/ours/a"):
                try:
                    e = iam.simulate_custom_policy(PolicyInputList=docs, ActionNames=[A], ResourceArns=[res])["EvaluationResults"][0]
                    said.append("%s %s" % (res[len(P):] or "(none)", e["EvalDecision"]))
                except Exception as x:  # noqa: BLE001
                    said.append("%s %s" % (res[len(P):] or "(none)", type(x).__name__))
            rep.log("%s: %s" % (name, ", ".join(said)))


if __name__ == "__main__":
    main()

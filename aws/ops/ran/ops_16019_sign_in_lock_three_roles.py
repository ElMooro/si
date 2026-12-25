"""ops 16019 - three engines with an address of their own (chatgpt-agent-api, fedliquidityapi, macro-financial-intelligence) could
not read the sign-in door's switch or its secret, so once it is on they would refuse the owner's own pages too. Each of their
roles gets one small policy: read those two settings, nothing else. UNDO = True takes the three policies away again."""
from pathlib import Path
import json
import sys

import boto3

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ops_report import report  # noqa: E402

UNDO = False
NAME, ENGINES = "justhodl-sign-in-door-read", ("chatgpt-agent-api", "fedliquidityapi", "macro-financial-intelligence")
READS = ["arn:aws:ssm:us-east-1:857687956942:parameter" + p for p in ("/justhodl/door/mode", "/justhodl/api-admin/token")]
with report("ops_16019_sign_in_lock_three_roles") as rep:
    iam, lam, fault = boto3.client("iam"), boto3.client("lambda", region_name="us-east-1"), False
    for fn in ENGINES:
        role = lam.get_function_configuration(FunctionName=fn)["Role"].rsplit("/", 1)[-1]
        try:
            if UNDO:
                iam.delete_role_policy(RoleName=role, PolicyName=NAME)
            else:
                iam.put_role_policy(RoleName=role, PolicyName=NAME, PolicyDocument=json.dumps({"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": "ssm:GetParameter", "Resource": READS}]}))
                assert iam.get_role_policy(RoleName=role, PolicyName=NAME)
            rep.log(fn + ": " + ("taken away" if UNDO else "may read the door's switch and secret"))
        except Exception as e:  # noqa: BLE001
            fault = True
            rep.log(fn + ": " + type(e).__name__ + " " + str(getattr(e, "response", {}).get("Error", {}).get("Code", "")))
sys.exit(1 if fault else 0)

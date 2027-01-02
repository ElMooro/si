"""Read only: the Fed policy rule monitor from FRED, printed; nothing is written."""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-policy-rule" / "source"))
from ops_report import report  # noqa: E402
import lambda_function as L  # noqa: E402

with report("ops_15155_policy_rule_dry") as r:
    out = L.run({"dry": True}, None, log=r.log)
    r.log("read: %s" % out.get("read"))
    r.log("now %s" % json.dumps(out.get("now")))
    r.log("test %s" % json.dumps(out.get("test")))
    r.log("years %s" % out.get("years"))
    r.ok("dry done")

"""Read only: fund style analysis fitted from the private Sharadar month-end files, printed (weights and fit statistics only); nothing is written."""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-fund-style" / "source"))
from ops_report import report  # noqa: E402
import lambda_function as L  # noqa: E402

with report("ops_15154_fund_style_dry") as r:
    out = L.run({"dry": True}, None, log=r.log)
    r.log("read: %s" % out.get("read"))
    r.log("counts %s month %s" % (out.get("counts"), out.get("month")))
    r.log("test %s" % json.dumps(out.get("test")))
    for t, v in (out.get("sample") or {}).items():
        r.log("sample %s %s" % (t, v))
    r.log("active %s" % out.get("active"))
    r.ok("dry done")

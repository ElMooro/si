"""Read only: the US recession odds monitor from FRED, printed; nothing is written."""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-recession-odds" / "source"))
from ops_report import report  # noqa: E402
import lambda_function as L  # noqa: E402

with report("ops_15158_recession_odds_dry") as r:
    out = L.run({"dry": True}, None, log=r.log)
    r.log("read: %s" % out.get("read"))
    r.log("now %s" % json.dumps(out.get("now")))
    r.log("score %s" % json.dumps(out.get("score")))
    r.log("own model %s" % json.dumps(out.get("own_model")))
    for x in out.get("leads") or []:
        r.log("lead %s" % json.dumps(x))
    r.ok("dry done")

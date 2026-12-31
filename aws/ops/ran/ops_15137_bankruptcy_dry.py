"""Read only: the bankruptcy monitor built from SEC EDGAR full-text search (every month since September 2004), printed; nothing is written."""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-bankruptcy-monitor" / "source"))
from ops_report import report  # noqa: E402
import lambda_function as L  # noqa: E402

with report("ops_15137_bankruptcy_dry") as r:
    out = L.run({"dry": True, "full": True}, None, log=r.log)
    r.log("read: %s" % out.get("read"))
    r.log("counts %s" % out.get("counts"))
    r.log("years %s" % out.get("years"))
    r.log("sectors %s" % out.get("sectors"))
    for x in out.get("recent") or []:
        r.log("recent %s" % json.dumps(x))
    r.log("test %s" % json.dumps(out.get("test")))
    r.ok("dry done")

"""Read only: the world confidence monitor built from the cycle feature store and the index bank, printed; nothing is written."""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-world-confidence" / "source"))
from ops_report import report  # noqa: E402
import lambda_function as L  # noqa: E402

with report("ops_15143_confidence_dry") as r:
    out = L.run({"dry": True}, None, log=r.log)
    r.log("read: %s" % out.get("read"))
    r.log("counts %s newest %s" % (out.get("counts"), out.get("newest")))
    r.log("world %s" % out.get("world"))
    for x in out.get("rows") or []:
        r.log("row %s" % json.dumps(x, ensure_ascii=False))
    r.log("test %s" % json.dumps(out.get("test")))
    r.ok("dry done")

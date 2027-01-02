"""Read only: the jobs breakdown built from today's BLS figures, printed; nothing is written (the private bank is left alone)."""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-jobs-breakdown" / "source"))
from ops_report import report  # noqa: E402
import lambda_function as L  # noqa: E402
import jb_build as B  # noqa: E402
from datetime import date  # noqa: E402

with report("ops_15139_jobs_dry") as r:
    out = L.run({"dry": True, "full": True}, None, log=r.log)
    r.log("read: %s" % out.get("read"))
    r.log("counts %s newest %s missing %s" % (out.get("counts"), out.get("newest"), out.get("missing")))
    r.log("test %s" % json.dumps(out.get("test")))
    key = L.secret(("BLS_API_KEY",), ("/justhodl/bls-api-key", "/justhodl/bls/api-key"))
    s = L.fetch_all(key, 2016, 2026, [c for c, *_ in L.ITEMS] + [c for c, _, _ in L.OTHER], r.log)
    doc = B.build(s, {}, {}, {}, date(2026, 12, 31))
    for x in doc["rows"]:
        r.log("row %s %s lv%s %s v %s m1 %s m3 %s y1 %s (%s%%, prev %s) pct %s off %s" % (x["c"], x["n"][:30], x["lv"], x["m"], x["v"], x["m1"], x["m3"], x["y1"], x["y1p"], x["y1p_prev"], x["pct"], x["off_peak"]))
    for x in doc["other"]:
        r.log("other %s" % json.dumps(x))
    r.log("breadth last %s" % doc["breadth"][-6:])
    r.ok("dry done")

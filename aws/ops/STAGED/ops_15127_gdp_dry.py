"""Read only: the GDP breakdown built from live FRED reads, printed; nothing is written."""
from pathlib import Path
import gzip
import json
import sys
from datetime import date

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-gdp-breakdown" / "source"))
from ops_report import report  # noqa: E402
import lambda_function as L  # noqa: E402
import gd_build as B  # noqa: E402

with report("ops_15127_gdp_dry") as r:
    key = L.secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    ids = [c for c, _n, _l in B.PARTS] + [c for c, _n in B.GROWTH] + [B.YOY, B.ANNUAL, B.NOW]
    series = {sid: L.fred(sid, key) for sid in ids}
    doc = B.build(series, date(2026, 12, 30))
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode()
    r.log("doc %d KB gz %d KB newest %s gdp %s" % (len(body) // 1024, len(gzip.compress(body)) // 1024, doc["newest"], doc["gdp"]))
    r.log("read: %s" % doc["read"])
    for row in doc["rows"]:
        r.log("row %s" % json.dumps(row))
    q = doc["newest"]
    tot = sum(v for c, pts in doc["stack"].items() for qq, v in pts if qq == q)
    r.log("stack sum %s = %.2f against GDP %.2f" % (q, tot, doc["gdp"]["v"]))
    for g in doc["growth"]:
        r.log("growth %s %s %s prev %s avg4 %s long %s" % (g["c"], g["q"], g["v"], g["prev"], g["avg4"], g["long"]))
    r.log("now %s gap %s years %s" % (doc["now"][-3:], doc["gap"][-3:], doc["years"][-4:]))
    r.log("test %s" % json.dumps(doc["test"]))
    r.ok("dry done")

"""Read only: the world inflation and real rates book built from today's BIS bulk files, printed; nothing is written."""
from pathlib import Path
import gzip
import json
import sys
import time
from datetime import date

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-world-inflation" / "source"))
from ops_report import report  # noqa: E402
import lambda_function as L  # noqa: E402
import wc_build as B  # noqa: E402

with report("ops_15131_world_inflation_dry") as r:
    t0 = time.time()
    cpi, names = B.read_cpi(L.flat("WS_LONG_CPI"))
    pol = L.policy_rates(L.flat("WS_CBPOL"))
    fx = B.read_fx(L.flat("WS_XRU"))
    r.log("read in %.0fs: cpi %d areas, policy %d, fx %d" % (time.time() - t0, len(cpi), len(pol), len(fx)))
    r.log("fx newest US? %s JP %s XM %s; policy US %s" % (max(fx.get("US", {"": 0})), max(fx.get("JP", {"": 0})), max(fx.get("XM", {"": 0})), max(pol.get("US", {"": 0}))))
    doc = B.build(cpi, names, pol, fx, date(2026, 12, 31))
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode()
    r.log("doc %d KB gz %d KB newest %s counts %s" % (len(body) // 1024, len(gzip.compress(body)) // 1024, doc["newest"], doc["counts"]))
    r.log("read: %s" % doc["read"])
    for x in doc["rows"]:
        r.log("row %s %s %s cpi %s (3m %s, 1y %s, avg %s, pct %s) rate %s real %s (1y %s) fx12 %s fx %s first %s" % (x["a"], x["n"][:18], x["m"], x["cpi"], x["cpi_3m"], x["cpi_1y"], x["avg"], x["pct"], x["rate"], x["real"], x["real_1y"], x["fx12"], x["fx_m"], x["first"]))
    r.log("years %s" % doc["years"][-8:])
    r.log("years first %s" % doc["years"][:2])
    r.log("test %s" % json.dumps(doc["test"]))
    r.ok("dry done")

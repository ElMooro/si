"""Read only: the inflation breakdown built from live BLS and FRED reads, printed; the engine's bank and documents are NOT written."""
from pathlib import Path
import gzip
import json
import sys
import time
from datetime import date

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-inflation-breakdown" / "source"))
from ops_report import report  # noqa: E402
import lambda_function as L  # noqa: E402
import ib_build as B  # noqa: E402
from ib_items import ITEMS, GAUGES  # noqa: E402

with report("ops_15123_inflation_dry") as r:
    key = L.secret(("BLS_API_KEY",), ("/justhodl/bls-api-key", "/justhodl/bls/api-key"))
    fkey = L.secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    r.log("keys present: bls %s fred %s" % (bool(key), bool(fkey)))
    t0 = time.time()
    nsa, sa = {}, {}
    ids = ["CUUR0000" + c for c, *_x in ITEMS] + ["CUSR0000" + c for c, *_x in ITEMS]
    calls = 0
    for y0, y1 in L.windows(2026):
        for i in range(0, len(ids), 50):
            got = L.bls(ids[i:i + 50], y0, y1, key)
            calls += 1
            for sid, ser in got.items():
                (nsa if sid.startswith("CUUR") else sa).setdefault(sid[8:], {}).update(ser)
    r.log("bls %d calls in %.0fs: %d unadjusted, %d adjusted" % (calls, time.time() - t0, len(nsa), len(sa)))
    r.log("first months: %s" % sorted((min(v), k) for k, v in nsa.items())[-12:])
    g = {gid: L.fred(gid, fkey) for gid, _n, _k in GAUGES}
    doc = B.build(nsa, sa, g, date(2026, 12, 30))
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode()
    r.log("doc %d KB gz %d KB, newest %s, counts %s" % (len(body) // 1024, len(gzip.compress(body)) // 1024, doc["newest"], doc["counts"]))
    r.log("read: %s" % doc["read"])
    for row in doc["rows"][:16]:
        r.log("row %s" % json.dumps({k: row[k] for k in ("c", "n", "month", "yoy", "yoy_3m_ago", "yoy_1y_ago", "m1", "m3", "m6", "pct", "avg", "first")}))
    r.log("hottest %s" % [(x["n"], x["yoy"]) for x in doc["hottest"]])
    r.log("coolest %s" % [(x["n"], x["yoy"]) for x in doc["coolest"]])
    r.log("breadth first %s last %s" % (doc["breadth"][:1], doc["breadth"][-3:]))
    r.log("test %s" % json.dumps(doc["test"]))
    for x in doc["gauges"]:
        r.log("gauge %s %s yoy %s m3 %s 1y %s (%d pts)" % (x["id"], x["month"], x["yoy"], x["m3"], x["yoy_1y_ago"], len(x["line"])))
    r.log("years %s" % doc["years"][-6:])
    r.log("no-SA items %s" % [x["c"] for x in doc["rows"] if not x["sa"]])
    r.ok("dry done")

"""Read only: the central bank tone book built from every year of BIS speeches and the policy rates, printed; nothing written."""
from pathlib import Path
import json
import sys
import time
from datetime import date

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-cb-tone" / "source"))
from ops_report import report  # noqa: E402
import lambda_function as L  # noqa: E402
import ct_build as B  # noqa: E402

with report("ops_15118_cb_tone_all_dry") as r:
    t0 = time.time()
    sp = []
    for y in range(1996, 2027):
        try:
            sp += B.score_rows(L.year_rows(y))
        except Exception as e:  # noqa: BLE001
            r.log("year %d: %s" % (y, e))
    r.log("%d speeches in %.0fs; unplaced %d" % (len(sp), time.time() - t0, sum(1 for s in sp if not s["b"])))
    rates = L.policy_rates()
    doc = B.build(sp, rates, date(2026, 12, 30))
    body = json.dumps(doc, separators=(",", ":")).encode()
    import gzip
    r.log("doc %d KB, gz %d KB, counts %s" % (len(body) // 1024, len(gzip.compress(body)) // 1024, doc["counts"]))
    r.log("read: %s" % doc["read"])
    r.log("test %s" % json.dumps(doc["test"]))
    for row in doc["rows"]:
        r.log("row %s" % json.dumps({k: row.get(k) for k in ("b", "tone3", "tone3_y", "tone12", "rate", "rate_chg", "speeches", "last", "stale")}))
    for b in ("global", "FED", "ECB", "BOE", "BOJ"):
        r.log("years %s %s" % (b, doc["years"].get(b)))
    r.ok("dry done")

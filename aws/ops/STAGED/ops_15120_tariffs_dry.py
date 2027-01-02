"""Read only: the tariff tracker built from live Census, Treasury and FRED reads, printed; the engine's own bank and documents are NOT written."""
from pathlib import Path
import json
import sys
import time
from datetime import date

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-tariffs" / "source"))
from ops_report import report  # noqa: E402
import lambda_function as L  # noqa: E402
import tf_build as B  # noqa: E402

with report("ops_15120_tariffs_dry") as r:
    key = L.secret(("CENSUS_API_KEY", "CENSUS_KEY"), ("/justhodl/census/api-key",))
    fkey = L.secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    t0 = time.time()
    crow, prow = [], []
    for y in range(2013, 2027):
        c = L.census_year(y, key, "cty", r.log) or []
        tt = L.census_total_year(y, key)
        h = L.census_year(y, key, "hs2", r.log) or []
        crow += c + tt
        prow += h
        r.log("%d: %d country rows (%d total rows), %d product rows" % (y, len(c), len(tt), len(h)))
    r.log("census in %.0fs" % (time.time() - t0))
    t0 = time.time()
    dts = L.dts_since("2005-01-01")
    r.log("DTS customs days %d, %s .. %s in %.0fs; last 5 %s" % (len(dts), min(dts) if dts else None, max(dts) if dts else None, time.time() - t0, sorted(dts.items())[-5:]))
    cq, iq = L.fred("B235RC1Q027SBEA", fkey), L.fred("A255RC1Q027SBEA", fkey)
    r.log("FRED customs %d (%s..%s), imports %d (%s..%s)" % (len(cq), min(cq, default=None), max(cq, default=None), len(iq), min(iq, default=None), max(iq, default=None)))
    doc = B.build(crow, prow, cq, iq, dts, date(2026, 12, 30))
    body = json.dumps(doc, separators=(",", ":")).encode()
    import gzip
    r.log("doc %d KB gz %d KB, newest %s, counts %s" % (len(body) // 1024, len(gzip.compress(body)) // 1024, doc["newest"], doc["counts"]))
    r.log("read: %s" % doc["read"])
    for row in doc["rows"][:25]:
        r.log("row %s" % json.dumps(row))
    for row in doc["groups"][:12]:
        r.log("group %s %s" % (row["k"], row["n"]))
    for row in doc["products"][:12]:
        r.log("product %s" % json.dumps(row))
    r.log("long last %s first %s" % (doc["long"][-6:], doc["long"][:2]))
    r.log("dts %s" % json.dumps({k: v for k, v in (doc["dts"] or {}).items() if k != "months"}))
    r.log("movers up %s" % [(x["n"], x["chg"]) for x in doc["movers"]["up"]])
    r.ok("dry done")

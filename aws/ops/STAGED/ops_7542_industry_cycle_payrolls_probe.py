#!/usr/bin/env python3
"""ops 7542 - read only: BLS payrolls and weekly hours for each industry, plus the two G.17 output series FRED refused.

Follows ops 7541: FRED does not carry production-worker weekly hours for most industries and refused 38 CES ids, and
the Census M3 API refused month ranges (the engine now reads M3 from the census-us warehouse bank instead). This asks
BLS directly for every CES series in the catalog (1990 onward) and FRED for IPMAN and IPUTIL, reports spans and hands
the set back as a FILE block for testing. Nothing is written to the bucket. Ends green and records what is missing.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-industry-cycle" / "source"))
NAME = "ops_7542_industry_cycle_payrolls_probe"


def block(r, name, obj):
    blob = base64.b64encode(gzip.compress(json.dumps(obj, separators=(",", ":")).encode("utf-8"), 9)).decode()
    r.lines.append("<!-- FILE %s %d characters" % (name, len(blob)))
    for i in range(0, len(blob), 3000):
        r.lines.append(blob[i:i + 3000])
    r.lines.append("FILE-END -->")
    r.log("handed back %s: %s characters" % (name, format(len(blob), ",")))


def span(pts):
    return "%s..%s (%d)" % (pts[0][0], pts[-1][0], len(pts)) if pts else "none"


def main():
    from ops_report import report
    from managed_secret import managed_secret
    import ic_catalog as C
    import ic_fetch as F
    with report(NAME) as r:
        r.heading("ops 7542 - strong vs weak industries: BLS payrolls and hours (read only)")
        fred_key = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
        bls_key = managed_secret(("BLS_API_KEY",), ("/justhodl/bls-api-key", "/justhodl/bls/api-key"))
        logs = []
        ces, ces_miss = F.bls(C.ces_series(), bls_key, 1990, datetime.now(timezone.utc).year, log=logs.append)
        fred, fred_miss = F.fred(["IPMAN", "IPUTIL"], fred_key, log=logs.append)
        for line in logs:
            r.log(line[:400])
        r.section("BLS CES")
        for sid, pts in ces.items():
            r.log("%s %s" % (sid, span(pts)))
        r.warn("CES missing: %s" % ces_miss) if ces_miss else r.ok("every CES series answered")
        r.section("FRED")
        for sid, pts in fred.items():
            r.log("%s %s" % (sid, span(pts)))
        if fred_miss:
            r.warn("FRED missing: %s" % fred_miss)
        block(r, "industry-cycle-payrolls.json.gz", {"ces": ces, "fred": fred,
                                                      "missing": {"ces": ces_miss, "fred": fred_miss},
                                                      "asked_at": datetime.now(timezone.utc).isoformat()})
        r.kv(status="GREEN" if len(ces) > 40 else "AMBER", ces=len(ces), fred=len(fred))


if __name__ == "__main__":
    main()

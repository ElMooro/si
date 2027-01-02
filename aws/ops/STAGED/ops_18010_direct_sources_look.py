#!/usr/bin/env python3
"""ops 18010 - a look at three publishers' newest rows beside FRED's (vehicle sales, freight, the real dollar indexes); read-only."""
from pathlib import Path
import gzip
import json
import re
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "scripts" / "direct_sources"))
import boto3
import match as M


def main():
    from ops_report import report
    with report("ops_18010_direct_sources_look") as r:
        s3 = boto3.client("s3", region_name="us-east-1")
        fred = json.loads(gzip.decompress(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/warm/fred-direct/_fred_now.json.gz")["Body"].read()))
        for k in ("TOTALSA", "ALTSALES", "TRUCKD11", "RAILFRTCARLOADSD11", "TSIFRGHT", "RTWEXBGS", "RTWEXAFEGS", "NATURALGAS", "IHLIDXUS", "GFDEBTN", "FYGFDPUN", "FDHBFRBN", "MZMSL", "M2REAL", "RRSFS", "SAHMREALTIME", "IR3TIB01EZM156N"):
            r.lines.append("- FRED %s: %s ... %s" % (k, fred[k][0] if k in fred else None, fred[k][-6:] if k in fred else None))
        d = tempfile.mkdtemp()
        p = M.fetch(("bea:autos", M.EXTRA["bea:autos"][1], d))
        t = M.R.sheets(open(p[1], "rb").read())
        for n in ("Table 6", "Table 5"):
            r.lines.append("- %s head %s" % (n, [[str(c)[:60] for c in x] for x in t[n][2:5]]))
            r.lines.append("- %s tail %s" % (n, [[str(c)[:12] for c in x] for x in t[n][-12:]]))
        p = M.fetch(("bts:tsi", M.EXTRA["bts:tsi"][1], d))
        L = open(p[1]).read().splitlines()
        r.lines.append("- bts %d rows; head %s ; first %s ; last %s" % (len(L), L[0][:1500], L[1][:300], L[-1][:900]))
        for u in ("jrxwtfbc_nm", "jrxwtfnc_nm", "jrxwtfoc_nm"):
            k, q, n = M.fetch(("page:" + u, "https://www.federalreserve.gov/releases/h10/summary/%s.htm" % u, d))
            h = open(q, encoding="latin-1").read() if q else ""
            i = h.find("<table")
            r.lines.append("- %s %s: %s ... %s" % (u, n, re.sub(r"\s+", " ", h[i:i + 700]), re.sub(r"\s+", " ", h[h.rfind("</table>") - 400:h.rfind("</table>")])))


if __name__ == "__main__":
    main()

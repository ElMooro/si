#!/usr/bin/env python3
"""ops 16417 - Iceland's central bank: every constant-maturity rate in group 20 of its open XML service, with first and last day (read only)."""
from pathlib import Path
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
U = "https://www.sedlabanki.is/xmltimeseries/Default.aspx?DagsFra=%s&%s&Type=xml"


def main():
    from ops_report import report
    with report("ops_16417_iceland_series") as r:
        t0 = time.time()
        with urllib.request.urlopen(urllib.request.Request(U % ("1990-01-01", "GroupID=20"), headers={"User-Agent": "Mozilla/5.0 (compatible; data reader)"}), timeout=240) as x:
            t = x.read().decode("utf-8", "replace")
        r.log("%d chars in %.0f s" % (len(t), time.time() - t0))
        for i, b in re.findall(r'<TimeSeries ID="(\d+)">(.*?)</TimeSeries>', t, re.S):
            n = re.search(r"<Name><!\[CDATA\[(.*?)\]\]>", b).group(1)
            e = re.findall(r"<Date>(\d+)/(\d+)/(\d+)[^<]*</Date><Value>([^<]+)</Value>", re.sub(r">\s+<", "><", b))
            e = ["%s-%02d-%02d %s" % (y, int(m), int(d), float(v)) for m, d, y, v in e]
            r.log("%s | %s | %d | %s | %s" % (i, n, len(e), e[:1], e[-2:]))


main()

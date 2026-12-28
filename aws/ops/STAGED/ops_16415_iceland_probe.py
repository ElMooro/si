#!/usr/bin/env python3
"""ops 16415 - the Central Bank of Iceland's open XML data service: which groups hold government bond yields (read only)."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import re
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
U = "https://www.sedlabanki.is/xmltimeseries/Default.aspx?DagsFra=%s&%s&Type=xml"


def get(u):
    try:
        with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0 (compatible; data reader)"}), timeout=30) as x:
            return x.status, x.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        return e.code, ""
    except Exception as e:
        return 0, repr(e)


def main():
    from ops_report import report
    with report("ops_16415_iceland_probe") as r:
        with ThreadPoolExecutor(4) as ex:
            for g, (c, t) in zip(range(1, 41), ex.map(lambda g: get(U % ("2026-12-10", "GroupID=%d" % g)), range(1, 41))):
                n = re.findall(r'<TimeSeries ID="(\d+)">\s*<Name>(.*?)</Name>(?:.*?)</TimeSeries>', t, re.S)
                q = re.findall(r'<TimeSeries ID="(\d+)">(.*?)</TimeSeries>', t, re.S)
                r.log("group %d: %s %d chars, %d series %s | %s" % (g, c, len(t), len(q), [(a, re.sub(r"\s+", " ", b)[:60]) for a, b in n][:30], re.sub(r"\s+", " ", t[:260] if not q else q[0][1][:420])))


main()

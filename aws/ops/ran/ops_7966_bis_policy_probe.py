#!/usr/bin/env python3
"""ops 7966 - READ ONLY: which BIS requests give every central bank's policy rate (daily, since 1995) and consumer
price inflation in a compact form, for the central bank monitor (round 4 of the pro screens). Nothing is written."""
from pathlib import Path
import csv
import gzip
import io
import sys
import time
import urllib.request
from collections import Counter

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7966_bis_policy_probe"
UA = "justhodl-central-banks/1.0 (+https://justhodl.ai)"
TRIES = [
    ("v1 D dataonly csv", "https://stats.bis.org/api/v1/data/WS_CBPOL/D../all?startPeriod=1995-01-01&detail=dataonly&format=csv"),
    ("v2 D attributes none csv", "https://stats.bis.org/api/v2/data/dataflow/BIS/WS_CBPOL/1.0/D?startPeriod=1995-01-01&attributes=none&measures=all&format=csv"),
    ("v1 M dataonly csv", "https://stats.bis.org/api/v1/data/WS_CBPOL/M../all?startPeriod=1995-01&detail=dataonly&format=csv"),
    ("v1 CPI yoy M dataonly csv", "https://stats.bis.org/api/v1/data/WS_LONG_CPI/M..771/all?startPeriod=1995-01&detail=dataonly&format=csv"),
    ("v2 CPI yoy M attributes none", "https://stats.bis.org/api/v2/data/dataflow/BIS/WS_LONG_CPI/1.0/M..771?startPeriod=1995-01&attributes=none&measures=all&format=csv"),
]


def get(url):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "text/csv", "Accept-Encoding": "gzip"})
    t0 = time.time()
    with urllib.request.urlopen(req, timeout=120) as resp:
        wire = resp.read()
        ctype = resp.headers.get("Content-Type")
    raw = gzip.decompress(wire) if wire[:2] == b"\x1f\x8b" else wire
    return wire, raw, ctype, time.time() - t0


def main():
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 7966 - BIS policy rates and inflation: request shapes")
        for label, url in TRIES:
            r.section(label)
            try:
                wire, raw, ctype, dt = get(url)
            except Exception as e:  # noqa: BLE001
                r.log("failed: %s %s" % (type(e).__name__, str(e)[:200]))
                continue
            text = raw.decode("utf-8-sig", "replace")
            r.log("%d bytes on the wire, %d raw, %.1f s, %s" % (len(wire), len(raw), dt, ctype))
            r.log("head: %r" % text[:400])
            try:
                rows = list(csv.DictReader(io.StringIO(text)))
            except Exception as e:  # noqa: BLE001
                r.log("not csv: %s" % e)
                continue
            r.log("%d rows, fields %s" % (len(rows), list(rows[0].keys()) if rows else []))
            area = "REF_AREA" if rows and "REF_AREA" in rows[0] else None
            if area:
                last, first, n = {}, {}, Counter()
                for x in rows:
                    a = x[area]
                    n[a] += 1
                    p = x.get("TIME_PERIOD")
                    if x.get("OBS_VALUE") not in (None, "", "NaN"):
                        last[a] = max(last.get(a, ""), p)
                        first[a] = min(first.get(a, "9999"), p)
                r.log("%d areas" % len(n))
                for a in sorted(n):
                    r.log("  %s %6d rows %s .. %s" % (a, n[a], first.get(a), last.get(a)))
        r.kv(status="DONE")


if __name__ == "__main__":
    main()

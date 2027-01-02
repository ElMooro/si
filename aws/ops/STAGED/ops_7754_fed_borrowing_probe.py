#!/usr/bin/env python3
"""ops 7754 - read only: which FRED series on banks' borrowing from the Fed the site's resolver serves, and what they did in past crises.

Khalid, 2026-12-14: total borrowing of depository institutions from the Federal Reserve going exponential signalled
financial crises; monitor it for stress. Reads the resolver only (no AWS writes, no keys).
"""
from pathlib import Path
import json
import sys
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7754_fed_borrowing_probe"
RESOLVER = "https://justhodl-data-proxy.raafouis.workers.dev"
IDS = ("TOTBORR", "BORROW", "TOTRESNS", "NONBORRES", "DISCBORR", "WLCFLL", "WLCFLPCL", "WLCFLSCL", "WLCFLSECL", "WORAL",
       "H41RESPPALDKNWW", "H41RESPPALDKNNWW", "H41RESPPALDJNWW", "WLCFLBTFP", "TERAUCT", "WTERAUC", "TERMAUC", "WPDCF",
       "H41RESPPALDENWW", "WLAD", "H41RESPPALGTRFNWW", "WLCFOCEL")
WINDOWS = (("2007-08", "2007-08-01", "2007-12-31"), ("2008 Lehman", "2008-09-01", "2008-12-31"),
           ("2019 repo", "2019-09-01", "2019-12-31"), ("2020 March", "2020-03-01", "2020-06-30"),
           ("2023 banks", "2023-03-01", "2023-06-30"), ("last year", "2025-12-01", "2026-12-31"))


def fetch(sid):
    url = RESOLVER + "/series?id=" + urllib.parse.quote("fred:" + sid)
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "JustHodl-Ops/1.0"}), timeout=60) as resp:
        doc = json.loads(resp.read())
    rows = []
    for row in doc.get("obs") or []:
        try:
            rows.append((str(row[0])[:10], float(row[1])))
        except (TypeError, ValueError, IndexError):
            continue
    meta = {k: doc.get(k) for k in ("title", "units", "frequency", "unit", "name") if doc.get(k)}
    return rows, meta


def main():
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 7754 - banks' borrowing from the Fed: what the resolver serves")
        for sid in IDS:
            try:
                rows, meta = fetch(sid)
            except Exception as e:  # noqa: BLE001
                r.warn("%s: %s" % (sid, type(e).__name__))
                continue
            if not rows:
                r.warn("%s: no observations" % sid)
                continue
            mx = max(rows, key=lambda x: x[1])
            r.section("%s - %d obs %s to %s" % (sid, len(rows), rows[0][0], rows[-1][0]))
            r.ok("meta %s" % json.dumps(meta)[:300])
            r.ok("last %s %.3f; max %s %.3f" % (rows[-1][0], rows[-1][1], mx[0], mx[1]))
            r.ok("last 8: %s" % ["%s %.1f" % x for x in rows[-8:]])
            for label, a, b in WINDOWS:
                w = [x for x in rows if a <= x[0] <= b]
                pre = [x for x in rows if x[0] < a][-14:-12] or [x for x in rows if x[0] < a][-1:]
                if w:
                    p = max(w, key=lambda x: x[1])
                    r.ok("%s: peak %s %.1f; 13 weeks before %s" % (label, p[0], p[1], ["%s %.1f" % x for x in pre]))


if __name__ == "__main__":
    main()

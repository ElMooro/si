#!/usr/bin/env python3
"""ops 15609 - what the site's series address answers for the new crypto series (Khalid, 2026-12-22). Asks past the 6-hour copy once, which also renews that copy; prints no keys."""
from pathlib import Path
import json
import sys
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
IDS = {"lib:altsbtc/breadth.1y.100": "2017", "lib:altsbtc/risk": "2017", "lib:cryptovenues/gate.oi": "2026-06", "lib:defillama/dex.chain.solana": "2021", "CRYPTOCAP:OTHERS.D": "2017",
       "CRYPTOCAP:OTHERS": "2017", "CRYPTOCAP:TOTALES": "2017", "CRYPTOCAP:TOTAL3": "2017", "CRYPTOCAP:BTC.D": "2013", "CRYPTOCAP:TOTAL": "2013"}


def main():
    from ops_report import report
    bad = 0
    with report("ops_15609_alts_series_answers") as r:
        for i, first in IDS.items():
            u = "https://justhodl-data-proxy.raafouis.workers.dev/series?id=%s&nocache=1" % urllib.parse.quote(i, safe="")
            try:
                with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0 jh-ops", "Origin": "https://justhodl.ai"}), timeout=60) as x:
                    d, h = json.loads(x.read()), dict(x.headers)
                o = d.get("ohlc") or d.get("obs") or d.get("observations") or []
                ok = bool(o) and str(o[0][0] if isinstance(o[0], list) else o[0].get("date")).startswith(first)
                (r.ok if ok else r.fail)("%s: %d points, %s to %s; %s" % (i, len(o), o[0] if o else None, o[-1] if o else None,
                                         json.dumps({k: str(d.get(k))[:120] for k in ("name", "source", "warehouse_key", "banked_at", "cached", "error", "as_of", "lane") if d.get(k)})))
            except Exception as e:  # noqa: BLE001
                ok = False
                r.fail("%s: %s %s" % (i, str(e)[:120], (e.read()[:300] if hasattr(e, "read") else "")))
            bad += not ok
    if bad:
        sys.exit(1)


if __name__ == "__main__":
    main()

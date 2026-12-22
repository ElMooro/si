#!/usr/bin/env python3
"""ops 14842 - Paramount (PSKY, now SKYD): bank its joined history with the series lane's own code, instead of waiting six hours for the copy made before the join, and read it back"""
from pathlib import Path
import json
import os
import sys
import urllib.request

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "aws/lambdas/justhodl-symdir/source")]
from managed_secret import managed_secret  # noqa: E402
from ops_report import report  # noqa: E402
H = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131 Safari/537.36 jh-ops", "Origin": "https://justhodl.ai", "Referer": "https://justhodl.ai/"}


def main():
    with report("ops_14842_paramount_history") as r:
        r.heading("ops 14842 - Paramount's history under its new ticker")
        os.environ["FMP_KEY"] = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
        import fmp_lane as F
        s3 = boto3.client("s3", region_name="us-east-1")
        new, old = F.history("SKYD"), F.history("PSKY")
        r.log("SKYD %d %s | PSKY %d %s to %s" % (len(new), new[0] if new else None, len(old), old[0][:1] if old else None, old[-1] if old else None))
        d = F.bars(s3, "justhodl-dashboard-live", "NASDAQ:PSKY", refresh=True) or {}
        o = d.get("ohlc") or []
        r.log("banked %d from %s to %s as %s" % (len(o), o[0][0] if o else None, o[-1][0] if o else None, d.get("fmp_symbol")))
        with urllib.request.urlopen(urllib.request.Request("https://justhodl-data-proxy.raafouis.workers.dev/series?id=NASDAQ%3APSKY&nocache=1", headers=H), timeout=90) as x:
            j = json.loads(x.read())
        r.log("series to %s %s" % ((j.get("obs") or [None])[-1], j.get("topped_up")))
        if not j.get("obs") or j["obs"][-1][0] < "2026-12-18":
            r.fail("still stops")
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""ops 17304 - read-only: which banked daily index bars hold quarter or month bars among the days (^GSPC had 51 weekend bars and 112
double days on Dec 24), in which bank object, and who wrote it."""
from datetime import datetime, timezone
from pathlib import Path
import collections
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
P = "https://justhodl-data-proxy.raafouis.workers.dev"


def main():
    from ops_report import report
    import boto3
    with report("ops_17304_mixed_index_bars") as r:
        s3 = boto3.client("s3", region_name="us-east-1")
        for sym in ("^GSPC", "^IXIC", "^DJI", "^NDX", "^RUT", "^VIX", "^TNX", "^N225", "^GDAXI", "^FTSE", "DX-Y.NYB", "GC=F", "CL=F", "SPY", "QQQ", "TLT", "AAPL", "EURUSD=X"):
            try:
                with urllib.request.urlopen(urllib.request.Request("%s/yf-ohlc?symbol=%s&range=max" % (P, urllib.request.quote(sym)), headers={"User-Agent": "Mozilla/5.0 jh-ops"}), timeout=60) as x:
                    d = json.loads(x.read())
            except Exception as ex:  # noqa: BLE001
                r.log("%s: %s" % (sym, repr(ex)[:160]))
                continue
            days = [datetime.fromtimestamp(b["time"], timezone.utc) for b in d.get("bars") or []]
            c = collections.Counter(x.date().isoformat() for x in days)
            wk = [x.date().isoformat() for x in days if x.weekday() > 4]
            tw = [k for k, v in c.items() if v > 1]
            key = d.get("warehouse_key")
            r.log("%s: %d bars %s to %s, weekend %d %s, double %d %s, bank %s, source %s" % (sym, len(days), days[0].date() if days else "", days[-1].date() if days else "", len(wk), wk[-3:], len(tw), tw[-3:], key, d.get("source")))
            if key and (wk or tw):
                try:
                    o = s3.head_object(Bucket="justhodl-dashboard-live", Key=key)
                    r.log("   written %s, %d bytes, metadata %s" % (o["LastModified"], o["ContentLength"], o.get("Metadata")))
                except Exception as ex:  # noqa: BLE001
                    r.log("   %s" % repr(ex)[:160])
            time.sleep(0.2)


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""ops 7496 - read only: the shape of the public engine documents the desktop app's next features would read.

Khalid, 2026-12-11 23:33 UTC: "Keep working on improving the desktop app and adding features and data tonits engines
that would enhance it"

For each document: size, age, top-level keys, and a short sample of each list or object, so the app reads the right
fields (market strip, signal alerts, release reminders). Nothing is written, nothing is invoked.
"""
from pathlib import Path
import json
import sys
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7496_desktop_data_shapes"
BUCKET = "justhodl-dashboard-live"
DOCS = ["data/market-tape.json", "data/catalyst-calendar.json", "data/risk-regime.json", "data/canary-warroom.json",
        "data/jsi.json", "data/regime-map.json", "data/smart-money-footprints.json", "data/signal-fabric.json",
        "data/early-warning.json", "data/earnings-tracker.json", "data/finviz-news.json", "data/indicator-bus.json",
        "data/crisis-composite.json", "data/global-cycle.json", "data/global-business-cycle.json", "data/fleet-headline.json"]


def short(v, n=260):
    s = json.dumps(v, default=str)
    return s if len(s) <= n else s[:n] + "…"


def describe(r, d, depth=0, path=""):
    if depth > 2:
        return
    if isinstance(d, dict):
        for k, v in list(d.items())[:40]:
            kind = type(v).__name__ + ("[%d]" % len(v) if isinstance(v, (list, dict)) else "")
            r.log("%s%s.%s: %s  %s" % ("  " * depth, path, k, kind, short(v, 160) if not isinstance(v, (list, dict)) else ""))
            if isinstance(v, dict):
                describe(r, v, depth + 1, path + "." + k)
            elif isinstance(v, list) and v:
                r.log("%s  first: %s" % ("  " * depth, short(v[0], 400)))


def main():
    from ops_report import report
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7496 - engine documents for the desktop app (read only)")
        for key in DOCS:
            r.section(key)
            try:
                head = s3.head_object(Bucket=BUCKET, Key=key)
                age = (datetime.now(timezone.utc) - head["LastModified"]).total_seconds() / 3600
                body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
                r.log("size %d bytes, written %.1f h ago" % (len(body), age))
                describe(r, json.loads(body))
            except Exception as e:  # noqa: BLE001
                r.log("not readable: %s" % str(e)[:200])
        r.kv(documents=len(DOCS))


if __name__ == "__main__":
    main()

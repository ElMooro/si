#!/usr/bin/env python3
"""ops 19001 - read only: which year-over-year rows of the metric vault are blank or old, what the series behind them ends at, and what the
central banks document holds for the same countries. Changes nothing."""
from pathlib import Path
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME, BUCKET = "ops_19001_stopped_inflation_rows", "justhodl-dashboard-live"


def main():
    import boto3
    from macro_observations import CURATED_YOY
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")

    def doc(key):
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    with report(NAME) as rep:
        vault = {r.get("symbol"): r for r in doc("data/tradingview.json").get("symbols") or []}
        for s, sid in CURATED_YOY.items():
            r = vault.get(s) or {}
            line = {k: r.get(k) for k in ("value", "status", "observation_date", "asof", "resolution_note", "fetched_at", "source")}
            print("row", s, sid, json.dumps(line, default=str))
        for r in vault.values():
            if "CPIALLMINMEI" in json.dumps(r) and r.get("symbol") not in CURATED_YOY:
                print("also", r.get("symbol"), r.get("value"), r.get("asof"), r.get("status"), r.get("source"))
        cb = doc("data/central-banks.json")
        print("cb", json.dumps({r.get("area"): [r.get("cpi"), r.get("cpi_month")] for r in cb.get("rows") or []}))
        print("cb keys", [k for k in cb if k != "rows"], json.dumps(next(r for r in cb["rows"] if r.get("area") == "JP"), default=str)[:900])
        rep.kv(rows=len(CURATED_YOY))
    print("GREEN")


if __name__ == "__main__":
    main()

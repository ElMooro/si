#!/usr/bin/env python3
"""ops 19008 - dry run of the vault's new yearly rows on the real banks: what every row would show beside what it shows now. Changes nothing."""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-tradingview" / "source"))
NAME, BUCKET = "ops_19008_yearly_rows_dry", "justhodl-dashboard-live"


def main():
    import boto3
    from botocore.config import Config
    import yearly_read
    import yearly_rows as Y
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=20))

    def doc(key):
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    with report(NAME) as rep:
        rows = {r["symbol"]: r for r in doc("data/tradingview.json")["symbols"]}
        fam = doc("data/families.json")["families"]

        def year(f, a2):
            h = (fam.get(f) or {}).get(a2)
            return (h[0], str(h[1])[3:]) if h and str(h[1]).startswith("wb:") else None
        t = time.time()
        want = {(p[0], p[1]) for s in rows for p in Y.plans(s)}
        banks = yearly_read.Banks(s3, BUCKET, want, web=False)
        raw = gzip.decompress(s3.get_object(Bucket=BUCKET, Key="data/warm/oecd/data/DSD_NAMAIN1@DF_QNA_EXPENDITURE_GROWTH_G20.dat.gz")["Body"].read()).decode("utf-8", "replace")
        print("g20", yearly_read.g20_rows(raw, "CHN")[-4:], "read", round(time.time() - t, 1), "s", len(want), len(banks.have), json.dumps(banks.errors)[:600])
        today = datetime.now(timezone.utc).date()
        for s in sorted(rows):
            if not Y.plans(s):
                continue
            h = Y.pick(s, banks.read, year, today)
            old = [rows[s].get("status"), rows[s].get("value"), rows[s].get("asof"), rows[s].get("source")]
            why = []
            if not h:
                for p in Y.plans(s):
                    o = banks.read(p[0], p[1])
                    if o:
                        ch = Y.changes(o, p[2])
                        why.append([p[1], o[-1][0], [round(v, 1) for _, v in ch[-7:]]])
            print("p", json.dumps([s, h and [h["value"], h["day"], h["prev"], h["name"]], old, year(Y.split(s)[1], s[:2]), why]))
        rep.kv(rows=len(rows))
    print("GREEN")


if __name__ == "__main__":
    main()

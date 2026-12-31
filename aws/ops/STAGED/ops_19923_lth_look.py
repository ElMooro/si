#!/usr/bin/env python3
"""ops 19923 - why long-term holders' coins fell by 1.7 million in a month: the last 60 days of the series, day by day, and the biggest single days ever. Read only."""
from pathlib import Path
import gzip
import json
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "aws/ops"))
from ops_report import report  # noqa: E402
import boto3  # noqa: E402

S3 = boto3.client("s3", "us-east-1")


def get(k):
    b = S3.get_object(Bucket="justhodl-dashboard-live", Key=k)["Body"].read()
    return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


with report("ops_19923_lth_look") as r:
    W = ("lth_supply", "coindays_destroyed_sum_24h", "age_150d_to_1y_supply", "balance_10k_to_100k_btc_supply", "balance_1k_to_10k_btc_supply", "transfer_volume_sum_24h", "lth_transfer_volume_sum_24h")
    for p in get("data/warm/bitview/series.json.gz")["parts"]:
        for s in get(p)["series"]:
            i = s["id"].split("/")[-1]
            if i in W or i.startswith("lth_") and "supply" in i and "loss" not in i and "profit" not in i:
                o = s["obs"]
                r.log("%s last %s" % (i, [(d[5:], round(v)) for d, v in o[-45:]]))
                x = sorted(((o[k][1] - o[k - 1][1], o[k][0]) for k in range(1, len(o))))[:8]
                r.log("%s worst days %s" % (i, [(d, round(v)) for v, d in x]))

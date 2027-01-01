#!/usr/bin/env python3
"""ops 17924 - read only, one request: does the calendar's provider answer again, and how far ahead does it know the releases? Counts only."""
import json
import urllib.parse
import urllib.request
from collections import Counter
from datetime import date, timedelta

import boto3


def main():
    s3 = boto3.client("s3", region_name="us-east-1")
    d = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/econ-calendar.json")["Body"].read())
    print("day's document", d["generated_at"][:16], d["feed_status"][:60], d["window"], "last", max([e["date"] for e in d["upcoming"]] or ["none"]))
    key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/fmp/api-key", WithDecryption=True)["Parameter"]["Value"].strip()
    a = date.today()
    q = urllib.parse.urlencode({"from": a - timedelta(days=8), "to": a + timedelta(days=80), "apikey": key})
    try:
        with urllib.request.urlopen(urllib.request.Request("https://financialmodelingprep.com/stable/economic-calendar?" + q, headers={"User-Agent": "justhodl/1.0"}), timeout=30) as r:
            raw = r.read()
    except Exception as e:  # noqa: BLE001
        print("provider:", type(e).__name__, getattr(e, "code", ""))
        return
    rows = json.loads(raw)
    print("provider answers", len(rows), "rows", len(raw), "bytes")
    for c, l in (("all", rows), ("US", [r for r in rows if r.get("country") == "US"]), ("US high", [r for r in rows if r.get("country") == "US" and r.get("impact") == "High"])):
        n = Counter((date.fromisoformat(r["date"][:10]) - a).days // 7 for r in l)
        print(c, "by week from today", dict(sorted(n.items())), "last", max(r["date"][:10] for r in l))


if __name__ == "__main__":
    main()

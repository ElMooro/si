"""ops 8007 - read-only: what the index breadth build can use, all from S3 banks already in the system.

For % of index members above their 5/20/50/100/150/200-day averages JustHodl needs member lists and member prices.
This reads (no provider calls): FMP walker constituent lists (current and historical), the FMP eod-bulk day files
(years and counts, one file's size and columns), the Polygon grouped-daily day files under us-equities-daily, and which
per-ticker banks exist for a few members (us-equities-daily/<T>, tv-bars universe, fmp-tv).
"""
from pathlib import Path
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
B = "justhodl-dashboard-live"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")

    def count(prefix, delim=None):
        n, size, first, last = 0, 0, None, None
        kw = {"Bucket": B, "Prefix": prefix}
        if delim:
            kw["Delimiter"] = delim
        for page in s3.get_paginator("list_objects_v2").paginate(**kw):
            for o in page.get("Contents", []):
                n += 1
                size += o["Size"]
                first = first or o["Key"]
                last = o["Key"]
        return n, size, first, last

    def jget(key):
        raw = s3.get_object(Bucket=B, Key=key)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

    with report("ops_8007_breadth_inputs_probe") as r:
        for ds in ("sp500-constituent", "nasdaq-constituent", "dowjones-constituent", "historical-sp500-constituent",
                   "historical-nasdaq-constituent", "historical-dowjones-constituent"):
            key = "data/warm/fmp-walker/%s/latest.json.gz" % ds
            try:
                rows = jget(key)
                r.log("%s rows %d sample %s" % (ds, len(rows), json.dumps(rows[:2])[:400]))
            except Exception as e:  # noqa: BLE001
                r.log("%s missing at %s (%s)" % (ds, key, type(e).__name__))
        pre = s3.list_objects_v2(Bucket=B, Prefix="data/warm/fmp-walker/", Delimiter="/").get("CommonPrefixes", [])
        r.log("walker datasets (%d): %s" % (len(pre), [p["Prefix"].split("/")[-2] for p in pre if "constituent" in p["Prefix"] or "index" in p["Prefix"]]))
        for y in ("2019", "2021", "2023", "2024", "2025", "2026"):
            n, size, first, last = count("data/warm/fmp-bank/eod-bulk/%s/" % y)
            r.log("eod-bulk %s files %d %.1f MB first %s last %s" % (y, n, size / 1e6, first, last))
        n, size, first, last = count("data/warm/us-equities-daily/20")
        r.log("us-equities-daily day files %d %.1f MB first %s last %s" % (n, size / 1e6, first, last))
        try:
            if last:
                d = jget(last)
                r.log("day file keys %s sample %s" % (list(d)[:8] if isinstance(d, dict) else type(d).__name__, json.dumps(d if isinstance(d, list) else {k: (v[:2] if isinstance(v, list) else v) for k, v in list(d.items())[:6]})[:500]))
        except Exception as e:  # noqa: BLE001
            r.log("day file read failed %s" % type(e).__name__)
        try:
            raw = s3.get_object(Bucket=B, Key="data/warm/fmp-bank/eod-bulk/2026/2026-12-14.csv.gz")["Body"].read()
            txt = gzip.decompress(raw).decode()
            lines = txt.splitlines()
            r.log("eod-bulk 2026-12-14 %d rows %.1f MB gz; header %s; row %s" % (len(lines) - 1, len(raw) / 1e6, lines[0], lines[1]))
        except Exception as e:  # noqa: BLE001
            r.log("eod-bulk 2026-12-14 read failed %s" % type(e).__name__)
        for t in ("AAPL", "MSFT", "BRK.B", "GEV", "SOLV", "PLTR"):
            found = []
            for key in ("data/warm/us-equities-daily/%s.json.gz" % t, "data/warm/tv-bars/universe/US__%s.json.gz" % t,
                        "data/warm/tv-bars/universe/NASDAQ__%s.json.gz" % t, "data/warm/tv-bars/universe/NYSE__%s.json.gz" % t,
                        "data/warm/fmp-tv/NASDAQ__%s.json.gz" % t, "data/warm/fmp-tv/NYSE__%s.json.gz" % t):
                try:
                    h = s3.head_object(Bucket=B, Key=key)
                    found.append("%s %dkB %s" % (key.split("/")[-2] + "/" + key.split("/")[-1], h["ContentLength"] // 1000, h["LastModified"].date()))
                except Exception:  # noqa: BLE001
                    pass
            r.log("%s banks: %s" % (t, found))
        n, size, first, last = count("data/warm/tv-bars/universe/US__")
        r.log("tv-bars universe US__ files %d" % n)
        try:
            st = s3.head_object(Bucket=B, Key="data/market-internals-state.json.gz")
            r.log("market-internals state %.1f MB %s" % (st["ContentLength"] / 1e6, st["LastModified"]))
        except Exception as e:  # noqa: BLE001
            r.log("market-internals state %s" % type(e).__name__)
        r.ok("probe ran")


if __name__ == "__main__":
    main()

"""ops 10739 (watchlist task, read only): for the index rows that still answer with one day, which saved copy the chart service
serves first (warehouse_routing.banked_ohlc order), its row count and last date.  Nothing is written."""
import gzip
import hashlib
import json
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-symdir" / "source"))
from ops_report import report  # noqa: E402
IDS = ["EURONEXT:ALASI", "EURONEXT:BNEW", "OMXBALTIC:B50PI", "OMXBALTIC:B55GI", "OMXBALTIC:OMXB10", "EURONEXT:ALASG", "NASDAQ:B55PI", "OMXBALTIC:B55PI"]


def main():
    import boto3
    s3 = boto3.client("s3")
    from warehouse_routing import banked_ohlc
    with report("ops_10739_bank_check") as r:
        for t in IDS:
            try:
                b = banked_ohlc(s3, "justhodl-dashboard-live", t)
                r.log("BANK|%s|empty=%s|key=%s|rows=%s|last=%s" % (t, b.get("warehouse_empty"), b.get("warehouse_key"), len(b.get("bars") or b.get("ohlc") or []), b.get("last_date")))
            except Exception as e:  # noqa: BLE001
                r.log("BANK|%s|err %r" % (t, e))
            for k in ["data/warm/tv-bars/universe/" + re.sub(r"[^A-Za-z0-9_.\-!]", "__", t) + ".json.gz",
                      "data/series-cache/%s/%s.json" % (hashlib.sha1(t.encode()).hexdigest()[:2], hashlib.sha1(t.encode()).hexdigest()),
                      "data/series-cache/%s/%s.json" % (hashlib.sha1(("tv:" + t).encode()).hexdigest()[:2], hashlib.sha1(("tv:" + t).encode()).hexdigest())]:
                try:
                    o = s3.get_object(Bucket="justhodl-dashboard-live", Key=k)
                    raw = o["Body"].read()
                    d = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
                    rows = d.get("ohlc") or d.get("bars") or d.get("obs") or []
                    r.log("KEY|%s|%s|%s rows|src %s|%s" % (t, k, len(rows), str(d.get("source"))[:80], o["LastModified"]))
                except Exception as e:  # noqa: BLE001
                    pass
        r.ok("done")


if __name__ == "__main__":
    main()

"""ops 19984 - read only: are the big December swings in Coin Metrics' exchange flows money moving or addresses being sorted anew? The stock held at
exchanges must move by what went in less what went out. Nothing is written. (Khalid 2027-01-01 17:00 UTC "review all the indicators")"""
from pathlib import Path
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

KEYS = ("FlowInExNtv", "FlowOutExNtv", "SplyExNtv")

with report("ops_19984_exchange_flows") as r:
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    for c in ("btc", "eth"):
        b = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/warm/coinmetrics/a/%s.json.gz" % c)["Body"].read()
        d = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
        r.log(c + " shape: " + str({k: (type(v).__name__, len(v) if hasattr(v, "__len__") else v) for k, v in d.items()})[:600])
        box = d.get("m") or d.get("metrics") or d.get("series") or d
        got = {}
        for k in KEYS:
            v = box.get(k) if isinstance(box, dict) else None
            if isinstance(v, dict):
                v = v.get("rows") or v.get("v") or v.get("points") or list(v.items())
            got[k] = v
            r.log("%s %s: %s ... %s" % (c, k, str((v or [])[:2])[:160], str((v or [])[-32:])[:1500]))

"""ops 19203 - which long daily histories JustHodl already keeps for things Khalid's notes come back to and the indicators can't read yet (Treasury
auctions, failed deliveries, breadth, margin debt, the dollar basis, funding). Read only: names, first and last day, how many readings."""
from pathlib import Path
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
import boto3  # noqa: E402
from ops_report import report  # noqa: E402

S3 = boto3.client("s3", region_name="us-east-1")
KEYS = ["data/auction-lab/history.json", "data/repo-lab/history.json", "data/warm/finra-margin/history.json", "data/sp500-breadth.json", "data/fed-buying/history.json", "data/warm/world-curves/series.json.gz", "data/liquidity-history.json",
        "data/eurodollar-history.json", "data/usd-funding-history.json", "data/ciss-sovereign-history.json", "data/crowding-board/history.json", "data/em-baskets/history.json", "data/global-liquidity-history.json", "data/futures-curves/history.json", "data/beta-leaders/series.json"]


def shape(x, depth=0):
    if isinstance(x, dict):
        if depth >= 3 or len(x) > 60:
            return "{%d: %s ...}" % (len(x), ", ".join(map(str, list(x)[:12])))
        return {k: shape(v, depth + 1) for k, v in x.items()}
    if isinstance(x, list):
        return "[%d] %s .. %s" % (len(x), json.dumps(x[0])[:90], json.dumps(x[-1])[:90]) if x else "[]"
    return str(x)[:60]


with report("ops_19203_khalid_more_sources") as r:
    for k in KEYS:
        try:
            b = S3.get_object(Bucket="justhodl-dashboard-live", Key=k)["Body"].read()
            d = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
            r.log(k + " " + json.dumps(shape(d))[:2600])
        except Exception as ex:  # noqa: BLE001
            r.log(k + " " + type(ex).__name__)
    for p in ("data/eurodollar", "data/xccy", "data/usd-funding", "data/funding", "data/auction", "data/swap", "data/basis", "data/etf-", "data/breadth"):
        z = S3.list_objects_v2(Bucket="justhodl-dashboard-live", Prefix=p, MaxKeys=40).get("Contents", [])
        r.log(p + " " + ", ".join("%s (%d)" % (o["Key"], o["Size"]) for o in z))
    r.ok("read")

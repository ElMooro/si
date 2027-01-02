"""Crypto tools, step 3: builds the private bank of every coin Binance ever listed against the dollar (dead ones included) for honest coin
tests. Public archive, free. The report holds counts only."""
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-crypto-strategies" / "source"))
from ops_report import report  # noqa: E402
import crypto_bank as K  # noqa: E402

with report("ops_19903_crypto_coin_bank") as r:
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    t = time.time()
    b = K.build(log=r.log)
    c = b["coins"]
    n = K.date.fromisoformat(b["last"]).toordinal() - K.D0.toordinal()
    dead = [k for k, x in c.items() if x["s"] + len(x["c"]) - 1 < n - 3]
    r.log("coins %d, no longer trading %d, days %d, last %s, %.0f s" % (len(c), len(dead), sum(len(x["c"]) for x in c.values()), b["last"], time.time() - t))
    r.log("cut in two: %s" % [k for k in c if "#" in k])
    big = []
    for k, x in c.items():
        for i in range(1, len(x["c"])):
            q = x["c"][i] / x["c"][i - 1]
            if q > 4 or q < 0.2:
                big.append((k, (K.D0 + K.timedelta(x["s"] + i)).isoformat(), round(q, 3)))
    r.log("one-day moves over 4 times: %s" % big[:60])
    r.log("dead: %s" % " ".join(sorted(dead)))
    by = {}
    for k, x in c.items():
        for y in range(2018, 2027):
            i = K.date(y, 1, 1).toordinal() - K.D0.toordinal()
            if x["s"] <= i < x["s"] + len(x["c"]):
                by[y] = by.get(y, 0) + 1
    r.log("coins on each January 1: %s" % by)
    raw = gzip.compress(json.dumps(b, separators=(",", ":")).encode(), 6)
    s3.put_object(Bucket="justhodl-dashboard-live", Key="crypto-lab-bank/v1/binance.json.gz", Body=raw, ContentType="application/gzip", CacheControl="no-cache")
    r.log("bank %d KB written" % (len(raw) // 1024))

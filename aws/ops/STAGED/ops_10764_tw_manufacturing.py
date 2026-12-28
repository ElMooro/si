"""ops 10764 (watchlist task, reads national-stats once for Taiwan): once national-stats 1.2.10 is deployed, reads Taiwan's statistics
office with its industrial production table and prints manufacturing output with its change on a year, to hold against TradingView's
Taiwan manufacturing production row (20.21). Nothing else is changed."""
import gzip
import io
import json
import pathlib
import sys
import time
import urllib.request
import zipfile

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402


def main():
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=905, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    src = ROOT / "aws/lambdas/justhodl-national-stats/source"
    with report("ops_10764_tw_manufacturing") as r:
        t = time.time()
        while True:
            g = lam.get_function(FunctionName="justhodl-national-stats")
            z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(g["Code"]["Location"], timeout=60).read()))
            if g["Configuration"].get("LastUpdateStatus") == "Successful" and z.read("ns_taiwan.py") == (src / "ns_taiwan.py").read_bytes():
                break
            if time.time() - t > 2100:
                r.fail("not deployed yet")
                return
            time.sleep(20)
        r.log("natstats %s" % lam.invoke(FunctionName="justhodl-national-stats", Payload=json.dumps({"only": ["ns-taiwan-stats"], "force": True}).encode())["Payload"].read()[:300])
        r.log("provider-series %s" % lam.invoke(FunctionName="justhodl-provider-series", Payload=json.dumps({"providers": ["ns-taiwan-stats"], "no_chain": True}).encode())["Payload"].read()[:300])
        bank = json.loads(gzip.decompress(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/warm/natstats/ns-taiwan-stats/series.json.gz")["Body"].read()))
        for s in bank.get("series") or []:
            if str(s["id"]).startswith("A050104010"):
                d = dict(map(tuple, s["obs"]))
                yoy = []
                for k in sorted(d)[-14:]:
                    y0 = "%d%s" % (int(k[:4]) - 1, k[4:])
                    if y0 in d and d[y0]:
                        yoy.append((k, d[k], round((d[k] / d[y0] - 1) * 100, 2)))
                r.log("SER %s %s n=%d %s" % (s["id"], s.get("name"), len(s["obs"]), yoy))
        r.ok("done")


if __name__ == "__main__":
    main()

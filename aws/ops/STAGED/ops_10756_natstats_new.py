"""ops 10756 (watchlist task): once national-stats 1.2.7 is the deployed code, reads its three new publishers (National Bank of Poland
rates, Bank of England database, Hong Kong C&SD business survey) and Taiwan's statistics office with its new import and export price
tables, rebuilds their library series, and prints the newest readings of each so they can be held against TradingView's values."""
import base64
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
NEW = ["ns-poland-nbp", "ns-uk-boe", "ns-hong-kong-csd", "ns-taiwan-stats"]
B = "justhodl-dashboard-live"


def main():
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=905, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    src = ROOT / "aws/lambdas/justhodl-national-stats/source"
    with report("ops_10756_natstats_new") as r:
        t = time.time()
        while True:
            g = lam.get_function(FunctionName="justhodl-national-stats")
            z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(g["Code"]["Location"], timeout=60).read()))
            if g["Configuration"].get("LastUpdateStatus") == "Successful" and all(z.read(f.name) == f.read_bytes() for f in list(src.glob("ns_*")) + [src / "lambda_function.py"]):
                break
            if time.time() - t > 2100:
                r.fail("the function is not the committed one yet")
                return
            time.sleep(20)
        r.log("deployed after %ds" % (time.time() - t))
        x = lam.invoke(FunctionName="justhodl-national-stats", LogType="Tail", Payload=json.dumps({"only": NEW, "force": True}).encode())
        tail = base64.b64decode(x.get("LogResult") or "").decode("utf-8", "replace")
        r.log("natstats %s | %s" % (x["Payload"].read()[:600], tail[-1500:].replace("\n", " | ")))
        r.log("provider-series %s" % lam.invoke(FunctionName="justhodl-provider-series", Payload=json.dumps({"providers": NEW, "no_chain": True}).encode())["Payload"].read()[:500])
        for slug in NEW:
            try:
                b = s3.get_object(Bucket=B, Key="data/warm/natstats/%s/series.json.gz" % slug)["Body"].read()
                bank = json.loads(gzip.decompress(b))
            except Exception as e:  # noqa: BLE001
                r.log("BANK %s missing %r" % (slug, e))
                continue
            for s in bank.get("series") or []:
                sid = str(s.get("id"))
                if slug == "ns-taiwan-stats" and not sid.startswith(("A0303", "A0304")):
                    continue
                obs = s.get("obs") or []
                r.log("SER|%s|%s|%s|n=%d|first=%s|%s" % (slug, sid, str(s.get("name"))[:90], len(obs), obs[0][0] if obs else None, obs[-14:] if slug == "ns-taiwan-stats" else obs[-4:]))
        r.ok("done")


if __name__ == "__main__":
    main()

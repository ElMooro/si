#!/usr/bin/env python3
"""ops 17914 - copies the documents the phone app's new screens are built from to the session that builds them, encrypted (a loose
git object, mobile/test/pictures.pem). Read only. The public log says sizes and dates, no figures. Args: names, or none for the list."""
import base64
import gzip
import io
import json
import os
import subprocess
import sys
import tarfile
import tempfile
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT, BUCKET = Path(__file__).resolve().parents[3], "justhodl-dashboard-live"
sys.path[:0] = [str(ROOT / "aws" / "lambdas" / "justhodl-community" / "source")]
NAMES = """econ-calendar risk-on-off decision-desk best-trades boom-signs boom-signs/stocks theme-heat theme-heat/moves theme-heat/hot-stocks market-cycle
where-to-hide khalid-indicators money-fund-flows crisis-score regime-map stock-valuations world-indices sector-rotation regime-board regime-verdict sell-signals
buy-check flow-dates explosive season season/live earnings sp500-money sp500-levels sp500-breadth repo-lab fed-buying watch-barometers inflation-breakdown jobs-breakdown
gdp-breakdown moves moves/money economic-surprise surprise-index global-cycle return-outlook category-odds investor-styles smart-money-footprints smart-money-footprints/assets
leverage-pulse etf-universe early-warning market-ai market-ai/short liquidity net-liquidity alarm-board stock-order sp500 combined-score risk-reward tool-verdicts
industry-cycle manufacturing em-baskets world-curves crypto-map global-markets commodity-map bond-map etf-map universe-heatmap leaders strength-wide polygon-today/today today dollar-desk
credit-cycle world-inflation world-growth trend-turns institutional-money institutions etf-flows portfolio-engine live-scorecard ways-in opportunity-finder screener/data""".split()


LOCAL = {}                                  # {key: document} worked out on this machine and not in the bucket (ops 17918 --look)


def main():
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    want = sys.argv[1:] or NAMES
    buf, tar = io.BytesIO(), None
    tar = tarfile.open(fileobj=buf, mode="w:gz")

    def one(n):
        k = n if n.endswith((".json", ".gz")) else (f"data/{n}.json" if not n.startswith("screener") else f"{n}.json")
        if k in LOCAL:
            return k, len(json.dumps(LOCAL[k])), "here", json.dumps(LOCAL[k]).encode()
        try:
            o = s3.get_object(Bucket=BUCKET, Key=k)
            if o["ContentLength"] > 9_000_000:
                return k, o["ContentLength"], str(o["LastModified"])[:16], None
            b = o["Body"].read()
            return k, len(b), str(o["LastModified"])[:16], gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
        except Exception as e:
            return k, 0, type(e).__name__, None
    with ThreadPoolExecutor(12) as ex:
        for k, n, t, b in ex.map(one, want):
            print(k, n, t)
            if b:
                i = tarfile.TarInfo(k)
                i.size = len(b)
                tar.addfile(i, io.BytesIO(b))
    if not sys.argv[1:]:
        try:
            import cf_cal
            import time
            key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/fmp/api-key", WithDecryption=True)["Parameter"]["Value"].strip()
            b = json.dumps(cf_cal.fetch(key, time.time())).encode()
            i = tarfile.TarInfo("live-calendar.json")
            i.size = len(b)
            tar.addfile(i, io.BytesIO(b))
        except Exception as e:
            print("calendar", type(e).__name__)
    tar.close()
    with tempfile.TemporaryDirectory() as d:
        a, c = Path(d) / "a", Path(d) / "c"
        a.write_bytes(buf.getvalue())
        subprocess.run(["openssl", "cms", "-encrypt", "-binary", "-aes-256-cbc", "-outform", "DER", "-in", str(a), "-out", str(c), str(ROOT / "mobile" / "test" / "pictures.pem")], check=True)
        body = json.dumps({"content": base64.b64encode(c.read_bytes()).decode(), "encoding": "base64"}).encode()
    r = urllib.request.Request(f"https://api.github.com/repos/{os.environ['GITHUB_REPOSITORY']}/git/blobs", data=body, headers={"Authorization": "Bearer " + os.environ["GH_TOKEN"], "Accept": "application/vnd.github+json", "User-Agent": "justhodl-ops"})
    print("sealed dump", json.loads(urllib.request.urlopen(r, timeout=300).read())["sha"], len(buf.getvalue()))


if __name__ == "__main__":
    main()

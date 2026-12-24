"""ops 16800 (fold the weak institutional pages): read-only look at the public documents behind the pages and at who runs."""
import gzip
import json
import pathlib
import sys
from concurrent.futures import ThreadPoolExecutor

import boto3

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET = "justhodl-dashboard-live"
DOCS = """data/whales.json data/smart-money-13f.json data/smart-money-clusters.json screener/smart-money.json screener/smart-money-holdings.json
data/institutional-footprint.json data/13f-aggregate.json data/13f-positions.json data/13f-book.json data/13f-clone-alpha.json data/insider-clusters.json
data/insider-buys-enriched.json data/insider-trades.json data/insider-trades-full.json data/insider-radar.json data/insider-industry-cluster.json data/insider-aggregate.json
data/insider-sell-cluster.json data/insider-history.json data/dark-pool.json data/dark-pool-weekly.json data/dix.json data/etf-fund-flows.json data/etf-true-flows.json
data/flow-lookthrough.json data/etf-holdings-research.json data/capital-flow-radar.json data/activist-13d.json data/activist-filings.json data/institutions.json
data/etf-universe.json data/ownership-feed.json data/who-buys.json data/sharadar.json data/hf-crowding.json data/crowding-board.json data/smart-money-footprints.json
data/institutions/managers.json data/institutions/m/1067983.json data/institutions/t/SPY.json data/institutions/t/NVDA.json data/stock-order.json data/insider-buyback-confluence.json""".split()
ENGINES = """whales institutional-footprint smart-money-13f smart-money-cluster smart-money-tracker smart-money-holdings insider-radar insider-trades insider-cluster-scanner
insider-buys-enriched insider-industry-cluster insider-aggregate insider-sell-cluster activist-13d activist-filings-scanner dark-pool etf-fund-flows etf-true-flows
flow-lookthrough etf-constituents capital-flow-radar institutions who-buys""".split()


def shape(o, depth=0):
    if isinstance(o, dict):
        ks = list(o)
        if depth >= 3:
            return "{%d keys: %s}" % (len(ks), ",".join(map(str, ks[:12])))
        return {str(k): shape(o[k], depth + 1) for k in ks[:45 if depth == 0 else 26]}
    if isinstance(o, list):
        return ["n=%d" % len(o)] + ([shape(o[0], depth + 1)] if o else [])
    return o if not isinstance(o, str) else o[:90]


def main():
    from ops_report import report
    s3 = boto3.client("s3")
    lam = boto3.client("lambda", region_name="us-east-1")
    with report("ops_16800_institutional_fold_probe") as r:
        def one(k):
            try:
                o = s3.get_object(Bucket=BUCKET, Key=k)
                b = o["Body"].read()
                n = len(b)
                if b[:2] == b"\x1f\x8b":
                    b = gzip.decompress(b)
                d = json.loads(b)
                s = json.dumps(shape(d), ensure_ascii=False)
                return "### %s · written %s · %d bytes\n%s" % (k, o["LastModified"].strftime("%m-%d %H:%M"), n, s[:3800])
            except Exception as e:  # noqa: BLE001
                return "### %s · %s" % (k, str(e)[:120])
        with ThreadPoolExecutor(8) as ex:
            for line in ex.map(one, DOCS):
                r.log(line)
        for e in ENGINES:
            try:
                c = lam.get_function_configuration(FunctionName="justhodl-" + e)
                try:
                    rc = lam.get_function_concurrency(FunctionName="justhodl-" + e).get("ReservedConcurrentExecutions")
                except Exception:  # noqa: BLE001
                    rc = "?"
                r.log("engine %s: code %s, %s MB, reserved %s" % (e, c["LastModified"][:16], c["MemorySize"], rc))
            except Exception as x:  # noqa: BLE001
                r.log("engine %s: %s" % (e, str(x)[:90]))
        r.ok("read")


if __name__ == "__main__":
    main()

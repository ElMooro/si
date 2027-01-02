"""ops 17211 (Khalid 2026-12-24 13:54 UTC: "run super smooth at the lowest dollar cost possible without affecting its data and quality") - the
engines that cost most and are plain Python move to AWS's cheaper processor (arm64: a fifth less for each second).  The code that runs now is
put back byte for byte, only the processor changes; an engine with anything compiled inside, or with a layer, is left alone.
Way back: python3 aws/ops/STAGED/ops_17211_cheaper_processors.py --undo (same bytes, old processor), and update the config.json files.
"""
from collections import Counter
from pathlib import Path
import base64
import concurrent.futures as cf
import hashlib
import io
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
WAVE = """
justhodl-alpha-council justhodl-asset-picker justhodl-bank-factors justhodl-bank-histories
justhodl-bcb-sgs justhodl-beta-leaders justhodl-bottom justhodl-buy-check
justhodl-campaign-scan justhodl-cds-desk justhodl-census-us justhodl-ciss-stress
justhodl-coinmetrics justhodl-corporate-actions justhodl-crowding-board justhodl-cycle-features
justhodl-data-census justhodl-data-library justhodl-ecb-deep justhodl-ecb-derived
justhodl-edgar-insiders justhodl-eia-series justhodl-engine-leaderboard justhodl-equity-research
justhodl-esma-ratings justhodl-etf-assets justhodl-etf-bank justhodl-etf-constituents
justhodl-etf-fund-flows justhodl-etf-global-desk justhodl-etf-holdings justhodl-etf-issuers
justhodl-etf-true-flows justhodl-etf-universe justhodl-event-desk justhodl-exchange-breadth
justhodl-factor-model justhodl-fifx-vol-migration justhodl-finra-agg justhodl-fiscaldata-full
justhodl-flow-lookthrough justhodl-fmp-ratios justhodl-fmp-walker justhodl-fortress
justhodl-fundamental-graphs justhodl-global-flow-desk justhodl-imf-full justhodl-index-breadth
justhodl-industry-rotation justhodl-institutions justhodl-katlin justhodl-lambda-inventory
justhodl-market-stats-bank justhodl-national-stats justhodl-opportunity-finder justhodl-options-analytics
justhodl-patent-velocity justhodl-pick-models justhodl-polygon-eod justhodl-polygon-futures-curves
justhodl-polygon-fx-regime justhodl-port-cargo justhodl-portfolio-builder justhodl-provider-bank
justhodl-provider-catalog justhodl-provider-series justhodl-quant-tools justhodl-regime-board
justhodl-repo justhodl-retail-flow justhodl-risk-regime justhodl-risk-reward
justhodl-sdmx-walker justhodl-search-library justhodl-sec-datasets justhodl-sec-ratios
justhodl-sell-rules justhodl-share-flows-desk justhodl-signal-genealogy justhodl-signal-harvester
justhodl-snb justhodl-src-mirror justhodl-stock-compare justhodl-stock-volatility
justhodl-strength justhodl-theme-heat justhodl-thesis-engine justhodl-tic-full
justhodl-tradingview justhodl-unemployment justhodl-vintage-fred justhodl-wl-engines
justhodl-xbrl-fundamentals
""".split()


def move(lam, fn, to):
    f = lam.get_function(FunctionName=fn)
    c = f["Configuration"]
    if c["Architectures"] == [to]:
        return fn, "already"
    if c.get("Layers") or c.get("PackageType") != "Zip" or not c["Runtime"].startswith("python"):
        return fn, "left: layer or other runtime"
    z = urllib.request.urlopen(f["Code"]["Location"], timeout=60).read()
    if base64.b64encode(hashlib.sha256(z).digest()).decode() != c["CodeSha256"]:
        return fn, "left: download differs"
    if any(n.endswith((".so", ".pyd", ".dylib")) or ".so." in n for n in zipfile.ZipFile(io.BytesIO(z)).namelist()):
        return fn, "left: compiled code inside"
    lam.update_function_code(FunctionName=fn, ZipFile=z, Architectures=[to], RevisionId=c["RevisionId"])
    for _ in range(40):
        s = lam.get_function_configuration(FunctionName=fn)
        if s.get("LastUpdateStatus") != "InProgress":
            break
        time.sleep(1.5)
    return fn, "moved" if s["Architectures"] == [to] and s["CodeSha256"] == c["CodeSha256"] and s.get("LastUpdateStatus") == "Successful" else "CHECK"


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(retries={"max_attempts": 12, "mode": "adaptive"}, max_pool_connections=8, read_timeout=90))
    to = "x86_64" if "--undo" in sys.argv else "arm64"

    def one(fn):
        try:
            return move(lam, fn, to)
        except Exception as e:  # noqa: BLE001
            return fn, "refused: " + (getattr(e, "response", {}).get("Error", {}).get("Code") or type(e).__name__)
    with report("ops_17211_cheaper_processors") as r:
        r.heading("ops 17211 - plain Python engines on the cheaper processor")
        with cf.ThreadPoolExecutor(5) as ex:
            rows = list(ex.map(one, WAVE))
        for what, n in Counter(x[1] for x in rows).most_common():
            r.log("%s: %d" % (what, n))
        for fn, what in rows:
            if what not in ("moved", "already"):
                r.warn("%s %s" % (fn, what))
        r.ok("done")


if __name__ == "__main__":
    main()

"""ops 13400 - read-only: inputs for one graded final decision per topic (Khalid, 2026-12-21 14:45 UTC: "unifiying different
data from different engines and pages to come with with one unified decision ... Analyze them all , rank them based on their
importance and grade them all and finally come up with one final conclusion").

Reads, changes nothing:
  * every top-level data/*.json in the site bucket: size and last write (freshness of every engine document)
  * a trimmed copy (lists cut to their first 3 and last 2 items, strings to 240 characters, 6 levels deep) of each engine
    document that speaks to a topic (markets, macro, crypto, bonds, gold, oil, dollar, stocks, positioning, sentiment)
  * whole copies of the regime verdict and its history
  * the shape of one bank file each from risk-engine-bank/v1 and asset-performance-bank/v2 (what the combined score reads)

Writes aws/ops/reports/13400-decision-inputs.json.gz. Exits 1 only when the bucket cannot be read.
"""
import gzip
import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_13400_decision_desk_inputs"
BUCKET = "justhodl-dashboard-live"
WHOLE = ["data/regime-verdict.json", "data/regime-verdict/history.json", "data/combined-score.json",
         "data/quant-tools.json", "data/pick-models.json", "data/sell-signals.json", "data/risk-reward.json"]
PEEK = """asset-picker bond-desk bond-vol bond-warroom breadth-divergence breadth-history breadth-thrust buyback-yield-ranking
commodity-curves commodity-map commodity-monitor corp-bonds cot-desk cot-extremes credit-before-equity credit-composite
credit-equity-divergence credit-stress cross-asset-regime crypto-basis crypto-confluence crypto-cot crypto-cycle-risk crypto-deep
crypto-dvol crypto-etf-flows crypto-exchange-flows crypto-funding crypto-liquidity crypto-ma200 crypto-map crypto-miners
crypto-opportunities crypto-options crypto-positioning crypto-pressure crypto-scorecard crypto-engine-trust cryptoquant-onchain
cta-trend-exhaust cycle-clock dollar-desk dollar-radar dxy-equity-divergence eia-energy equity-confluence equity-risk-premium
factor-regime fed-speak fedwatch fx-decomposition global-business-cycle global-liquidity global-recession gold-equity-rotation
industry-cycle liquidity-flow liquidity-inflection liquidity-pulse macro-nowcast macro-surprise ndx-spx-spread nowcast-desk
opportunities opportunity-finder polygon-fx-regime position-sizing positioning-analog predictability regime regime-board
regime-composite regime-map regime-playbook retail-sentiment revision-breadth risk-regime sector-rotation sector-tilt
sector-heatmap sector-emergence sell-rules sentiment-surveys sp500-watch spx-ma stock-bond-corr stock-signals strategist
strategy-portfolio systematic-flows treasury-auctions treasury-buyers treasury-fiscal vol-desk vol-radar vol-regime vol-surface
vvix-vov-regime yield-curve crisis-score alarm-board canary-warroom canary-grid systemic-stress us-cycle plumbing-gauges
earnings-growth beta-leaders carry-trade aaii-sentiment portfolio-builder portfolio-risk factor-risk dealer-gamma opportunity-scan
asset-performance risk-engine top-band momentum-scanner leaders strength stock-volatility campaign-scan fortress bottom katlin
global-markets global-flow-desk cds-desk fails-to-deliver repo auction-desk china-money korea-trade taiwan-revenue
fundamentals-history share-flows-desk institutions etf-bank damodaran gf-value crisis-composite verdict jh-fusion engine-fusion
signal-alerts world-indices sector-money return-outlook crisis-score""".split()


def trim(x, depth=0):
    if depth >= 6:
        return "<depth>"
    if isinstance(x, dict):
        keys = list(x)
        out = {k: trim(x[k], depth + 1) for k in keys[:60]}
        if len(keys) > 60:
            out["<more keys>"] = len(keys) - 60
        return out
    if isinstance(x, list):
        if len(x) <= 5:
            return [trim(v, depth + 1) for v in x]
        return [trim(v, depth + 1) for v in x[:3]] + ["<%d more>" % (len(x) - 5)] + [trim(v, depth + 1) for v in x[-2:]]
    if isinstance(x, str) and len(x) > 240:
        return x[:240] + "..."
    return x


with report(NAME) as r:
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    out = {"listing": {}, "peek": {}, "whole": {}, "banks": {}, "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    try:
        pg = s3.get_paginator("list_objects_v2")
        for page in pg.paginate(Bucket=BUCKET, Prefix="data/", Delimiter="/"):
            for o in page.get("Contents") or []:
                if o["Key"].endswith(".json"):
                    out["listing"][o["Key"]] = [o["Size"], o["LastModified"].strftime("%Y-%m-%dT%H:%M:%SZ")]
        r.ok("listed %d top-level data documents" % len(out["listing"]))
    except Exception as e:  # noqa: BLE001
        r.fail("listing failed: %s" % str(e)[:200])
        sys.exit(1)

    def load(key):
        try:
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            if raw[:2] == b"\x1f\x8b":
                raw = gzip.decompress(raw)
            return key, json.loads(raw), None
        except Exception as e:  # noqa: BLE001
            return key, None, str(e)[:120]

    keys = ["data/%s.json" % k for k in dict.fromkeys(PEEK)]
    with ThreadPoolExecutor(max_workers=12) as ex:
        for key, doc, err in ex.map(load, keys):
            if doc is None:
                out["peek"][key] = {"error": err}
            else:
                out["peek"][key] = trim(doc)
        for key, doc, err in ex.map(load, WHOLE):
            out["whole"][key] = doc if doc is not None else {"error": err}
    r.ok("peeked %d documents (%d missing)" % (len(keys), sum(1 for v in out["peek"].values() if isinstance(v, dict) and "error" in v)))
    for prefix in ("risk-engine-bank/v1/", "asset-performance-bank/v2/", "asset-picker-bank/pm/"):
        try:
            lst = s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix, MaxKeys=1000).get("Contents") or []
            names = [o["Key"][len(prefix):] for o in lst]
            out["banks"][prefix] = {"n": len(names), "names": names[:400]}
            first = next((o["Key"] for o in lst if o["Key"].endswith(("SPY.json.gz", "GCUSD.json.gz", "AAPL.json.gz"))), lst[0]["Key"] if lst else None)
            if first:
                _, doc, err = load(first)
                out["banks"][prefix]["sample_key"] = first
                out["banks"][prefix]["sample"] = trim(doc) if doc is not None else err
        except Exception as e:  # noqa: BLE001
            out["banks"][prefix] = {"error": str(e)[:160]}
    dest = ROOT / "aws" / "ops" / "reports" / "13400-decision-inputs.json.gz"
    dest.write_bytes(gzip.compress(json.dumps(out, default=str, separators=(",", ":")).encode(), 9))
    r.ok("wrote %s (%d bytes)" % (dest.name, dest.stat().st_size))

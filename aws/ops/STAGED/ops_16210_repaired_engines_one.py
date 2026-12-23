"""The engines of the first repair round (page audit, Khalid, 2026-12-23 17:39 UTC): each engine is run once after its new version is in place."""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402
from checks import repaired_engines  # noqa: E402

STAGES = [
    [
        ("justhodl-bank-factors", "fbf6c0e7"), ("justhodl-insider-trades", "fbf6c0e7"),
        ("justhodl-finviz-universe", "fbf6c0e7"), ("justhodl-ecb-derived", "fbf6c0e7"),
        ("justhodl-fundamental-census", "fbf6c0e7"), ("justhodl-share-flows-desk", "fbf6c0e7"),
        ("justhodl-whales", "fbf6c0e7"), ("justhodl-market-map", "fbf6c0e7"), ("justhodl-forward-orders", "fbf6c0e7"),
        ("justhodl-gf-value", "fbf6c0e7"), ("justhodl-accumulation-radar", "fbf6c0e7"),
        ("justhodl-insider-cluster-scanner", "fbf6c0e7"),
    ],
    [
        ("justhodl-factor-risk", "fbf6c0e7"), ("justhodl-opportunity-engine", "fbf6c0e7"), ("justhodl-backlog", "fbf6c0e7"),
        ("justhodl-finviz-signals", "fbf6c0e7"), ("justhodl-smart-beta", "fbf6c0e7"), ("justhodl-eva-spread", "fbf6c0e7"),
        ("justhodl-dividend-growth", "fbf6c0e7"), ("justhodl-spx-beaters", "fbf6c0e7"),
    ],
    [
        ("justhodl-alpha-calibrator", "fbf6c0e7"), ("justhodl-altseason", "fbf6c0e7"),
        ("justhodl-anomaly-detector", "fbf6c0e7"), ("justhodl-apac-flows", "fbf6c0e7"),
        ("justhodl-asymmetric-hunter", "fbf6c0e7"), ("justhodl-bagger-engine", "fbf6c0e7"),
        ("justhodl-blackswan-watch", "fbf6c0e7"), ("justhodl-cds-monitor", "fbf6c0e7"), ("justhodl-chokepoint", "fbf6c0e7"),
        ("justhodl-congress-alpha", "fbf6c0e7"), ("justhodl-cross-asset-rv", "fbf6c0e7"),
        ("justhodl-crypto-emergence", "fbf6c0e7"), ("justhodl-crypto-liquidity", "fbf6c0e7"),
        ("justhodl-crypto-narratives", "fbf6c0e7"), ("justhodl-cyclical-bagger", "fbf6c0e7"),
        ("justhodl-deal-scanner", "fbf6c0e7"), ("justhodl-deep-value-screener", "fbf6c0e7"),
        ("justhodl-dxy-predict", "fbf6c0e7"), ("justhodl-equity-ftd", "fbf6c0e7"),
        ("justhodl-euro-fragmentation", "fbf6c0e7"), ("justhodl-floor-audit", "fbf6c0e7"),
        ("justhodl-fundamentals-engine", "fbf6c0e7"), ("justhodl-funding-plumbing", "fbf6c0e7"),
        ("justhodl-gap-metrics", "fbf6c0e7"), ("justhodl-hot-money", "fbf6c0e7"), ("justhodl-index-recon", "fbf6c0e7"),
        ("justhodl-ipo-pipeline", "fbf6c0e7"), ("justhodl-master-allocator", "fbf6c0e7"),
        ("justhodl-merger-arb-risk", "fbf6c0e7"), ("justhodl-metals-miners", "fbf6c0e7"),
        ("justhodl-opex-calendar", "fbf6c0e7"), ("justhodl-pairs-scanner", "fbf6c0e7"),
        ("justhodl-rotation-dashboard", "fbf6c0e7"), ("justhodl-russell-recon-frontrun", "fbf6c0e7"),
        ("justhodl-rv-iv-scanner", "fbf6c0e7"), ("justhodl-sec-filing-diff", "fbf6c0e7"),
        ("justhodl-vix-backwardation-trigger", "fbf6c0e7"), ("justhodl-vol-regime", "fbf6c0e7"),
        ("justhodl-vol-target-unwind", "fbf6c0e7"),
    ],
    [
        ("justhodl-deep-value-overlap", "fbf6c0e7"), ("justhodl-catalyst", "fbf6c0e7"),
        ("justhodl-conviction-engine", "fbf6c0e7"), ("justhodl-crypto-confluence", "fbf6c0e7"),
        ("justhodl-edge-engine", "fbf6c0e7"), ("justhodl-allocator", "fbf6c0e7"), ("justhodl-factor-regime", "fbf6c0e7"),
    ],
    [
        ("justhodl-master-ranker", "fbf6c0e7"), ("justhodl-firm-stress", "3879c14e"),
    ],
]

with report("ops_16210_repaired_engines_one") as r:
    repaired_engines.run(r, STAGES)

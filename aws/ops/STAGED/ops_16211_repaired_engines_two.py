"""The engines of the second and third repair rounds (page audit, Khalid, 2026-12-23 17:39 UTC): each engine is run once after its new version is in place."""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402
from checks import repaired_engines  # noqa: E402

STAGES = [
    [
        ("justhodl-sec-13f", "fca57385"), ("justhodl-real-economy-collector", "f0efae0a"),
        ("justhodl-estimate-revisions", "f0efae0a"), ("justhodl-econ-calendar", "fca57385"),
        ("justhodl-signal-scorecard", "fca57385"), ("justhodl-dep-graph", "f0efae0a"), ("justhodl-wl-engines", "fca57385"),
        ("justhodl-fmp-bank", "f0efae0a"), ("justhodl-finviz-universe", "fca57385"),
    ],
    [
        ("justhodl-13f-positions", "fca57385"), ("justhodl-physical-econ", "f0efae0a"),
        ("justhodl-eps-revision-velocity", "f0efae0a"), ("justhodl-finviz-signals", "fca57385"),
        ("justhodl-data-census", "f0efae0a"), ("justhodl-provenance-rollup", "f0efae0a"),
    ],
    [
        ("bea-economic-agent", "fca57385"), ("bls-labor-agent", "fca57385"), ("cftc-futures-positioning-agent", "fca57385"),
        ("eia-energy-agent", "f0efae0a"), ("justhodl-accum-composite", "fca57385"), ("justhodl-asia-leads", "f0efae0a"),
        ("justhodl-auction-desk", "fca57385"), ("justhodl-backtest-engine", "fca57385"), ("justhodl-beneish", "fca57385"),
        ("justhodl-bond-desk", "f0efae0a"), ("justhodl-bond-regime-detector", "f0efae0a"),
        ("justhodl-boom-stage", "f0efae0a"), ("justhodl-bottleneck-boom", "fca57385"),
        ("justhodl-bottom-signals", "f0efae0a"), ("justhodl-brain-compiler", "fca57385"),
        ("justhodl-buzz-velocity", "f0efae0a"), ("justhodl-calibration-fleet", "f0efae0a"),
        ("justhodl-calibration-snapshotter", "fca57385"), ("justhodl-canary-macro", "fca57385"),
        ("justhodl-carry-surface", "f0efae0a"), ("justhodl-cb-stance", "f0efae0a"), ("justhodl-cds-proxy", "f0efae0a"),
        ("justhodl-consumer-pulse", "fca57385"), ("justhodl-corp-bonds", "f0efae0a"),
        ("justhodl-correlation-surface", "f0efae0a"), ("justhodl-cost-anomaly", "fca57385"),
        ("justhodl-cot-tracker", "f0efae0a"), ("justhodl-debate-engine", "fca57385"),
        ("justhodl-dislocation-ai", "f0efae0a"), ("justhodl-dislocation-detector", "f0efae0a"),
        ("justhodl-distribution-composite", "fca57385"), ("justhodl-earnings-sentiment", "fca57385"),
        ("justhodl-eba-risk-dashboard", "f0efae0a"), ("justhodl-ecb-history", "f0efae0a"),
        ("justhodl-engine-leaderboard", "fca57385"), ("justhodl-epu", "fca57385"), ("justhodl-esma-ratings", "f0efae0a"),
        ("justhodl-etf-census", "baac5d4b"), ("justhodl-factor-returns", "fca57385"), ("justhodl-fdic-bankfind", "fca57385"),
        ("justhodl-fed-pivot-factor-router", "f0efae0a"), ("justhodl-fed-speak", "f0efae0a"),
        ("justhodl-fi-census", "fca57385"), ("justhodl-fifx-vol-migration", "f0efae0a"),
        ("justhodl-fleet-integrity", "fca57385"), ("justhodl-flow-confluence", "fca57385"),
        ("justhodl-fragile-states-index", "f0efae0a"), ("justhodl-gdelt-sentiment", "f0efae0a"),
        ("justhodl-global-flows", "fca57385"), ("justhodl-global-macro", "fca57385"), ("justhodl-google-trends", "fca57385"),
        ("justhodl-gov-sources", "f0efae0a"), ("justhodl-grid-queue", "fca57385"), ("justhodl-health-monitor", "fca57385"),
        ("justhodl-hedge-pnl", "f0efae0a"), ("justhodl-historical-analogs", "f0efae0a"),
        ("justhodl-history-snapshotter", "f0efae0a"), ("justhodl-hot-stocks-digest", "fca57385"),
        ("justhodl-ignition", "fca57385"), ("justhodl-import-sentinel", "f0efae0a"),
        ("justhodl-insider-industry-cluster", "fca57385"), ("justhodl-insider-trades", "f0efae0a"),
        ("justhodl-institutional-footprint", "f0efae0a"), ("justhodl-invest", "fca57385"),
        ("justhodl-lambda-inventory", "f0efae0a"), ("justhodl-liq-indicators", "f0efae0a"),
        ("justhodl-liquidity-capacity", "fca57385"), ("justhodl-live-scorecard", "f0efae0a"),
        ("justhodl-ma-reversion", "fca57385"), ("justhodl-macro-confluence", "f0efae0a"),
        ("justhodl-macro-predict", "fca57385"), ("justhodl-manufacturing", "f0efae0a"),
        ("justhodl-market-internals", "fca57385"), ("justhodl-momentum-breakout", "fca57385"),
        ("justhodl-naaim", "f0efae0a"), ("justhodl-narrative-density-tracker", "fca57385"),
        ("justhodl-news-velocity", "fca57385"), ("justhodl-nowcast-desk", "fca57385"),
        ("justhodl-nyfed-dealer-survey", "f0efae0a"), ("justhodl-options-flow", "f0efae0a"),
        ("justhodl-paper-book", "fca57385"), ("justhodl-pjm-grid", "f0efae0a"), ("justhodl-plumbing-aggregator", "f0efae0a"),
        ("justhodl-pnl-tracker", "fca57385"), ("justhodl-portwatch", "fca57385"), ("justhodl-readthrough", "fca57385"),
        ("justhodl-rebalance-radar", "fca57385"), ("justhodl-reports-builder", "fca57385"),
        ("justhodl-rotation-radar", "fca57385"), ("justhodl-sec-8k", "fca57385"),
        ("justhodl-sec-filings-intel", "fca57385"), ("justhodl-sector-emergence", "fca57385"),
        ("justhodl-signal-portfolio", "fca57385"), ("justhodl-smart-money-13f", "fca57385"),
        ("justhodl-smart-money-tracker", "fca57385"), ("justhodl-spinoff-desk", "f0efae0a"),
        ("justhodl-stock-buying", "f0efae0a"), ("justhodl-structural-pre-signals", "fca57385"),
        ("justhodl-supply-inflection-scanner", "fca57385"), ("justhodl-tail-hedge", "fca57385"),
        ("justhodl-talent-migration", "fca57385"), ("justhodl-top-signals", "f0efae0a"),
        ("justhodl-trade-evaluator", "fca57385"), ("justhodl-tradingview", "f0efae0a"),
        ("justhodl-treasury-noise", "fca57385"), ("justhodl-tv-watchlist-tracker", "f0efae0a"),
        ("justhodl-universe-discovery", "fca57385"), ("justhodl-vol-radar", "f0efae0a"),
        ("justhodl-worldbank-wgi", "f0efae0a"), ("justhodl-yen-carry", "f0efae0a"),
        ("manufacturing-global-agent", "fca57385"), ("nasdaq-datalink-agent", "f0efae0a"),
    ],
    [
        ("justhodl-capital-flow", "0f60a368"), ("justhodl-smart-money-cluster", "0f60a368"), ("justhodl-wl-fusion", "b3bac320"),
        ("justhodl-stock-xray", "f0efae0a"), ("justhodl-best-setups", "f0efae0a"),
        ("justhodl-opportunity-screener", "f0efae0a"), ("justhodl-equity-confluence", "f0efae0a"),
        ("justhodl-catalyst-calendar", "fca57385"), ("justhodl-earnings-whisper", "f0efae0a"),
    ],
    [
        ("justhodl-regime-composite", "f0efae0a"), ("justhodl-strategist", "fca57385"),
        ("justhodl-market-machine", "f0efae0a"), ("justhodl-firm-risk-board", "f0efae0a"),
        ("justhodl-ai-brief-router", "f0efae0a"),
    ],
]

with report("ops_16211_repaired_engines_two") as r:
    # no second e-mail of the day, no alert: only the documents are written again
    done = repaired_engines.already_ran(ROOT / "aws/ops/reports/latest/ops_16211_repaired_engines_two.md")
    for reader in ("justhodl-13f-positions", "justhodl-capital-flow"):  # they read the 13F list, whose repair came later
        if done.get("justhodl-sec-13f") and "justhodl-smart-money-13f" not in done:
            done.pop(reader, None)
    repaired_engines.run(r, STAGES, workers=4, before=done,
                         payloads={"justhodl-hot-stocks-digest": {"email": False}, "justhodl-carry-surface": {"suppress_alerts": True}})

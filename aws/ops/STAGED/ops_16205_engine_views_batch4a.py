#!/usr/bin/env python3
"""ops 16205 - engine pictures proven live in a browser (Khalid 2026-12-23 17:39 UTC, the best visual per engine). Changes nothing."""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "checks"))
from engine_view_proof import prove  # noqa: E402

prove("ops_16205_engine_views_batch4a", "Engine pictures, batch 4: company quality, price action and rotation",
      " ".join(["beneish magic-formula master-rank fundamentals eps-velocity revenue-acceleration earnings-quality earnings-pead pead-signals quality-cycle quality-on-sale quality-sector cash-conversion-cycle cash-profitability valuations valuations-macro gf-value eva starmine smart-beta spx-beaters readthrough supply-inflection scarcity-radar invest stocks/index opportunities screener/index",
                "highs-lows leader-observations ma/index ma-reversion capitulation market-internals pre-pump-radar ignition trend-engine trends/index rotation-chains rotation-radar rotation/index rotation-dashboard sector-emergence finviz finiviz index-recon rebalance-radar catalyst catalyst/index anomaly/index buzz-velocity dislocations early-signals chart-patterns merger-arb merger-arb-risk pairs-arb"]).split(), phone=3)

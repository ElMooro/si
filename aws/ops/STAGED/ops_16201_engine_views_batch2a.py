#!/usr/bin/env python3
"""ops 16201 - engine pictures proven live in a browser (Khalid 2026-12-23 17:39 UTC, the best visual per engine). Changes nothing."""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "checks"))
from engine_view_proof import prove  # noqa: E402

prove("ops_16201_engine_views_batch2a", "Engine pictures, batch 2: economy, central banks, stress and flows",
      " ".join(["bls ppi-acceleration nowcast-desk macro-predict global-recession consumer-pulse construction-housing physical-economy freight-pulse portwatch import-canary ecb ecb-history euro-fragmentation boj-detail snb-detail apac cb-injection term-premium yield-curve treasury-noise",
                "auctions auction-crisis funding-plumbing primary-dealers ciss sovereign-stress global-sovereign tail-risk blackswan-watch market-extremes liquidity-reversal risk-regime flows capital-flow capital-flow-radar global-flows flow-confluence hot-money factor-returns factor-regime carry"]).split(), phone=3)

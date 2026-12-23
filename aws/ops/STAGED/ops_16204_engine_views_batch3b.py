#!/usr/bin/env python3
"""ops 16204 - engine pictures proven live in a browser (Khalid 2026-12-23 17:39 UTC, the best visual per engine). Changes nothing."""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "checks"))
from engine_view_proof import prove  # noqa: E402

prove("ops_16204_engine_views_batch3b", "Engine pictures, batch 3: volatility, risk, short selling, rates and money",
      " ".join(["vol vol-regime vol-radar volatility volatility-observations vix-curve vix-capitulation bond-vol fifx-vol implied-prob options-analytics options-scanner 0dte/index gex/index opex-calendar vol-target-unwind tail-hedge hedge-planner short-interest-research short-pressure short-volume-research short/index squeeze squeeze-fuel microcap-float-squeeze fails fails-to-deliver risk-desk risk-radar risk-monitor risk-gate risk-sizer firm-risk-board firm-stress factor-risk jsi global-stress financial-conditions defcon systemic-stress vrp",
                "dollar dxy-predict fx-research yen-carry switzerland ecb-detail euro/index cross-asset-flow cross-asset-rv global-liquidity global-tide liq-indicators liquidity-capacity fedwatch fomc treasury-auctions treasury-desk bond-desk credit-desk credit/index cds-monitor fixed-income-census sovereign-desk money-flow ici-flows sector-flow"]).split(), phone=3)

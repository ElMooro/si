#!/usr/bin/env python3
"""ops 16206 - engine pictures proven live in a browser (Khalid 2026-12-23 17:39 UTC, the best visual per engine). Changes nothing."""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "checks"))
from engine_view_proof import prove  # noqa: E402

prove("ops_16206_engine_views_batch4b", "Engine pictures, batch 4: signals, briefs, desks and the system itself",
      " ".join(["top-signals signals signal-replay signal-scorecard signal-halflife signal-intelligence signal-genealogy bottom-signals compound-signals confluence convergence-desk conviction/index proven-alpha proven-portfolio alpha/index alpha-families calibration/index weights backtest backtests proof performance scorecard track-public retail-edges event-study predictability ai_predictions horizons",
                "quantum-desk fusion brief today read dossier desk desk-allocator allocator master-allocator sizing theses ka/index research reports intel/index intelligence intelligence/index web/intel/index future-intel market-measurements regime why-now",
                "news gdelt sentiment aaii positioning/index cot/index retail/index trades/index data-census data-quality data-sources engines-data gov-sources dep-graph integrity observability system vintages polygon fmp nasdaq-datalink canaries tv-workbench tv-watchlist-tape fleet-map fleet-edge fleet-health"]).split(), phone=3)

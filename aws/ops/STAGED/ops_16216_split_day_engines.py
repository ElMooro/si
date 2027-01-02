"""The engines that read stored prices through split_heal, once more after its repair of a split recorded weeks after the price
jump (Khalid, 2026-12-23 17:39 UTC page audit). First the store with the later splits named, then its readers."""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402
from checks import repaired_engines  # noqa: E402

FIX = "baac5d4b"
STAGES = [
    [("justhodl-polygon-eod", "e449e8af"), ("justhodl-fmp-walker", "e449e8af")],
    [("justhodl-bank-factors", FIX)],
    [("justhodl-%s" % n, FIX) for n in ("factor-risk", "factor-regime", "etf-census", "industry-rotation", "ma200-reclaim",
                                        "theme-rotation-engine", "pairs-scanner", "market-map")],
]

with report("ops_16216_split_day_engines") as r:
    repaired_engines.run(r, STAGES, workers=3)

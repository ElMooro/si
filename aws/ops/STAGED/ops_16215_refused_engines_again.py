"""Four engines were refused by the price provider while forty engines ran side by side in ops 16210: run them again, one at a
time, so their pages carry a real reading (Khalid, 2026-12-23 17:39 UTC page audit)."""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402
from checks import repaired_engines  # noqa: E402

STAGES = [[("justhodl-index-recon", "fbf6c0e7")], [("justhodl-metals-miners", "fbf6c0e7")], [("justhodl-ipo-pipeline", "fbf6c0e7")],
          [("justhodl-russell-recon-frontrun", "fbf6c0e7")]]

with report("ops_16215_refused_engines_again") as r:
    repaired_engines.run(r, STAGES, workers=1)

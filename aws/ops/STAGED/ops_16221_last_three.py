"""Three more repaired engines that had not run since their repair, and the page monitor (Khalid, 2026-12-23 17:39 UTC page audit)."""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402
from checks import repaired_engines  # noqa: E402

with report("ops_16221_last_three") as r:
    repaired_engines.run(r, [[("justhodl-gamma-vol", "fbf6c0e7"), ("justhodl-equity-ftd", "fbf6c0e7"),
                              ("justhodl-future-intelligence", "3879c14e"), ("justhodl-synthetic-monitor", "cd88bfa6")]], workers=2)

"""The engines of the first repair round that had not run since their repair, and the page monitor on its new version
(Khalid, 2026-12-23 17:39 UTC page audit)."""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402
from checks import repaired_engines  # noqa: E402

NAMES = ("ppi-acceleration", "divergence-engine-v2", "import-canary", "construction-housing", "snb-detail", "global-sovereign",
         "congress-direct")

with report("ops_16220_first_repairs") as r:
    repaired_engines.run(r, [[("justhodl-" + n, "b940448f") for n in NAMES] + [("justhodl-synthetic-monitor", "cd88bfa6")]], workers=3)

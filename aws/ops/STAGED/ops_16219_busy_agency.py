"""The BEA engine once more on the version that waits for a busy agency and four repaired engines whose own
run is days away (Khalid, 2026-12-23 17:39 UTC page audit)."""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402
from checks import repaired_engines  # noqa: E402

with report("ops_16219_busy_agency") as r:
    repaired_engines.run(r, [[(n, "f0efae0a") for n in ("justhodl-ici-flows", "justhodl-synthetic-monitor")]
                             + [("justhodl-earnings-quality", "e19906ca"), ("justhodl-stress-scenarios", "382c2f5c"), ("bea-economic-agent", "48363baf")]], workers=3)

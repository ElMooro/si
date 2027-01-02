"""The engines whose first run on the repaired version met a closed source or a refused start, once more (Khalid, 2026-12-23
17:39 UTC page audit). FRED refuses a date it does not know yet, so nothing here runs between 00:00 and 06:00 UTC."""
from datetime import datetime, timezone
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402
from checks import repaired_engines  # noqa: E402

FIX = "f0efae0a"
STAGES = [
    [("nasdaq-datalink-agent", FIX), ("eia-energy-agent", "69e3bc6b"), ("bea-economic-agent", "fca57385"), ("justhodl-boom-stage", FIX),
     ("justhodl-asia-leads", FIX), ("justhodl-sovereign-stress", "18d9a463"), ("justhodl-etf-census", "5c696f06")],
    [("justhodl-market-machine", "1a2b5269")],
]

with report("ops_16218_last_round") as r:
    if datetime.now(timezone.utc).hour < 6:
        r.fail("too early: FRED's new day starts at 06:00 UTC")
    else:
        repaired_engines.run(r, STAGES, workers=3, payloads={"nasdaq-datalink-agent": {"mode": "publish"}})

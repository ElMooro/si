#!/usr/bin/env python3
"""ops 19727 - industry booms and busts (Khalid, Dec 30 2026): every US stock month by month into the private bank, for the test of which stocks inside
a strong industry to look at.  The report holds counts only."""
import subprocess
import sys
import warnings
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "scripts" / "boom_signs")]
from ops_report import report  # noqa: E402

with report("ops_19727_boom_signs_stocks") as r:
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "openpyxl", "numpy"], check=True)
    warnings.filterwarnings("ignore")
    r.heading("Every stock, month by month")
    import stocks
    stocks.main(log=r.log)

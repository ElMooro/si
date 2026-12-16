"""ops 8025 - read-only live recheck after the ops 8024 findings.

8024 found: a fixed range volume profile whose second click lands right of the last bar was not drawn (the chart ignored the click),
and the portfolio lab put "Your portfolio" above the S&P 500 row when SPY is a holding. Fixed in the engine (range tools end at the
last bar when clicked past it) and jh-portfolio-lab.js (S&P 500 row first; falls of 15%+ on the way back to a record, such as 2010
and 2011, now listed). This reruns every 8024 check (chart pro tools + portfolio lab, desktop and phone) on the new files.
Read-only. Pictures go in the report.
"""
import importlib.util
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
_spec = importlib.util.spec_from_file_location("p8024", str(ROOT / "aws/ops/STAGED/ops_8024_pro_tools_fix_and_portfolio_lab_proof.py"))
p8024 = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(p8024)
p8024.NAME = "ops_8025_pro_tools_lab_recheck"

_get = p8024.p8040.get


def _ready_get(path):
    body = _get(path)
    if path == "/jh-chart-engine.js" and "range tool clicked past the last bar" not in body:
        return ""
    if path == "/jh-portfolio-lab.js" and "function recordFalls(" not in body:
        return ""
    return body


p8024.p8040.get = _ready_get


if __name__ == "__main__":
    p8024.main()

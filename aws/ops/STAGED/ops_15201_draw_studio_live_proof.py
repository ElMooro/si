"""ops 15201 - read-only live proof: the drawing tools version 2 on the main chart and the second chart, as the site serves them.

Same steps as ops 15200 (desktop with a mouse, phone with touch, both charts), on the live files. Pictures go in the report.
"""
import importlib.util
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
_s = importlib.util.spec_from_file_location("p15200", str(ROOT / "aws/ops/STAGED/ops_15200_draw_studio_preview.py"))
p = importlib.util.module_from_spec(_s)
_s.loader.exec_module(p)

if __name__ == "__main__":
    p.go("ops_15201_draw_studio_live_proof", None, wait='VERSION = "2.0.0"')
    sys.exit(0)  # go() ends with sys.exit(1) itself when a step fails

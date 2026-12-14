#!/usr/bin/env python3
"""ops 7901 - read only, re-runnable: the same pictures as ops 7900, after the redesign went live.

Khalid, 2026-12-14: "All heatmaps and almost all pages of engines need major iux design improvements bcs they look
like crap". Waits until the site serves the new near-black colour pass (theme-color #0b0c0e on heatmap.html), then
takes the pictures again at desktop and phone widths and fails on any script error or page running off the side.
"""
import importlib.util
from pathlib import Path

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("ops_7900", next(HERE.glob("ops_7900_*.py")))
base = importlib.util.module_from_spec(spec)
spec.loader.exec_module(base)

if __name__ == "__main__":
    base.run("after", "ops_7901_design_after_shots", wait_for=("heatmap.html", 'content="#0b0c0e"'), strict=True)

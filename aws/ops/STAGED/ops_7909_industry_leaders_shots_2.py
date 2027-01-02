#!/usr/bin/env python3
"""ops 7909 - read only, re-runnable: pictures of the industry leaders heat map after the phone layout fix, and the S&P 500 map.

Khalid, 2026-12-14: "Add another heatmaps that show each industry leaders". Waits until the site serves the phone
board fix, then takes desktop and phone pictures (phone: top and the board) and fails on script errors or overflow.
"""
import importlib.util
from pathlib import Path

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("ops_7900", next(HERE.glob("ops_7900_*.py")))
base = importlib.util.module_from_spec(spec)
spec.loader.exec_module(base)

if __name__ == "__main__":
    base.run("ilm2", "ops_7909_industry_leaders_shots_2", pages=["industry-leaders-map.html", "market-map.html"],
             phone=["industry-leaders-map.html", "market-map.html"],
             wait_for=("industry-leaders-map.html", "calc(33.3% - 3px)"), strict=True,
             extra={"industry-leaders-map.html phone": "#board", "industry-leaders-map.html desk": "#map",
                    "market-map.html phone": "#map"})

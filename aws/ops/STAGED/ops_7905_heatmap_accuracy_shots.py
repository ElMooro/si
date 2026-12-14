#!/usr/bin/env python3
"""ops 7905 - read only, re-runnable: pictures of every heat map after the accuracy fixes went live.

Khalid, 2026-12-14: "Sp 500 market cap heatmap is wrong so check the accuracy of all heatmaps and improve their iux designs".
Waits until market-map.html serves the new live/close line, then takes every heat map picture (desktop + phone) and
fails on script errors or sideways overflow.
"""
import importlib.util
from pathlib import Path

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("ops_7900", next(HERE.glob("ops_7900_*.py")))
base = importlib.util.module_from_spec(spec)
spec.loader.exec_module(base)

PAGES = base.HEAT + ["unemployment.html"]

if __name__ == "__main__":
    base.run("acc", "ops_7905_heatmap_accuracy_shots", pages=PAGES, phone=["market-map.html", "global-macro.html"],
             wait_for=("market-map.html", "prices about 15 mi"), strict=True)

#!/usr/bin/env python3
"""ops 7902 - read only, re-runnable: the redesign pictures again after the second fix went live.

Khalid, 2026-12-14: "All heatmaps and almost all pages of engines need major iux design improvements bcs they look
like crap". The first after run (ops 7901) showed body text turned light blue on some pages, a broken icon glyph in
the top bar and the market map's range buttons running off a phone screen. Waits until earnings.html serves the
neutral body text (--fg-1:#eef0f4), then takes every picture again and fails on script errors or overflow.
"""
import importlib.util
from pathlib import Path

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("ops_7900", next(HERE.glob("ops_7900_*.py")))
base = importlib.util.module_from_spec(spec)
spec.loader.exec_module(base)

if __name__ == "__main__":
    base.run("after2", "ops_7902_design_after_shots_2", wait_for=("earnings.html", "--fg-1:#eef0f4"), strict=True)

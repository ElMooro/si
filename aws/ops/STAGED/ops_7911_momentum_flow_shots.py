#!/usr/bin/env python3
"""ops 7911 - read only, re-runnable: desktop and phone pictures of the momentum heat map and the money flow heat map.

Khalid, 2026-12-14: momentum heat map and a heat map of money flowing in and out of stocks and ETFs. Waits until the
site serves both pages, then takes pictures of the map, the board, the most / least lists and the ETF views, and
fails on script errors or sideways overflow.
"""
import importlib.util
from pathlib import Path

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("ops_7900", next(HERE.glob("ops_7900_*.py")))
base = importlib.util.module_from_spec(spec)
spec.loader.exec_module(base)

CLICK = "js:(()=>{%s})()"
LISTS = CLICK % "document.querySelector('#view span[data-k=lists]').click();window.scrollTo(0,0)"
BOARD = CLICK % "document.querySelector('#view span[data-k=board]').click();window.scrollTo(0,0)"
ETF_MAP = CLICK % "document.querySelector('#uni span[data-k=etf]').click();document.querySelector('#view span[data-k=map]').click();window.scrollTo(0,0)"
ETF_LISTS = CLICK % "document.querySelector('#uni span[data-k=etf]').click();document.querySelector('#view span[data-k=lists]').click();window.scrollTo(0,0)"

if __name__ == "__main__":
    base.run("mfm", "ops_7911_momentum_flow_shots", pages=["momentum-map.html", "money-flow-map.html"],
             phone=["momentum-map.html", "money-flow-map.html"],
             wait_for=("money-flow-map.html", "Money Flow Heat Map"), strict=True,
             extra={"momentum-map.html desk": [BOARD, LISTS, ETF_MAP],
                    "money-flow-map.html desk": [BOARD, LISTS, ETF_MAP, ETF_LISTS],
                    "momentum-map.html phone": ["#board", LISTS],
                    "money-flow-map.html phone": ["#board", ETF_LISTS]})

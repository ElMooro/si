#!/usr/bin/env python3
"""ops 8482 - read only, re-runnable: desktop and phone pictures of the ETF, bond, commodity and crypto treemaps and
the S&P 500 map's new row of links (Khalid, 2026-12-16: "In market cap - s&p500 treemap you should also add etf,
commodities, crypto, bonds to each their own heatmap"). Fails on script errors or sideways overflow."""
import importlib.util
from pathlib import Path

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("ops_7900", next(HERE.glob("ops_7900_*.py")))
base = importlib.util.module_from_spec(spec)
spec.loader.exec_module(base)

CLICK = "js:(()=>{%s})()"
W1M = CLICK % "const e=document.querySelector('#tf span[data-k=m1]');if(e)e.click();window.scrollTo(0,0)"
PAGES = ["market-map.html", "etf-map.html", "bond-map.html", "commodity-map.html", "crypto-map.html"]

if __name__ == "__main__":
    base.run("assetmaps", "ops_8482_asset_maps_shots", pages=PAGES, phone=PAGES[1:],
             wait_for=("jh-asset-map.js", "white-space:nowrap"), strict=True,
             extra={"etf-map.html desk": ["#groups", W1M],
                    "bond-map.html desk": ["#groups"],
                    "commodity-map.html desk": ["#groups", W1M],
                    "crypto-map.html desk": ["#groups"],
                    "crypto-map.html phone": ["#groups"]})

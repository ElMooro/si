#!/usr/bin/env python3
"""ops 17916 (read only): gold and oil had no price on the phone's first screen. What does the price route answer for futures, per range?"""
import json, sys, urllib.request, urllib.parse
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "shared"))
import jh_pass  # noqa: F401  (signs our own addresses)
P = "https://justhodl-data-proxy.raafouis.workers.dev/yf-ohlc?"
for s in ("GC=F", "CL=F", "SI=F", "HG=F", "NG=F", "DX-Y.NYB", "^VIX"):
    row = []
    for q in ({"range": "5d", "nowarehouse": 1}, {"range": "1mo", "nowarehouse": 1}, {"range": "3mo", "nowarehouse": 1}, {"range": "1mo"}):
        u = P + urllib.parse.urlencode({"symbol": s, **q})
        try:
            d = json.loads(urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0"}), timeout=25).read())
            b = d.get("bars") or []; row.append(f"{q}: {len(b)} last {str((b[-1].get('date') or b[-1].get('time') or b[-1].get('t')) if b else '-')[:10]} {d.get('source')}")
        except Exception as e:
            row.append(f"{q}: {type(e).__name__} {getattr(e, 'code', '')}")
    print(s, "|", " | ".join(row), flush=True)

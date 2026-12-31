#!/usr/bin/env python3
"""ops 17917 (read only): what does Yahoo itself send for a future over five days, that our price route turns into no bars?"""
import json, urllib.request, urllib.parse
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36", "Accept": "application/json"}
for s in ("GC=F", "CL=F", "DX-Y.NYB", "EURUSD=X"):
    for q in ("interval=1d&range=5d", "interval=1d&range=1mo"):
        try:
            d = json.loads(urllib.request.urlopen(urllib.request.Request(f"https://query1.finance.yahoo.com/v8/finance/chart/{urllib.parse.quote(s)}?{q}", headers=UA), timeout=20).read())
            r = (d["chart"]["result"] or [{}])[0]; t = r.get("timestamp") or []; c = ((r.get("indicators") or {}).get("quote") or [{}])[0].get("close") or []; m = r.get("meta") or {}
            print(s, q, "| stamps", len(t), t[-3:], "| closes", len(c), "empty", sum(x is None for x in c), "|", {k: m.get(k) for k in ("dataGranularity", "range", "exchangeTimezoneName", "instrumentType", "regularMarketTime")}, "price" if m.get("regularMarketPrice") else "no price", d["chart"].get("error"), flush=True)
        except Exception as e:
            print(s, q, type(e).__name__, str(e)[:120], flush=True)

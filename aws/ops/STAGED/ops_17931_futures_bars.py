#!/usr/bin/env python3
"""ops 17931 (read only): do the futures that the phone's alerts read answer with bars? Counts only, no prices."""
import json
import os
import sys
import time
import urllib.parse
import urllib.request

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "shared"))
import jh_pass  # noqa: E402

for host in ("https://justhodl-data-proxy.raafouis.workers.dev",):
    for s in ("GC=F", "CL=F", "SI=F", "ES=F"):
        u = host + "/yf-ohlc?symbol=" + urllib.parse.quote(s) + "&range=5d&interval=1d&nowarehouse=1"
        t = time.time()
        try:
            with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0", **jh_pass.headers(u)}), timeout=30) as r:
                d = json.loads(r.read())
            b = d.get("bars") or []
            print(s, r.status, "bars", len(b), "keys", sorted(d)[:12], "last", str((b or [{}])[-1].get("time") if b and isinstance(b[-1], dict) else None), "%.1fs" % (time.time() - t))
        except Exception as e:  # noqa: BLE001
            body = e.read()[:200] if hasattr(e, "read") else b""
            print(s, type(e).__name__, getattr(e, "code", ""), body, "%.1fs" % (time.time() - t))

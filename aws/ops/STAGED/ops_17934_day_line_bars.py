#!/usr/bin/env python3
"""ops 17934 (read only): how many five-minute prices of the last day fall in market hours for a few stocks. Counts only, no prices."""
import json
import os
import sys
import time
import urllib.request

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "shared"))
import jh_pass  # noqa: E402

for s in ("CHTR", "CVX", "NVR", "ERIE", "NVDA", "BRK.B"):
    u = "https://justhodl-data-proxy.raafouis.workers.dev/ohlc?ticker=" + s + "&mult=5&span=minute&days=6"
    for k in (1, 2):
        t = time.time()
        try:
            with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0", **jh_pass.headers(u)}), timeout=40) as r:
                d = json.loads(r.read())
            b = d.get("bars") or d.get("results") or d.get("obs") or []
            ts = [x.get("time", x.get("t")) if isinstance(x, dict) else x[0] for x in b]
            ts = [x / 1000 if x > 1e11 else x for x in ts]
            print(s, "bars", len(ts), "keys", sorted(d)[:8], "last", time.strftime("%m-%d %H:%M", time.gmtime(ts[-1])) if ts else None, "of that day", sum(x // 86400 == ts[-1] // 86400 for x in ts),
                  "13:30-21:00 UTC", sum(x // 86400 == ts[-1] // 86400 and 14.5 * 3600 <= x % 86400 < 21 * 3600 for x in ts), "09:30-16:00 as written", sum(x // 86400 == ts[-1] // 86400 and 9.5 * 3600 <= x % 86400 < 16 * 3600 for x in ts), "%.1fs" % (time.time() - t))
        except Exception as e:  # noqa: BLE001
            print(s, type(e).__name__, getattr(e, "code", ""), "%.1fs" % (time.time() - t))

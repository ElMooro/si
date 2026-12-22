#!/usr/bin/env python3
"""ops 14831 - READ-ONLY. What the chart gets today, with the price lookup held, for the symbols that engine kept and for ones
TradingView refused it"""
from pathlib import Path
import json
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402
P = "https://justhodl-data-proxy.raafouis.workers.dev"
H = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131 Safari/537.36 jh-ops", "Origin": "https://justhodl.ai", "Referer": "https://justhodl.ai/"}


def get(u):
    try:
        with urllib.request.urlopen(urllib.request.Request(u, headers=H), timeout=60) as x:
            return x.status, json.loads(x.read())
    except urllib.error.HTTPError as e:
        return e.code, {}
    except Exception as e:  # noqa: BLE001
        return type(e).__name__, {}


def last(j):
    for k in ("obs", "bars", "points", "data"):
        v = j.get(k) if isinstance(j, dict) else None
        if isinstance(v, list) and v:
            return len(v), str(v[0])[:32], str(v[-1])[:60]
    c = (((j or {}).get("chart") or {}).get("result") or [None])[0] if isinstance(j, dict) else None
    if c and c.get("timestamp"):
        t = c["timestamp"]
        return len(t), time.strftime("%Y-%m-%d", time.gmtime(t[0])), time.strftime("%Y-%m-%d", time.gmtime(t[-1]))
    return 0, None, str(j)[:120]


def main():
    with report("ops_14831_price_lookup_routes") as r:
        r.heading("ops 14831 - what the chart gets while the lookup is held")
        for s in ("I:SPX", "I:NDX", "TVC:US10Y", "SSE:000001", "XETR:DAX", "US:^IRX", "US:^MOVE", "US:^TNX", "US:^TYX", "FX:EURUSD", "HKEX:700", "US:BNT", "US:PSKY",
                  "US:MU", "US:CPA", "US:LAWR", "US:DAVI", "US:TDIC", "ECONOMICS:LBUR", "CQ:BTC_DIFFICULTY"):
            c, j = get(P + "/series?id=" + urllib.parse.quote(s, safe=""))
            r.log("/series %s: %s %s | %s" % (s, c, last(j), str(j.get("source") if isinstance(j, dict) else "")[:140]))
        for s in ("^GSPC", "^NDX", "^TNX", "^IRX", "^TYX", "^MOVE", "^GDAXI", "000001.SS", "MU", "CPA", "PSKY", "BNT", "LAWR", "DAVI", "TDIC"):
            c, j = get(P + "/yf-ohlc?symbol=%s&range=max&interval=1d" % urllib.parse.quote(s, safe=""))
            r.log("/yf-ohlc %s: %s %s" % (s, c, last(j)))
    return 0


if __name__ == "__main__":
    sys.exit(main())

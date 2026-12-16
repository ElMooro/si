"""ops 8120 - read-only: long-history inputs for the chart's top, bottom and trend reversal indicators.

Khalid, 2026-12-16 03:52 UTC: "Add all the indicators that would help pick a top, bottom and trend reversal".
The market-wide indicators read the same series chart.html reads through the data proxy: FRED (warehouse /series route and
the proxy's /fred route) for VIX, 3-month VIX, credit spreads; /yf-ohlc for the Cboe volatility indexes and the equal-weight
S&P 500. Each answer is saved raw (no reshaping) so the backtest parses exactly what the chart gets.
Writes aws/ops/reports/8120-turn-inputs.json.gz: {name: {url, status, body}}. Writes nothing public. Exits 1 only if no input
could be read at all.
"""
import gzip
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_8120_turn_indicator_inputs"
PX = "https://justhodl-data-proxy.raafouis.workers.dev"
OUT = ROOT / "aws" / "ops" / "reports" / "8120-turn-inputs.json.gz"
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36"}

FRED = ["VIXCLS", "VXVCLS", "BAMLH0A0HYM2", "BAA10Y", "BAMLC0A0CM", "T10Y3M", "NFCI", "STLFSI4", "SP500"]
YF = ["^VIX", "^VIX3M", "^VXV", "^VIX9D", "^VVIX", "^SKEW", "^SPXEW", "RSP", "^NYA", "^RUT", "HYG", "^GSPC", "SPY"]


def get(u, timeout=90):
    try:
        resp = urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=timeout)
        return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:2000]
    except Exception as e:  # noqa: BLE001
        return 0, str(e).encode()


def main():
    data = {}
    with report(NAME) as r:
        r.heading("Top / bottom / reversal indicator inputs")
        jobs = []
        for s in FRED:
            jobs.append(("series:FRED:" + s, PX + "/series?id=" + urllib.request.quote("FRED:" + s)))
            jobs.append(("fred:" + s, PX + "/fred?series=%s&obs=20000" % s))
        for s in YF:
            q = "&nowarehouse=1" if s.startswith("^") else ""
            jobs.append(("yf:" + s, PX + "/yf-ohlc?symbol=%s&range=max&interval=1d%s" % (urllib.request.quote(s), q)))
        ok = 0
        for name, u in jobs:
            st, body = get(u)
            txt = body.decode("utf-8", "replace")
            data[name] = {"url": u, "status": st, "body": txt}
            if st == 200:
                ok += 1
            r.log("%s: HTTP %s, %d bytes" % (name, st, len(body)))
            time.sleep(0.3)
        OUT.write_bytes(gzip.compress(json.dumps(data, separators=(",", ":")).encode()))
        r.kv(read=ok, asked=len(jobs), bytes=OUT.stat().st_size)
        if not ok:
            r.fail("no input could be read")
            sys.exit(1)
        r.ok("%d of %d inputs read" % (ok, len(jobs)))
    sys.exit(0)


if __name__ == "__main__":
    main()

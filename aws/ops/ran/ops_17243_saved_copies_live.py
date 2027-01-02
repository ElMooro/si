"""ops 17243 - READ-ONLY: with the symbol engine switched off, the data proxy's charts, watchlist rows and economic series, asked the way the pages ask. Public: names and
counts only."""
from pathlib import Path
import json
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402
BASE = "https://justhodl-data-proxy.raafouis.workers.dev"
ASKS = [("chart SPY 1D", "/ohlc?ticker=SPY&span=day&mult=1&days=12000"), ("chart AAPL 1W", "/ohlc?ticker=AAPL&span=week&mult=1&days=12000"),
        ("second chart ^GSPC", "/yf-ohlc?symbol=%5EGSPC&range=max&interval=1d"), ("second chart BTC-USD", "/yf-ohlc?symbol=BTC-USD&range=max&interval=1d"),
        ("second chart EURUSD", "/yf-ohlc?symbol=EURUSD%3DX&range=max&interval=1d"), ("second chart KMT", "/yf-ohlc?symbol=KMT&range=max&interval=1d"),
        ("series unemployment", "/series?id=fred:UNRATE"), ("series 10-year", "/series?id=fred:DGS10"), ("series US10Y", "/series?id=US10Y"),
        ("watchlist rows", "/quote?ids=AMEX:EWN,NYSE:KMT,fred:DGS10,TVC:DXY,AMEX:SPY,NASDAQ:NVDA")]


def ask(path):
    t = time.time()
    try:
        with urllib.request.urlopen(urllib.request.Request(BASE + path, headers={"User-Agent": "justhodl-ops/17243"}), timeout=60) as x:
            return x.status, json.loads(x.read()), time.time() - t
    except urllib.error.HTTPError as e:
        return e.code, {}, time.time() - t


def main():
    bad = 0
    with report("ops_17243_saved_copies_live") as r:
        r.heading("ops 17243 - charts, watchlist and series while the symbol engine is off")
        for name, path in ASKS:
            code, d, s = ask(path)
            if "quotes" in d:
                ok = sum(1 for q in d["quotes"].values() if q.get("last") is not None)
                r.log("%s: %d, %d of %d rows have a price, saved copy %s, %.1f s" % (name, code, ok, len(d["quotes"]), d.get("saved_copy"), s))
                bad += ok < 4
                continue
            rows = d.get("bars") or d.get("obs") or []
            ends = [rows[i].get("time") if isinstance(rows[i], dict) else rows[i][0] for i in (0, -1)] if rows else []
            r.log("%s: %d, %d readings %s, source %s, saved copy %s, %.1f s" % (name, code, len(rows), ends, d.get("source"), d.get("saved_copy"), s))
            bad += not rows
        (r.ok if not bad else r.warn)("%d of %d asks came back empty" % (bad, len(ASKS)))


if __name__ == "__main__":
    raise SystemExit(main())

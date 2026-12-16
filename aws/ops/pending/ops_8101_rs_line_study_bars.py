"""ops 8101 - read-only: daily bars for the RS Line study (Khalid, 2026-12-16 03:51 UTC: "Check rsline and do deep research and see if you
can improve it even further ... it should pick every market top ... create it real ... call it RS Line").

Pulls the same daily bars chart.html draws (data proxy /yf-ohlc: the warehouse first for stocks and ETFs, Yahoo itself for ^indexes,
exactly as jh-chart-engine.js klines() asks) for the S&P 500, the broad and style indexes, the sector funds and the leaders, from 1990.
If the proxy answers an error, Yahoo's own chart route (the proxy's upstream) is asked directly and the source says so.
Writes aws/ops/reports/8101-rs-line-bars.json.gz: {symbol: {src, first, last, n, d: [[yyyy-mm-dd, close, high, low], ...]}}.
Read-only; exits 1 only if the S&P 500 itself cannot be read.
"""
import gzip
import json
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_8101_rs_line_study_bars"
PX = "https://justhodl-data-proxy.raafouis.workers.dev"
OUT = ROOT / "aws" / "ops" / "reports" / "8101-rs-line-bars.json.gz"
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36"}

INDEXES = ["^GSPC", "^NDX", "^IXIC", "^DJI", "^RUT", "^NYA", "^DJT", "^DJU", "^MID", "^SP600", "^SPXEW", "^SP500EW",
           "^SOX", "^XAU", "^BKX", "^VIX", "^W5000",
           "^SP500-45", "^SP500-40", "^SP500-25", "^SP500-30", "^SP500-55", "^SP500-20", "^SP500-35", "^SP500-10", "^SP500-15", "^SP500-50"]
FUNDS = ["SPY", "RSP", "QQQ", "IWM", "MDY", "DIA", "XLB", "XLE", "XLF", "XLI", "XLK", "XLP", "XLU", "XLV", "XLY", "XLC", "XLRE",
         "SMH", "IYT", "KRE", "XHB", "HYG", "LQD", "TLT", "IEF", "GLD", "SPHB", "SPLV", "MTUM"]
LEADERS = ["AAPL", "MSFT", "NVDA", "AMZN", "GOOGL", "META", "AVGO", "TSLA", "BRK-B", "JPM", "LLY", "V", "XOM", "WMT", "UNH", "MA",
           "PG", "JNJ", "HD", "COST", "ORCL", "NFLX", "CRM", "AMD", "ADBE", "CSCO", "INTC", "QCOM", "TXN", "MU", "IBM", "KO", "PEP",
           "MRK", "PFE", "ABT", "AMGN", "GE", "CAT", "BA", "C", "BAC", "WFC", "GS", "AIG", "CVX", "DIS", "MCD", "NKE", "SBUX",
           "EMC", "HPQ", "DELL", "EBAY", "BKNG", "ISRG", "AMAT", "LRCX", "KLAC", "GILD", "CMCSA", "T", "VZ"]


def get(u, timeout=60):
    try:
        resp = urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=timeout)
        return resp.status, resp.read(), dict(resp.headers)
    except urllib.error.HTTPError as e:
        return e.code, e.read(), {}
    except Exception as e:  # noqa: BLE001
        return 0, str(e).encode(), {}


def day(ts):
    # trading day of a bar stamp: Yahoo stamps the session open (13:30/14:30 UTC), the warehouse 00:00, 02:00 or 20:00 UTC of the
    # session date, so the UTC calendar date is the session date for every source
    return datetime.fromtimestamp(int(ts), tz=timezone.utc).strftime("%Y-%m-%d")


def from_proxy(sym):
    q = "&nowarehouse=1" if sym.startswith("^") else ""
    st, body, hdr = get(PX + "/yf-ohlc?symbol=%s&range=max&interval=1d%s" % (urllib.request.quote(sym), q))
    if st != 200:
        return None, "proxy %s" % st
    try:
        js = json.loads(body)
    except Exception:  # noqa: BLE001
        return None, "proxy bad json"
    bars = js.get("bars") or []
    out = []
    for b in bars:
        c = b.get("close")
        if c is None or b.get("time") is None:
            continue
        out.append([day(b["time"]), c, b.get("high") or c, b.get("low") or c])
    return out, "proxy:" + str(js.get("source") or js.get("warehouse_key") or hdr.get("X-Source") or "?")


def from_yahoo(sym):
    u = "https://query1.finance.yahoo.com/v8/finance/chart/%s?interval=1d&period1=0&period2=%d" % (urllib.request.quote(sym), int(time.time()))
    st, body, _ = get(u)
    if st != 200:
        return None, "yahoo %s" % st
    try:
        res = json.loads(body)["chart"]["result"][0]
        ts = res["timestamp"]
        qd = res["indicators"]["quote"][0]
    except Exception:  # noqa: BLE001
        return None, "yahoo no result"
    out = []
    for i, t in enumerate(ts):
        c = qd["close"][i]
        if c is None:
            continue
        h = qd["high"][i] if qd["high"][i] is not None else c
        lo = qd["low"][i] if qd["low"][i] is not None else c
        out.append([day(t), c, h, lo])
    return out, "yahoo-direct"


def clean(rows):
    seen = {}
    for r in rows:
        if r[0] < "1990-01-01" or not (r[1] and r[1] > 0):
            continue
        seen[r[0]] = [r[0], float("%.6g" % r[1]), float("%.6g" % r[2]), float("%.6g" % r[3])]
    return [seen[k] for k in sorted(seen)]


def main():
    data = {}
    with report(NAME) as r:
        r.heading("RS Line study - daily bars")
        for sym in INDEXES + FUNDS + LEADERS:
            rows, src = from_proxy(sym)
            if not rows or len(rows) < 250:
                why = src
                rows, src = from_yahoo(sym)
                src = src + " (proxy: %s)" % why
            rows = clean(rows or [])
            if len(rows) < 250:
                r.log("%s: no usable history (%s)" % (sym, src))
                continue
            data[sym] = {"src": src, "first": rows[0][0], "last": rows[-1][0], "n": len(rows), "d": rows}
            r.log("%s: %d bars %s..%s via %s" % (sym, len(rows), rows[0][0], rows[-1][0], src))
            time.sleep(0.25)
        OUT.write_bytes(gzip.compress(json.dumps(data, separators=(",", ":")).encode()))
        r.kv(symbols=len(data), bytes=OUT.stat().st_size)
        if "^GSPC" not in data:
            r.fail("S&P 500 history not read")
            sys.exit(1)
        r.ok("bars written for %d symbols" % len(data))
    sys.exit(0)


if __name__ == "__main__":
    main()

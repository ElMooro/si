"""ops 10789 - read-only: Windows build 478 failed on Jan 1 because stock prices from the data proxy's /quotes did not come
(price alerts for MSFT and NVDA, top gainers and losers), while coin prices did. Reads /quotes and /yf-ohlc for a few
tickers and prints status, time and the price fields only. Changes nothing.
"""
import json
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402
import jh_pass  # noqa: E402

PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"


def get(url):
    t = time.time()
    try:
        r = urllib.request.Request(url, headers={"User-Agent": "justhodl-ops", **jh_pass.headers(url)})
        with urllib.request.urlopen(r, timeout=40) as x:
            return x.status, round(time.time() - t, 2), x.read()
    except urllib.error.HTTPError as e:
        return e.code, round(time.time() - t, 2), e.read()[:300]
    except Exception as e:  # noqa: BLE001
        return type(e).__name__, round(time.time() - t, 2), b""


with report("ops_10789_quotes_read") as r:
    for q in ["MSFT", "MSFT,NVDA,SPY,AAPL", "SPY"]:
        s, t, b = get(f"{PROXY}/quotes?tickers={q}")
        try:
            d = json.loads(b)
        except Exception:  # noqa: BLE001
            d = None
        shape = list(d.keys())[:12] if isinstance(d, dict) else (type(d).__name__ + f" len {len(d)}" if isinstance(d, list) else None)
        r.kv(what=f"/quotes {q}", status=s, secs=t, bytes=len(b), shape=shape)
        r.log("body head: " + b[:700].decode("utf-8", "replace").replace("\n", " "))
    for sym in ["MSFT", "BTC-USD"]:
        s, t, b = get(f"{PROXY}/yf-ohlc?symbol={sym}&range=5d&interval=1d&nowarehouse=1")
        r.kv(what=f"/yf-ohlc {sym}", status=s, secs=t, bytes=len(b))
        r.log("body head: " + b[:300].decode("utf-8", "replace").replace("\n", " "))

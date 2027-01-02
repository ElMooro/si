"""ops 8016 - read-only probe: chart.html got 502 from the data proxy on /ohlc and /yf-ohlc (ops 8015, 23:45 UTC).

Asks the proxy for a few bars and records status, headers and the first 600 characters of each answer, plus
Yahoo's and the warehouse's own answers, so the cause can be named. Read-only; exits 1 only if the probe cannot run.
"""
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

PX = "https://justhodl-data-proxy.raafouis.workers.dev"
NAME = "ops_8016_data_proxy_502_probe"
URLS = [
    PX + "/ohlc?ticker=SPY&span=day&mult=1&days=12000",
    PX + "/ohlc?ticker=SPY&span=day&mult=1&days=180",
    PX + "/yf-ohlc?symbol=SPY&range=max&interval=1d",
    PX + "/yf-ohlc?symbol=SPY&range=1y&interval=1d",
    PX + "/quotes?tickers=SPY",
    PX + "/health",
    "https://query1.finance.yahoo.com/v8/finance/chart/SPY?range=5d&interval=1d",
]


def fetch(u):
    t0 = time.time()
    try:
        req = urllib.request.Request(u + ("&" if "?" in u else "?") + "nocache=%d" % (t0 * 1000),
                                     headers={"User-Agent": "Mozilla/5.0", "Origin": "https://justhodl.ai"})
        resp = urllib.request.urlopen(req, timeout=60)
        body = resp.read()
        return {"status": resp.status, "ms": int((time.time() - t0) * 1000), "len": len(body),
                "hdr": {k: v for k, v in resp.headers.items() if k.lower() in ("content-type", "cf-ray", "server", "x-source", "x-cache", "cf-cache-status")},
                "body": body[:600].decode("utf-8", "replace")}
    except urllib.error.HTTPError as e:
        body = e.read()
        return {"status": e.code, "ms": int((time.time() - t0) * 1000), "len": len(body),
                "hdr": {k: v for k, v in e.headers.items() if k.lower() in ("content-type", "cf-ray", "server", "x-source")},
                "body": body[:600].decode("utf-8", "replace")}
    except Exception as e:  # noqa: BLE001
        return {"error": "%s: %s" % (type(e).__name__, str(e)[:200])}


def main():
    with report(NAME) as r:
        r.heading("Data proxy 502 probe")
        res = {}
        for u in URLS:
            res[u] = fetch(u)
            r.log("%s -> %s" % (u, json.dumps(res[u])[:1200]))
        r.kv(statuses={u.replace(PX, ""): v.get("status", v.get("error")) for u, v in res.items()})
        if not res:
            r.fail("probe did not run")
            sys.exit(1)
        r.ok("probe recorded")


if __name__ == "__main__":
    main()

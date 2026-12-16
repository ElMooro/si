"""ops 8094 - read-only probe: how far back FMP's intraday bars go, and what the chart asks for a coin and EURUSD.

Khalid, 2026-12-16 04:53 UTC: "4h time frame doesnt show full history it stops at 27 oct 26 ...". ops 8093 showed every
stock interval finer than a day starting late Sep 2026 (Massive counts its 50,000-bar limit in minutes), BTCUSD's intraday
views and every EURUSD view never loading. This asks FMP (the paid plan already in the system) for old windows of each
intraday interval, the data proxy for a coin's and EURUSD's intraday bars under each spelling, and the chart for what it
resolves those symbols to. Read-only; no key is printed.
"""
import importlib.util
import json
import sys
import time
import urllib.request
from pathlib import Path

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_spec = importlib.util.spec_from_file_location("p8093", str(ROOT / "aws/ops/STAGED/ops_8093_timeframe_history_probe.py"))
p8093 = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(p8093)
p8040 = p8093.p8040

NAME = "ops_8094_intraday_depth_probe"
PROXY = p8093.PROXY
BASE = p8093.BASE


def fmp_key():
    ssm = boto3.client("ssm", region_name="us-east-1")
    return ssm.get_parameter(Name="/justhodl/fmp/api-key", WithDecryption=True)["Parameter"]["Value"].strip()


def span(rows):
    if not isinstance(rows, list) or not rows:
        return "none" if isinstance(rows, list) else ("not a list: " + json.dumps(rows)[:160])
    ds = sorted(str(r.get("date")) for r in rows if isinstance(r, dict))
    return "%d rows %s -> %s" % (len(ds), ds[0], ds[-1])


with report(NAME) as r:
    r.section("1. FMP intraday windows for SPY (how far back each interval goes)")
    key = fmp_key()
    windows = [("4hour", "2019-01-02", "2019-03-01"), ("4hour", "2022-01-03", "2022-03-01"), ("4hour", "2024-06-03", "2024-08-01"),
               ("1hour", "2019-01-02", "2019-02-01"), ("1hour", "2022-01-03", "2022-02-01"), ("1hour", "2024-06-03", "2024-07-01"),
               ("30min", "2022-01-03", "2022-01-20"), ("30min", "2025-06-02", "2025-06-20"),
               ("15min", "2022-01-03", "2022-01-14"), ("15min", "2025-06-02", "2025-06-13"),
               ("5min", "2024-01-02", "2024-01-08"), ("5min", "2026-06-01", "2026-06-05"),
               ("1min", "2025-01-02", "2025-01-03"), ("1min", "2026-10-01", "2026-10-02")]
    for sym in ("SPY", "NVDA"):
        for iv, a, b in windows:
            st, raw = p8093.fetch("https://financialmodelingprep.com/stable/historical-chart/%s?symbol=%s&from=%s&to=%s&apikey=%s" % (iv, sym, a, b, key))
            try:
                rows = json.loads(raw)
            except Exception:  # noqa: BLE001
                rows = raw[:100].decode("utf-8", "replace")
            r.log("%s %s %s..%s -> %s %s" % (sym, iv, a, b, st, span(rows)))
    st, raw = p8093.fetch("https://financialmodelingprep.com/stable/historical-chart/1hour?symbol=SPY&from=2026-08-01&to=2026-12-16&apikey=%s" % key)
    r.log("SPY 1hour 2026-08-01..2026-12-16 one request -> %s %s" % (st, span(json.loads(raw) if st == 200 else [])))
    for sym in ("BTCUSD", "EURUSD"):
        st, raw = p8093.fetch("https://financialmodelingprep.com/stable/historical-chart/1hour?symbol=%s&from=2024-01-02&to=2024-02-01&apikey=%s" % (sym, key))
        r.log("FMP %s 1hour 2024-01 -> %s %s" % (sym, st, span(json.loads(raw) if st == 200 else [])))

    r.section("2. data proxy: a coin and EURUSD under each spelling")
    for q in ["/ohlc?ticker=BTC-USD&span=hour&mult=4&days=1500", "/ohlc?ticker=BTC-USD&span=hour&mult=1&days=730",
              "/ohlc?ticker=BTC-USD&span=minute&mult=15&days=90", "/ohlc?ticker=BTCUSD&span=hour&mult=4&days=1500",
              "/ohlc?ticker=EURUSD&span=hour&mult=1&days=730", "/yf-ohlc?symbol=EURUSD=X&range=max&interval=1d",
              "/yf-ohlc?symbol=EURUSD=X&range=max&interval=1d&nowarehouse=1", "/series?id=FX:EURUSD", "/series?id=OANDA:EURUSD"]:
        st, raw = p8093.fetch(PROXY + q)
        r.log("%s -> %s %s" % (q, st, p8093.bars_summary(raw) if st == 200 else raw[:160]))

    r.section("3. what the chart resolves BTCUSD and EURUSD to")
    sp = p8040.ensure_playwright(r.log)
    with sp() as p:
        browser = p8040.launch(p, r.log)
        page = browser.new_page(viewport={"width": 1500, "height": 900})
        for sym in ("BTCUSD", "EURUSD", "FX:EURUSD"):
            asked = []
            page.on("request", lambda req, a=asked: a.append(req.url) if ("workers.dev" in req.url or "/api/" in req.url) else None)
            page.goto("%s/chart.html?s=%s&nocache=%d" % (BASE, sym, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            page.wait_for_timeout(15000)
            st = p8040.safe_eval(page, p8093.READ_JS, None)
            r.log("%s daily: %s" % (sym, json.dumps(st)[:400]))
            try:
                page.evaluate("() => window.jhSetTf && window.jhSetTf('4h')")
            except Exception:  # noqa: BLE001
                pass
            page.wait_for_timeout(15000)
            st = p8040.safe_eval(page, p8093.READ_JS, None)
            r.log("%s 4h: %s" % (sym, json.dumps(st)[:400]))
            for u in asked[-40:]:
                r.log("  asked " + u.split("apikey")[0][:200])
        browser.close()
    r.ok("probe done")

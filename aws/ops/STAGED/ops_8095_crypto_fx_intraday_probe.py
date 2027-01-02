"""ops 8095 - read-only probe: FMP's intraday bars for a coin and a currency pair, set beside Coinbase's.

Khalid, 2026-12-16 04:53 UTC: "4h time frame doesnt show full history it stops at 27 oct 26". ops 8094 showed the data proxy's
bitcoin 4h and 1h views start 2026-10-27: Coinbase hands 300 candles a request and the proxy asks at most 4 pages. This asks FMP
(paid plan already in the system) for BTCUSD and EURUSD 1hour/4hour windows of 30, 60 and 120 days, and Coinbase's 1h candles
for the same hours, so the clock FMP stamps crypto bars in, how many rows one request carries and whether the closes agree are
known before older coin bars are joined on. Read-only; no key is printed.
"""
import importlib.util
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402


NAME = "ops_8095_crypto_fx_intraday_probe"


def load_8093():
    s = importlib.util.spec_from_file_location("p8093", str(ROOT / "aws/ops/STAGED/ops_8093_timeframe_history_probe.py"))
    m = importlib.util.module_from_spec(s)
    s.loader.exec_module(m)
    return m


def fmp_key():
    import boto3
    ssm = boto3.client("ssm", region_name="us-east-1")
    return ssm.get_parameter(Name="/justhodl/fmp/api-key", WithDecryption=True)["Parameter"]["Value"].strip()


with report(NAME) as r:
    p = load_8093()
    key = fmp_key()
    r.section("1. FMP windows (rows per request, first and last stamps)")
    for sym in ("BTCUSD", "EURUSD", "ETHUSD"):
        for iv, a, b in (("1hour", "2025-03-01", "2025-03-31"), ("1hour", "2025-03-01", "2025-04-30"), ("1hour", "2025-01-01", "2025-04-30"),
                         ("4hour", "2025-01-01", "2025-04-30"), ("4hour", "2024-01-01", "2024-08-31"), ("4hour", "2020-01-01", "2020-04-30"),
                         ("15min", "2025-03-01", "2025-03-10"), ("15min", "2025-03-01", "2025-03-31"), ("5min", "2025-03-01", "2025-03-05"),
                         ("1min", "2025-03-03", "2025-03-04")):
            st, raw = p.fetch("https://financialmodelingprep.com/stable/historical-chart/%s?symbol=%s&from=%s&to=%s&apikey=%s" % (iv, sym, a, b, key))
            try:
                rows = json.loads(raw)
            except Exception:  # noqa: BLE001
                rows = None
            if isinstance(rows, list) and rows:
                ds = sorted(rows, key=lambda x: str(x.get("date")))
                r.log("%s %s %s..%s -> %s %d rows %s -> %s; first %s" % (sym, iv, a, b, st, len(rows), ds[0].get("date"), ds[-1].get("date"),
                                                                       json.dumps({k: ds[0].get(k) for k in ("date", "open", "close")})))
            else:
                r.log("%s %s %s..%s -> %s %s" % (sym, iv, a, b, st, (raw or b"")[:120]))
    r.section("2. same hours from Coinbase (UTC) and FMP side by side")
    st, raw = p.fetch("https://api.exchange.coinbase.com/products/BTC-USD/candles?granularity=3600&start=2025-03-03T00:00:00Z&end=2025-03-03T12:00:00Z")
    try:
        cb = sorted(json.loads(raw))
        for c in cb[:12]:
            import datetime
            r.log("coinbase %s UTC close %s" % (datetime.datetime.utcfromtimestamp(c[0]).strftime("%Y-%m-%d %H:%M"), c[4]))
    except Exception as e:  # noqa: BLE001
        r.log("coinbase %s %s %s" % (st, e, (raw or b"")[:120]))
    st, raw = p.fetch("https://financialmodelingprep.com/stable/historical-chart/1hour?symbol=BTCUSD&from=2025-03-02&to=2025-03-03&apikey=%s" % key)
    try:
        rows = sorted(json.loads(raw), key=lambda x: str(x.get("date")))
        for x in rows:
            if str(x.get("date")).startswith("2025-03-02 1") or str(x.get("date")).startswith("2025-03-02 2") or str(x.get("date")).startswith("2025-03-03 0") or str(x.get("date")).startswith("2025-03-03 1"):
                r.log("fmp %s close %s" % (x.get("date"), x.get("close")))
    except Exception as e:  # noqa: BLE001
        r.log("fmp %s %s" % (st, e))
    r.section("3. proxy routes for EURUSD intraday spellings")
    for path in ("/ohlc?ticker=C:EURUSD&span=hour&mult=1&days=30", "/ohlc?ticker=EURUSD=X&span=hour&mult=1&days=30",
                 "/yf-ohlc?symbol=EURUSD=X&range=1mo&interval=60m", "/ohlc?ticker=EURUSD=X&span=day&mult=1&days=12000"):
        st, raw = p.fetch(p.PROXY + path)
        r.log("%s -> %s %s" % (path, st, p.bars_summary(raw)))

"""ops 8106 - read-only live proof: Bitcoin's 12h reaches years back after commit f52a30b1 (overlap of 16 six-hour candles).

Asks the data proxy for BTC-USD and ETH-USD 12h until the answer carries FMP's older hours (up to 15 minutes, while the Worker
deploys), then loads BTCUSD 12h on the main chart. Read-only.
"""
import importlib.util
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8098", str(ROOT / "aws/ops/STAGED/ops_8098_timeframe_speed_proof.py"))
NAME = "ops_8106_bitcoin_twelve_hour_proof"

with report(NAME) as r:
    src = Path(_s.origin).read_text().split("\nwith report(NAME)")[0]
    g = {"__file__": _s.origin}
    exec(compile(src, _s.origin, "exec"), g)
    p, p8040, load_tf, open_chart = g["p"], g["p8040"], g["load_tf"], g["open_chart"]
    r.section("1. data proxy 12h for coins")
    for i in range(30):
        st, raw = p.fetch(p.PROXY + "/ohlc?ticker=BTC-USD&span=hour&mult=12&days=2000&n=%d" % i)
        text = raw.decode("utf-8", "replace") if isinstance(raw, bytes) else raw
        if st == 200 and "fmp historical-chart" in text:
            r.log("BTC-USD 12h after %d asks: %s" % (i + 1, p.bars_summary(raw)))
            break
        time.sleep(30)
    else:
        r.log("BTC-USD 12h never carried FMP's hours: %s" % (p.bars_summary(raw) if st == 200 else text[:200]))
    st, raw = p.fetch(p.PROXY + "/ohlc?ticker=ETH-USD&span=hour&mult=12&days=2000")
    r.log("ETH-USD 12h: %s" % (p.bars_summary(raw) if st == 200 else str(raw)[:200]))
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        page = br.new_context(viewport={"width": 1440, "height": 900}).new_page()
        r.section("2. main chart, Bitcoin 12h and 4h")
        r.log("BTCUSD opened: %s" % open_chart(page, "BTCUSD"))
        for tf in ("12h", "4h"):
            r.log(json.dumps(dict(sym="BTCUSD", **load_tf(page, tf))))
        br.close()
    r.ok("proof done")

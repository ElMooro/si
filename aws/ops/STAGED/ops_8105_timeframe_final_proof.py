"""ops 8105 - read-only live proof after the 12h fix (commit a711247a, chart.html &cin=20261216b).

Waits for the site to serve the new engine address, then on the main chart: every interval on SPY, 1h then 12h on TSLA and SPY
(the step that stayed on 1h in ops 8098), 4h and 12h on Bitcoin and EURUSD, and 12h at phone width. Read-only.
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
q = importlib.util.module_from_spec(_s)
NAME = "ops_8105_timeframe_final_proof"
MARK = "cin=20261216b"
ALL = ["1m", "3m", "5m", "15m", "30m", "45m", "1h", "2h", "4h", "12h", "1d", "1w", "1M", "3M"]

with report(NAME) as r:
    # load the helpers without running 8098's own proof: take its functions from its source
    src = Path(_s.origin).read_text().split("\nwith report(NAME)")[0]
    g = {"__file__": _s.origin}
    exec(compile(src, _s.origin, "exec"), g)
    p, p8040, load_tf, open_chart = g["p"], g["p8040"], g["load_tf"], g["open_chart"]
    r.section("1. wait for the new engine address on the live chart page")
    for i in range(40):
        st, html = p.fetch("%s/chart.html?nocache=%d" % (p.BASE, time.time() * 1000))
        if st == 200 and MARK in (html.decode("utf-8", "replace") if isinstance(html, bytes) else html):
            r.log("chart.html carries %s after %d checks" % (MARK, i + 1))
            break
        time.sleep(30)
    else:
        r.fail("chart.html never carried %s" % MARK)
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        page = br.new_context(viewport={"width": 1440, "height": 900}).new_page()
        r.section("2. SPY, every interval")
        r.log("SPY opened: %s" % open_chart(page, "SPY"))
        bad = []
        for tf in ALL:
            res = load_tf(page, tf)
            r.log(json.dumps(dict(sym="SPY", **res)))
            if res["shown"] != tf:
                bad.append(tf)
        r.section("3. 1h then 12h, then 4h (12h stayed on 1h in ops 8098)")
        for sym in ("TSLA", "SPY", "BTCUSD", "EURUSD", "NVDA"):
            r.log("%s opened: %s" % (sym, open_chart(page, sym)))
            for tf in ("1h", "12h", "4h"):
                res = load_tf(page, tf)
                r.log(json.dumps(dict(sym=sym, **res)))
                if res["shown"] != tf:
                    bad.append("%s %s" % (sym, tf))
        r.section("4. phone width: QQQ 12h and 4h")
        ph = br.new_context(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True).new_page()
        r.log("QQQ opened: %s" % open_chart(ph, "QQQ"))
        for tf in ("1h", "12h", "4h"):
            res = load_tf(ph, tf)
            r.log(json.dumps(dict(sym="QQQ phone", **res)))
            if res["shown"] != tf:
                bad.append("QQQ phone %s" % tf)
        br.close()
    r.log("not shown: %s" % (bad or "none"))
    r.ok("proof done")

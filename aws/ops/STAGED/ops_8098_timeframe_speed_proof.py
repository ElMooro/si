"""ops 8098 - read-only live proof: a cold 4h view loads within the chart's wait, and the interval menu on a desktop.

After ops 8097 (2026-12-16): SPY 4h on the main chart sometimes took longer than 45 s on a cold cache (sixteen FMP pages asked
one after another); the data proxy now asks them side by side and keeps past windows a day. This times the proxy's 4h/1h/12h
answers for a few symbols, loads 4h on the main chart on a desktop and a phone, and on the desktop opens the Interval menu the
way a person does: point at the top of the page so the bar slides down, then click the arrow. Read-only.
"""
import importlib.util
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8093", str(ROOT / "aws/ops/STAGED/ops_8093_timeframe_history_probe.py"))
p = importlib.util.module_from_spec(_s)
_s.loader.exec_module(p)
p8040 = p.p8040
NAME = "ops_8098_timeframe_speed_proof"
BAR_JS = "() => [...document.querySelectorAll('#tfbar [data-tf]')].map(b => b.getAttribute('data-tf'))"
POS_JS = "() => { const b = document.getElementById('btn-tfmore'); if (!b) return null; const r = b.getBoundingClientRect(); return [Math.round(r.left), Math.round(r.top)]; }"


def load_tf(page, tf, wait=90):
    t0 = time.time()
    p8040.safe_eval(page, "(t) => { window.jhSetTf(t); return true; }", tf)
    res, prev, stable = None, None, 0
    for _ in range(wait):
        page.wait_for_timeout(1000)
        res = p8040.safe_eval(page, p.READ_JS, tf)
        if isinstance(res, dict) and res.get("ev") and res["ev"].get("tf") == tf:
            key = (res["n"], res["first"], res["last"])
            stable = stable + 1 if key == prev else 0
            prev = key
            if stable >= 1:
                break
    res = res if isinstance(res, dict) else {}
    return {"tf": tf, "shown": (res.get("ev") or {}).get("tf"), "n": res.get("n"), "first": res.get("first"), "last": res.get("last"),
            "seconds": round(time.time() - t0, 1), "src": ((res.get("ev") or {}).get("src") or "")[:100]}


def open_chart(page, sym):
    page.goto("%s/chart.html?s=%s&nocache=%d" % (p.BASE, sym, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
    for _ in range(60):
        if p8040.safe_eval(page, "() => !!(window.jhSetTf && (window.lastBars||[]).length)") is True:
            return True
        page.wait_for_timeout(1000)
    return False


with report(NAME) as r:
    r.section("1. data proxy: time to answer (first ask, then again)")
    for path in ["/ohlc?ticker=AAPL&span=hour&mult=4&days=1500", "/ohlc?ticker=AAPL&span=hour&mult=4&days=1500", "/ohlc?ticker=MSFT&span=hour&mult=1&days=730",
                 "/ohlc?ticker=QQQ&span=hour&mult=12&days=2000", "/ohlc?ticker=BTC-USD&span=hour&mult=12&days=2000", "/ohlc?ticker=ETH-USD&span=hour&mult=4&days=1500",
                 "/ohlc?ticker=GBPJPY&span=hour&mult=4&days=1500"]:
        t0 = time.time()
        st, raw = p.fetch(p.PROXY + path)
        r.log("%s -> %s in %.1f s: %s" % (path, st, time.time() - t0, p.bars_summary(raw) if st == 200 else raw[:160]))

    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        page = br.new_context(viewport={"width": 1440, "height": 900}).new_page()
        r.section("2. main chart, desktop: a cold 4h, 1h and 12h")
        for sym in ("TSLA", "SPY"):
            r.log("%s opened: %s" % (sym, open_chart(page, sym)))
            for tf in ("4h", "1h", "12h"):
                r.log(json.dumps(dict(sym=sym, **load_tf(page, tf))))
        r.section("3. the Interval menu on a desktop, the way a person opens it")
        load_tf(page, "1d")
        r.log("arrow before pointing at the top: %s" % p8040.safe_eval(page, POS_JS))
        page.mouse.move(700, 2)
        page.wait_for_timeout(900)
        r.log("arrow after pointing at the top: %s" % p8040.safe_eval(page, POS_JS))
        try:
            page.click("#btn-tfmore", timeout=8000)
            page.wait_for_timeout(500)
            r.log("real click opened the menu: %s stars" % p8040.safe_eval(page, "() => document.querySelectorAll('#menu [data-tfstar]').length"))
            page.click("#menu [data-tfstar='12h']", timeout=8000)
            page.wait_for_timeout(500)
            r.log("after a real click on 12h's star: bar %s" % p8040.safe_eval(page, BAR_JS))
        except Exception as e:  # noqa: BLE001
            r.log("real click: %s" % str(e).split("\n")[0][:200])
        r.section("4. phone width: a 4h view")
        ph = br.new_context(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True).new_page()
        r.log("QQQ opened: %s" % open_chart(ph, "QQQ"))
        r.log(json.dumps(dict(sym="QQQ", **load_tf(ph, "4h"))))
        br.close()
    r.ok("proof done")

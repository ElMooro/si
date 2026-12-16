"""ops 8097 - read-only live proof, second pass (after the ops 8096 gaps were fixed): every chart time frame reaches back, and favourite time frames stay on the bar.

Khalid, 2026-12-16 04:53 UTC: "4h time frame doesnt show full history it stops at 27 oct 26. 3m, m, w , D time frames work good but
i dont think all the other ones work also i should favorite time frame which should stay visible at the bar and the ones i don't
favorite shouldnt". Fixes: data proxy ab47f0b9 / 6ab740e6 (older FMP bars before Massive's and Coinbase's cut, FMP when Massive is
busy or empty) and chart 8c3083da (stars in the Interval menu, currency pairs). This reads the proxy, then the live chart on a
desktop and a phone-sized window. The star clicks change only this headless browser's own storage. Read-only otherwise.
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
NAME = "ops_8097_timeframe_live_proof_2"
ALL = ["1m", "3m", "5m", "15m", "30m", "45m", "1h", "2h", "4h", "12h", "1d", "2d", "3d", "5d", "1w", "2w", "1M", "3M"]
SHORT = ["1m", "5m", "15m", "1h", "4h", "12h", "1d", "1w"]
BAR_JS = "() => [...document.querySelectorAll('#tfbar [data-tf]')].map(b => b.getAttribute('data-tf'))"


def load_tf(page, tf):
    p8040.safe_eval(page, "(t) => { window.jhSetTf(t); return true; }", tf)
    res, prev, stable = None, None, 0
    for _ in range(45):
        page.wait_for_timeout(1000)
        res = p8040.safe_eval(page, p.READ_JS, tf)
        if isinstance(res, dict) and res.get("ev") and res["ev"].get("tf") == tf:
            key = (res["n"], res["first"], res["last"])
            stable = stable + 1 if key == prev else 0
            prev = key
            if stable >= 2:
                break
    return res if isinstance(res, dict) else {}


def open_chart(page, sym):
    page.goto("%s/chart.html?s=%s&nocache=%d" % (p.BASE, sym, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
    for _ in range(60):
        if p8040.safe_eval(page, "() => !!(window.jhSetTf && (window.lastBars||[]).length)") is True:
            return True
        page.wait_for_timeout(1000)
    return False


CLICK_JS = "(sel) => { const b = document.querySelector(sel); if (!b) return 'missing'; b.click(); return 'clicked'; }"
DIAG_JS = """() => { const b = document.getElementById('btn-tfmore'), bar = document.getElementById('tfbar'); if (!b) return null;
  const r = b.getBoundingClientRect(), br = bar.getBoundingClientRect(), x = r.left + r.width / 2, y = r.top + r.height / 2, top = document.elementFromPoint(x, y);
  return {btn: [Math.round(r.left), Math.round(r.top), Math.round(r.width), Math.round(r.height)], bar: [Math.round(br.top), Math.round(br.height), bar.scrollHeight, bar.clientHeight, bar.scrollTop],
          on_top: top ? (top.id || top.tagName) + '.' + String(top.className || '').slice(0, 40) : null, hit: top === b || b.contains(top), display: getComputedStyle(b).display, visibility: getComputedStyle(b).visibility}; }"""


def click(page, r, sel):
    try:
        page.click(sel, timeout=6000)
        return "real click"
    except Exception as e:  # noqa: BLE001
        r.log("real click on %s refused (%s); clicking it from the page" % (sel, str(e).split("\n")[0][:90]))
        return p8040.safe_eval(page, CLICK_JS, sel)


def fav_check(page, r):
    open_chart(page, "SPY")
    load_tf(page, "1d")
    r.log("bar before: %s" % p8040.safe_eval(page, BAR_JS))
    r.log("the button: %s" % json.dumps(p8040.safe_eval(page, DIAG_JS)))
    click(page, r, "#btn-tfmore")
    page.wait_for_timeout(600)
    r.log("menu rows: %s stars, filled %s" % (p8040.safe_eval(page, "() => document.querySelectorAll('#menu [data-tfstar]').length"),
                                              p8040.safe_eval(page, "() => [...document.querySelectorAll('#menu [data-tfstar]')].filter(b => b.textContent.trim() === '★').map(b => b.dataset.tfstar)")))
    click(page, r, "#menu [data-tfstar='4h']")
    page.wait_for_timeout(600)
    r.log("after starring 4h: bar %s, stored %s" % (p8040.safe_eval(page, BAR_JS), p8040.safe_eval(page, "() => localStorage.getItem('jh-chart-tf-favs')")))
    click(page, r, "#menu [data-tfstar='5m']")
    page.wait_for_timeout(600)
    r.log("after unstarring 5m: bar %s" % p8040.safe_eval(page, BAR_JS))
    open_chart(page, "SPY")
    page.wait_for_timeout(1500)
    r.log("after reload: bar %s" % p8040.safe_eval(page, BAR_JS))
    click(page, r, "#btn-tfmore")
    page.wait_for_timeout(600)
    click(page, r, "#menu [data-tfm='2h']")
    page.wait_for_timeout(3000)
    r.log("picked 2h from the menu (not starred): bar %s, interval %s" % (p8040.safe_eval(page, BAR_JS), (p8040.safe_eval(page, p.READ_JS, "2h") or {}).get("ev")))


with report(NAME) as r:
    r.section("1. data proxy: how far back each interval goes now")
    for path in ["/ohlc?ticker=NVDA&span=hour&mult=4&days=1500",
                 "/ohlc?ticker=BTC-USD&span=hour&mult=4&days=1500", "/ohlc?ticker=BTCUSDT&span=hour&mult=4&days=1500", "/ohlc?ticker=BTC-USD&span=hour&mult=1&days=730",
                 "/ohlc?ticker=BTC-USD&span=minute&mult=15&days=90", "/ohlc?ticker=EURUSD&span=hour&mult=1&days=730", "/ohlc?ticker=EURUSD&span=hour&mult=4&days=1500"]:
        st, raw = p.fetch(p.PROXY + path)
        r.log("%s -> %s %s" % (path, st, p.bars_summary(raw) if st == 200 else raw[:160]))

    r.section("2. wait for the new chart on the site")
    live = False
    for i in range(40):
        st, raw = p.fetch("%s/chart.html?nocache=%d" % (p.BASE, time.time() * 1000))
        if b"cin=20261216" in raw:
            live = True
            break
        time.sleep(30)
    r.log("chart.html carries the new engine address: %s (after %d checks)" % (live, i + 1))

    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        ctx = br.new_context(viewport={"width": 1440, "height": 900})
        page = ctx.new_page()
        errors = []
        page.on("pageerror", lambda e: errors.append(str(e)[:160]))
        r.section("3. main chart on a desktop, every interval")
        for sym, tfs in (("SPY", ["15m", "1h", "4h"]), ("NVDA", ["1h", "4h"]), ("BTCUSD", SHORT), ("BTC-USD", ["15m", "4h"]), ("EURUSD", SHORT)):
            r.log("%s opened: %s" % (sym, open_chart(page, sym)))
            for tf in tfs:
                res = load_tf(page, tf)
                r.log(json.dumps({"sym": sym, "tf": tf, "shown": (res.get("ev") or {}).get("tf"), "n": res.get("n"), "first": res.get("first"),
                                  "last": res.get("last"), "src": ((res.get("ev") or {}).get("src") or res.get("src") or "")[:110]}))

        r.section("4. favourite time frames (desktop)")
        try:
            fav_check(page, r)
        except Exception as e:  # noqa: BLE001
            r.log("favourites check stopped: %s" % str(e)[:200])
        r.log("page errors: %s" % errors[:5])

        r.section("5. phone width (390 x 844)")
        ph = br.new_context(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True)
        pp = ph.new_page()
        r.log("SPY opened: %s" % open_chart(pp, "SPY"))
        res = load_tf(pp, "4h")
        r.log("4h on a phone: n %s first %s last %s" % (res.get("n"), res.get("first"), res.get("last")))
        r.log("bar: %s; tfbar fits: %s" % (p8040.safe_eval(pp, BAR_JS), p8040.safe_eval(pp, "() => { const b = document.getElementById('tfbar'); return b ? [b.scrollWidth, b.clientWidth] : null; }")))
        more = p8040.safe_eval(pp, "() => { const b = document.getElementById('btn-tfmore'); if (!b) return null; const r = b.getBoundingClientRect(); return [Math.round(r.left), Math.round(r.top), Math.round(r.width)]; }")
        r.log("interval menu button on a phone: %s" % more)
        try:
            pp.click("#btn-tfmore", timeout=5000)
            pp.wait_for_timeout(600)
            r.log("menu stars on a phone: %s" % p8040.safe_eval(pp, "() => document.querySelectorAll('#menu [data-tfstar]').length"))
        except Exception as e:  # noqa: BLE001
            r.log("phone menu: %s" % str(e)[:160])
        br.close()
    r.ok("proof done")

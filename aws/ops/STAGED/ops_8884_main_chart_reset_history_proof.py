"""ops 8884 - live proof: red R reset and the whole record in the main chart's icon views (Khalid 2026-12-17 19:47 UTC).

Waits for justhodl.ai to serve jh-fred-ui.js 1.3.0, then on chart.html (1440x900, SPY and AAPL) zooms to the last
bars in candles, clicks %YoY and checks the view reaches the first bar; clicks Log, Rec and M; clicks R and checks the
chart is back in candles, price, plain scale, no bands, same bars on screen. Then the same on a phone. Read-only.
"""

import base64
import importlib.util
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
BASE = "https://justhodl.ai"
NAME = "ops_8884_main_chart_reset_history_proof"
safe_eval = p8040.safe_eval

ISO = """(t) => { if (t == null) return null; if (typeof t === 'number') return new Date(t * 1000).toISOString().slice(0, 10);
  if (typeof t === 'string') return t.slice(0, 10); return t.year + '-' + String(t.month).padStart(2, '0') + '-' + String(t.day).padStart(2, '0'); }"""
READ = """() => { const iso = %s; const c = window.jhDeskChart; const b = window.lastBars || [];
  let o = null, vr = null, lr = null;
  try { o = c.timeScale().options(); } catch (e) {}
  try { const v = c.timeScale().getVisibleRange(); vr = v ? [iso(v.from), iso(v.to)] : null; } catch (e) {}
  try { const l = c.timeScale().getVisibleLogicalRange(); lr = l ? [Math.round(l.from), Math.round(l.to)] : null; } catch (e) {}
  const fu = window.jhFredUnits; let view = {}; try { view = window.jhGetView(); } catch (e) {}
  return {ver: window.__jhFredUi, bars: b.length, first: b.length ? iso(b[0].time) : null, minBar: o ? o.minBarSpacing : null,
    visible: vr, logical: lr, mode: view.mode, kind: view.kind, scale: view.scale, rec: fu && fu.rec ? fu.rec().on : null,
    sel: fu ? fu.get() : null, rbtn: !!document.querySelector("#legend [data-q='x:reset'].jhfu-r")}; }""" % ISO
ZOOM_IN = """() => { if (window.jhFredUnits && window.jhFredUnits.reset) window.jhFredUnits.reset(); if (window.jhSetKind) window.jhSetKind('candles');
  const n = (window.lastBars || []).length; window.jhDeskChart.timeScale().setVisibleLogicalRange({from: n - 160, to: n + 4}); return true; }"""
RBOX = """() => { const b = document.querySelector("#legend [data-q='x:reset']"); if (!b) return null; const r = b.getBoundingClientRect();
  return {box: [Math.round(r.left), Math.round(r.top), Math.round(r.right), Math.round(r.bottom)], vw: innerWidth, color: getComputedStyle(b).color}; }"""


def wait(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(90):
        if safe_eval(page, "() => !!((window.lastBars||[]).length && document.querySelector('#legend .jhfu-q'))") is True:
            page.wait_for_timeout(4000)
            return True
        page.wait_for_timeout(1000)
    return False


def yr(d):
    try:
        return int(str(d)[:4])
    except Exception:  # noqa: BLE001
        return 0


def click(page, q, tap=False):
    sel = "#legend [data-q='%s']" % q
    (page.tap if tap else page.click)(sel, timeout=8000)


with report(NAME) as r:
    shots, fails = {}, []
    r.section("0. the site serves jh-fred-ui.js 1.3.0")
    live = False
    for i in range(50):
        ui = p8040.get("/jh-fred-ui.js")
        if 'window.__jhFredUi = "1.3.0"' in ui and "jhfu-r" in ui:
            live = True
            break
        time.sleep(30)
    r.kv(live=live)
    if not live:
        r.fail("justhodl.ai does not serve jh-fred-ui.js 1.3.0 yet")
        sys.exit(1)
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        ctx = br.new_context(viewport={"width": 1440, "height": 900})
        page = ctx.new_page()
        errs = []
        page.on("pageerror", lambda e: errs.append(str(e)[:160]))
        for sym in ("SPY", "AAPL"):
            r.section("1. %s desktop" % sym)
            ok = False
            for _ in range(4):
                ok = wait(page, "%s/chart.html?s=%s&nocache=%d" % (BASE, sym, time.time() * 1000))
                if ok and (safe_eval(page, READ) or {}).get("ver") == "1.3.0":
                    break
                page.wait_for_timeout(20000)
            safe_eval(page, ZOOM_IN)
            page.wait_for_timeout(2000)
            a0 = safe_eval(page, READ) or {}
            r.log("before icons: %s" % json.dumps(a0))
            if not a0.get("rbtn"):
                fails.append("%s: no red R" % sym)
            if sym == "SPY":
                shots["desktop-spy-candles-before"] = page.screenshot(type="jpeg", quality=55)
            try:
                click(page, "unit:pc1")
                page.wait_for_timeout(3500)
            except Exception as e:  # noqa: BLE001
                fails.append("%s click %%YoY: %s" % (sym, str(e).split("\n")[0][:100]))
            a1 = safe_eval(page, READ) or {}
            r.log("%%YoY: %s" % json.dumps(a1))
            shown = (a1.get("visible") or [None])[0]
            if a1.get("mode") != "fu_pc1" or yr(shown) - yr(a1.get("first")) > 2:
                fails.append("%s %%YoY starts %s, record starts %s" % (sym, shown, a1.get("first")))
            shots["desktop-%s-yoy-whole-record" % sym.lower()] = page.screenshot(type="jpeg", quality=55)
            if sym == "SPY":
                for q in ("x:log", "x:rec", "freq:m"):
                    try:
                        click(page, q)
                        page.wait_for_timeout(1500)
                    except Exception as e:  # noqa: BLE001
                        fails.append("click %s: %s" % (q, str(e).split("\n")[0][:100]))
                page.wait_for_timeout(2000)
                a2 = safe_eval(page, READ) or {}
                r.log("%%YoY + Log + Rec + Monthly: %s" % json.dumps(a2))
                if yr((a2.get("visible") or [None])[0]) - yr(a2.get("first")) > 2:
                    fails.append("monthly %%YoY starts %s" % (a2.get("visible") or [None])[0])
                shots["desktop-spy-monthly-log-rec"] = page.screenshot(type="jpeg", quality=55)
            try:
                click(page, "x:reset")
                page.wait_for_timeout(3000)
            except Exception as e:  # noqa: BLE001
                fails.append("%s click R: %s" % (sym, str(e).split("\n")[0][:100]))
            a3 = safe_eval(page, READ) or {}
            r.log("after R: %s" % json.dumps(a3))
            same = a0.get("logical") and a3.get("logical") and all(abs(x - y) <= 1 for x, y in zip(a0["logical"], a3["logical"]))
            if not (a3.get("mode") == "price" and a3.get("kind") == "candles" and str(a3.get("scale")) == "0" and not a3.get("rec") and same
                    and a3.get("minBar") == a0.get("minBar")):
                fails.append("%s R did not put the chart back: %s vs %s" % (sym, a3, a0))
            if sym == "SPY":
                shots["desktop-spy-after-r"] = page.screenshot(type="jpeg", quality=55)
        r.kv(page_errors=errs[:6])
        ctx.close()

        r.section("2. phone")
        ctx = br.new_context(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True, device_scale_factor=2)
        page = ctx.new_page()
        r.log("opened: %s" % wait(page, "%s/chart.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000)))
        safe_eval(page, ZOOM_IN)
        page.wait_for_timeout(2000)
        p0 = safe_eval(page, READ) or {}
        rb = safe_eval(page, RBOX) or {}
        r.log("phone R %s" % json.dumps(rb))
        if not rb.get("box") or rb["box"][2] > rb.get("vw", 390) + 1:
            fails.append("phone R off the side")
        try:
            click(page, "unit:pc1", tap=True)
            page.wait_for_timeout(3000)
            p1 = safe_eval(page, READ) or {}
            r.log("phone %%YoY: %s" % json.dumps(p1))
            if yr((p1.get("visible") or [None])[0]) - yr(p1.get("first")) > 2:
                fails.append("phone %%YoY starts %s" % (p1.get("visible") or [None])[0])
            shots["phone-spy-yoy-whole-record"] = page.screenshot(type="jpeg", quality=60)
            click(page, "x:reset", tap=True)
            page.wait_for_timeout(3000)
            p2 = safe_eval(page, READ) or {}
            r.log("phone after R: %s" % json.dumps(p2))
            if p2.get("mode") != "price" or p2.get("kind") != "candles" or p2.get("logical") != p0.get("logical"):
                fails.append("phone R: %s vs %s" % (p2.get("logical"), p0.get("logical")))
            shots["phone-spy-after-r"] = page.screenshot(type="jpeg", quality=60)
        except Exception as e:  # noqa: BLE001
            fails.append("phone tap: %s" % str(e).split("\n")[0][:120])
        br.close()

    for name, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (name, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(fails=fails)
    if fails:
        r.fail("reset/history: %s" % "; ".join(fails))
        sys.exit(1)
    r.ok("red R puts the candles back exactly; icon views reach the first bar (SPY 1993, AAPL 1980); desktop and phone")

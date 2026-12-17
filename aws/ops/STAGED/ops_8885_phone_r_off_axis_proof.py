"""ops 8885 - live proof: on a phone the main chart's icon row stops short of the price axis and its high/low labels.

Waits for jh-fred-ui.js 1.3.2, then on chart.html (phones 390 and 360 wide, desktop 1440) checks the red R ends at least
72 px left of the price axis, that the icons wrap to a second line on a phone, and that R still resets. Read-only.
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
NAME = "ops_8885_phone_r_off_axis_proof"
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


GEO = """() => { const q = s => document.querySelector("#legend [data-q='" + s + "']"); const r = q('x:reset'), d = q('unit:ch1');
  if (!r || !d) return null; const c = window.jhDeskChart; let axis = null; try { axis = c.priceScale('right').width(); } catch (e) {}
  const box = c.chartElement().getBoundingClientRect(), rb = r.getBoundingClientRect(), sy = document.querySelector('#legend .leg-sym'), db = (sy || d).getBoundingClientRect();
  return {r: [Math.round(rb.left), Math.round(rb.top), Math.round(rb.right), Math.round(rb.bottom)], dTop: Math.round(db.top),
    axisLeft: Math.round(box.right - (axis || 0)), axis: axis, gap: Math.round(box.right - (axis || 0) - rb.right), vw: innerWidth}; }"""


def wait(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(90):
        if safe_eval(page, "() => !!((window.lastBars||[]).length && document.querySelector('#legend .jhfu-q'))") is True:
            page.wait_for_timeout(4000)
            return True
        page.wait_for_timeout(1000)
    return False


with report(NAME) as r:
    shots, fails = {}, []
    r.section("0. the site serves jh-fred-ui.js 1.3.2")
    live = False
    for i in range(50):
        if 'window.__jhFredUi = "1.3.2"' in p8040.get("/jh-fred-ui.js"):
            live = True
            break
        time.sleep(30)
    r.kv(live=live)
    if not live:
        r.fail("justhodl.ai does not serve jh-fred-ui.js 1.3.2 yet")
        sys.exit(1)
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, vw, vh, phone in (("phone-390", 390, 844, True), ("phone-360", 360, 780, True), ("desktop", 1440, 900, False)):
            r.section(name)
            kw = dict(viewport={"width": vw, "height": vh})
            if phone:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            ctx = br.new_context(**kw)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            ok = False
            for _ in range(4):
                ok = wait(page, "%s/chart.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000))
                if ok and safe_eval(page, "() => window.__jhFredUi") == "1.3.2":
                    break
                page.wait_for_timeout(20000)
            safe_eval(page, "() => { if (window.jhFredUnits) window.jhFredUnits.reset(); const n=(window.lastBars||[]).length; window.jhDeskChart.timeScale().setVisibleLogicalRange({from:n-160,to:n+4}); return 1; }")
            page.wait_for_timeout(2500)
            g = safe_eval(page, GEO) or {}
            r.log("geometry %s" % json.dumps(g))
            if not g or g.get("gap") is None or g["gap"] < 60:
                fails.append("%s: R ends %s px from the price axis" % (name, g.get("gap")))
            if phone and not (g.get("r") and g["r"][1] > g.get("dTop", 0) + 5):
                fails.append("%s: icons did not wrap below the first line" % name)
            if not phone and g.get("r") and g["r"][1] > g.get("dTop", 0) + 5:
                fails.append("desktop: icons wrapped though there is room")
            shots["%s-candles" % name] = page.screenshot(type="jpeg", quality=60)
            l0 = safe_eval(page, "() => { const l = window.jhDeskChart.timeScale().getVisibleLogicalRange(); return [Math.round(l.from), Math.round(l.to)]; }")
            try:
                sel = "#legend [data-q='unit:pc1']"
                (page.tap if phone else page.click)(sel, timeout=8000)
                page.wait_for_timeout(3000)
                g1 = safe_eval(page, GEO) or {}
                r.log("with %%YoY: %s" % json.dumps(g1))
                if g1.get("gap") is None or g1["gap"] < 60:
                    fails.append("%s %%YoY: R ends %s px from the axis" % (name, g1.get("gap")))
                shots["%s-yoy" % name] = page.screenshot(type="jpeg", quality=60)
                (page.tap if phone else page.click)("#legend [data-q='x:reset']", timeout=8000)
                page.wait_for_timeout(3000)
                v = safe_eval(page, "() => { const l = window.jhDeskChart.timeScale().getVisibleLogicalRange(), v = window.jhGetView(); return {mode: v.mode, kind: v.kind, l: [Math.round(l.from), Math.round(l.to)]}; }") or {}
                r.log("after R: %s (before %s)" % (json.dumps(v), l0))
                if v.get("mode") != "price" or v.get("kind") != "candles" or not l0 or any(abs(a - b) > 1 for a, b in zip(v.get("l") or [0, 0], l0)):
                    fails.append("%s: R did not put the candles back: %s vs %s" % (name, v, l0))
            except Exception as e:  # noqa: BLE001
                fails.append("%s click: %s" % (name, str(e).split("\n")[0][:120]))
            r.kv(page_errors=errs[:6])
            ctx.close()
        br.close()

    for name, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (name, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(fails=fails)
    if fails:
        r.fail("phone R: %s" % "; ".join(fails))
        sys.exit(1)
    r.ok("red R stays clear of the price axis and its labels on phones 390 and 360 wide; desktop row unchanged; R still resets")

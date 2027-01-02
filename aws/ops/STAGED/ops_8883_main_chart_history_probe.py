"""ops 8883 - read-only probe: why the main chart's icon views stop at March 2018 (Khalid 2026-12-17 19:47 UTC).

Opens chart.html (default symbol and SPY), reads how many bars are loaded and from when, the time scale's
minimum bar width and plot width, then clicks %YoY and zooms out as far as the chart allows. Read-only.
"""

import base64
import importlib.util
import json
import sys
import time
import urllib.parse
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
BASE = "https://justhodl.ai"
NAME = "ops_8883_main_chart_history_probe"
safe_eval = p8040.safe_eval

ISO = """(t) => { if (t == null) return null; if (typeof t === 'number') return new Date(t * 1000).toISOString().slice(0, 10);
  if (typeof t === 'string') return t.slice(0, 10); return t.year + '-' + String(t.month).padStart(2, '0') + '-' + String(t.day).padStart(2, '0'); }"""
READ = """() => { const iso = %s; const c = window.jhDeskChart; const b = window.lastBars || [];
  let o = null, vr = null, lr = null, w = null;
  try { o = c.timeScale().options(); } catch (e) {}
  try { const v = c.timeScale().getVisibleRange(); vr = v ? [iso(v.from), iso(v.to)] : null; } catch (e) {}
  try { lr = c.timeScale().getVisibleLogicalRange(); } catch (e) {}
  try { w = c.timeScale().width(); } catch (e) {}
  const fu = window.jhFredUnits; const L = fu && fu.last ? fu.last() : null;
  let view = null; try { view = window.jhGetView ? window.jhGetView() : null; } catch (e) {}
  return {bars: b.length, first: b.length ? iso(b[0].time) : null, last: b.length ? iso(b[b.length - 1].time) : null,
    minBarSpacing: o ? o.minBarSpacing : null, barSpacing: o ? o.barSpacing : null, width: w, visible: vr, logical: lr, view: view,
    pts: L && L.points ? L.points.length : null, ptsFirst: L && L.points && L.points.length ? iso(L.points[0].time) : null}; }""" % ISO
ZOOM_OUT = """() => { const c = window.jhDeskChart; const n = (window.lastBars || []).length;
  try { c.timeScale().setVisibleLogicalRange({from: -100000, to: n + 5}); } catch (e) {} return true; }"""


def wait(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(90):
        if safe_eval(page, "() => !!((window.lastBars||[]).length && document.querySelector('#legend .jhfu-q'))") is True:
            page.wait_for_timeout(4000)
            return True
        page.wait_for_timeout(1000)
    return False


with report(NAME) as r:
    shots = {}
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for vw, vh, label in ((1440, 900, "desktop"), (1920, 1080, "wide")):
            ctx = br.new_context(viewport={"width": vw, "height": vh})
            page = ctx.new_page()
            for url in ("%s/chart.html?nocache=%d" % (BASE, time.time() * 1000), "%s/chart.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000),
                        "%s/chart.html?s=AAPL&nocache=%d" % (BASE, time.time() * 1000)):
                r.section("%s %s" % (label, url.split("?")[1].split("&nocache")[0] or "default"))
                ok = wait(page, url)
                a = safe_eval(page, READ)
                r.log("price mode: %s" % json.dumps(a))
                safe_eval(page, ZOOM_OUT); page.wait_for_timeout(1500)
                r.log("price, zoomed out: %s" % json.dumps(safe_eval(page, READ)))
                try:
                    page.click("#legend .jhfu-q [data-q='unit:pc1']", timeout=8000)
                    page.wait_for_timeout(3000)
                except Exception as e:  # noqa: BLE001
                    r.log("click: %s" % str(e)[:120])
                r.log("%%YoY: %s" % json.dumps(safe_eval(page, READ)))
                safe_eval(page, ZOOM_OUT); page.wait_for_timeout(1500)
                r.log("%%YoY zoomed out: %s" % json.dumps(safe_eval(page, READ)))
                if label == "desktop":
                    shots["%s-%s" % (label, (url.split("s=")[1].split("&")[0] if "s=" in url else "default"))] = page.screenshot(type="jpeg", quality=55)
            ctx.close()
        br.close()
    for name, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (name, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.ok("probe done")

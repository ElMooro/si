#!/usr/bin/env python3
"""ops 8031 - read-only probe: why the desktop e2e check "Second chart opens chart-pro on the main chart symbol" finds no
chart canvas in the second chart window since Dec 16 ~15:50 UTC (it found 2 at 14:40). Opens chart.html, opens the second
chart window the way VIP does (jhSecondChart.open), and logs the window's state and every canvas in it over two minutes."""
from pathlib import Path
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_8031_second_chart_canvas_probe"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131 Safari/537.36"
PROBE = """() => { const o = document.getElementById('jh-second'), f = o && o.querySelector('iframe');
  if (!o) return { o: false }; let d = null, err = ''; try { d = f && f.contentDocument; } catch (e) { err = String(e); }
  const cs = d ? [...d.querySelectorAll('canvas')].map(c => c.width + 'x' + c.height + (c.offsetParent ? '' : ':hidden')) : [];
  const g = d && d.getElementById('layout-grid'), b = g && g.getBoundingClientRect();
  return { on: o.classList.contains('on'), src: f && f.getAttribute('src'), err, ready: d && d.readyState, canvases: cs,
    grid: b ? [Math.round(b.width), Math.round(b.height)] : null, row: !!(d && d.querySelector('.jhdk-row')),
    tidy: !!(d && d.getElementById('jh-second-tidy')), body: d && d.body ? d.body.scrollHeight : 0 }; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def main():
    from ops_report import report
    with report(NAME) as r:
        A = load("ops_6846")
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            br = A.launch(p, r.log)
            for vw, vh in ((1600, 900), (1280, 720)):
                ctx = br.new_context(viewport={"width": vw, "height": vh}, user_agent=UA)
                page = ctx.new_page()
                page.goto(BASE + "/chart.html?nocache=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                for _ in range(60):
                    page.wait_for_timeout(1000)
                    if page.evaluate("() => !!window.jhSecondChart && typeof window.jhActive === 'string' && !!window.jhActive"):
                        break
                page.evaluate("() => window.jhSecondChart.open()")
                t0 = time.time()
                last = None
                while time.time() - t0 < 120:
                    page.wait_for_timeout(5000)
                    st = page.evaluate(PROBE)
                    if st != last:
                        r.log("%dx%d +%ds %s" % (vw, vh, time.time() - t0, json.dumps(st)[:600]))
                        last = st
                ctx.close()
            br.close()
        r.ok("probe done")


if __name__ == "__main__":
    main()

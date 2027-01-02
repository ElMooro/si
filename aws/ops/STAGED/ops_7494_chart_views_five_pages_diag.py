#!/usr/bin/env python3
"""ops 7494 - read only: why five live pages showed no Value / % chg / YoY % switch in ops 7493 (fred, ny-fed, ecb, chart-macro, dollar-indexes).

Khalid, 2026-12-11 20:41 UTC: "You should also add the functions percent change, yearly percentage change to every
chart on my system. Alsp on the desktop app."

  1. the site serves jh-chart-modes.js 1.1.0 (built-in drawer, one-year windows fall back) and the hooked desk
     scripts (waits for the Pages deploy)
  2. on each page below, with the live data the site loads: how many charts got the switch and of which kind; on up
     to three charts per page: YoY %, then % chg, then Value; YoY either draws (mode yoy) or falls back to Value with
     its note; % chg draws; Value brings the page's own chart back; no script error
  3. screenshots of the first chart on YoY, kept in the report to be LOOKED at

Nothing is written, nothing is invoked. The sign-in held in the browser is made up (no account is touched).
"""
from pathlib import Path
import base64
import json
import importlib.util
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7494_chart_views_five_pages_diag"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"

DIAG = r"""() => { const R = window.__jhChartModes, LW = window.LightweightCharts;
  const pl = [...document.querySelectorAll('.js-plotly-plot')].map(g => ({ id: g.id, w: g.offsetWidth, h: g.offsetHeight, traces: (g.data || []).length,
    x0: g.data && g.data[0] && g.data[0].x ? String(g.data[0].x[0]).slice(0, 30) : null, xt: g.data && g.data[0] && g.data[0].x ? typeof g.data[0].x[0] : null, jh: !!g.__jhcm }));
  return { loaded: !!R, version: R && R.version, charts: R && R.charts ? R.charts.length : 0, ui: document.querySelectorAll('.jhcm').length,
    scripts: [...document.scripts].map(s => s.src).filter(s => /chart-modes|lightweight|plotly|chart\.js|chart\.umd|engine-pages|sidebar/.test(s)).map(s => s.replace(/^https?:\/\/[^/]+/, '')),
    plotly: !!window.Plotly, plots: pl, lw: !!LW, lwWrapped: !!(LW && LW.__jhcm), canvases: document.querySelectorAll('canvas').length,
    chartjs: window.Chart && window.Chart.instances ? Object.keys(window.Chart.instances).length : 0, svgs: [...document.querySelectorAll('svg')].filter(s => s.getBoundingClientRect().width > 300).length }; }"""
PAGES = ["fred.html", "ny-fed.html", "ecb.html", "chart-macro.html", "dollar-indexes.html"]


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=30) as resp:
        return resp.read().decode("utf-8", "replace")


def main():
    from ops_report import report
    A = load("ops_6846")
    shots = {}
    with report(NAME) as r:
        r.heading("ops 7494 - five pages with no switch in ops 7493: what is on them (read only)")
        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            for path in PAGES:
                r.section(path)
                ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
                ctx.add_init_script(held)
                page = ctx.new_page()
                errs, cons, bad = [], [], []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:220]))
                page.on("console", lambda m, cons=cons: cons.append(m.text[:200]) if m.type == "error" else None)
                page.on("requestfailed", lambda q, bad=bad: bad.append(q.url[:160]))
                page.goto("%s/%s?nocache=%d" % (BASE, path, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                page.wait_for_timeout(25000)
                r.log("after 25 s: %s" % json.dumps(page.evaluate(DIAG)))
                if path == "fred.html":
                    page.evaluate("() => { try { const k = Object.keys(window.data || {}).find(k => window.data[k] && window.data[k].obs && window.data[k].obs.length > 30); if (k) window.showChart(k); } catch (e) {} }")
                    page.wait_for_timeout(5000)
                    r.log("after opening a series: %s" % json.dumps(page.evaluate(DIAG)))
                r.log("page errors: %s" % errs[:5])
                r.log("console errors: %s" % cons[:8])
                r.log("failed requests: %s" % bad[:10])
                shots[path.replace(".html", "")] = page.screenshot(type="jpeg", quality=50)
                ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(pages=len(PAGES))


if __name__ == "__main__":
    main()

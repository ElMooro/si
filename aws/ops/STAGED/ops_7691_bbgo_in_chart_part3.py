#!/usr/bin/env python3
"""ops 7691 - part 3 of 3 of ops 7686 (it ran past the hour). re-runnable, read-only: run every Bloomberg-style <GO> command inside chart.html and record what opens.

Khalid, 2026-12-13: "make sure all bloomberg commands have engine and charts and data behind them so when i click them
they open."

ops 7684 loads each page a command opens on its own. This one runs each command the way a click does, inside chart.html
(AAPL loaded), on a fresh page each time, and records what changed: the workspace overlay and the page inside it
(text, charts, tables), the data panel and its text, or, for studies and chart settings, the chart's own change
(visible canvases, legend text, layout). Records findings and ends green; exits 1 only when the probe can't run.
"""
from pathlib import Path
import importlib.util
import json
import re
import subprocess
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7691_bbgo_in_chart_part3"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
STATE = r"""() => {
  const vis = el => { if (!el) return false; const r = el.getBoundingClientRect(); const cs = getComputedStyle(el);
    return r.width > 40 && r.height > 30 && cs.display !== 'none' && cs.visibility !== 'hidden'; };
  const canv = [...document.querySelectorAll('canvas')].filter(vis).length;
  const legend = [...document.querySelectorAll('.legend,.lg,#legend,[class*=legend],.ind-chip,.chip.on,[data-ind].on')].map(e => e.innerText || '').join('|').slice(0, 2000);
  const ov = document.getElementById('ws-overlay'), dt = document.getElementById('dtype');
  let frame = null;
  if (ov && ov.classList.contains('on')) {
    const f = ov.querySelector('iframe');
    frame = { src: f ? (f.getAttribute('src') || '').slice(0, 120) : '', text: 0, charts: 0, rows: 0, bad: [] };
    try {
      const d = f && f.contentDocument;
      if (!f) {
        const fv = el => { const r = el.getBoundingClientRect(); return r.width > 40 && r.height > 30; };
        const t = ov.innerText || '';
        frame.src = 'drawn in place';
        frame.text = t.length;
        frame.charts = [...ov.querySelectorAll('canvas')].filter(fv).length + [...ov.querySelectorAll('svg')].filter(s => fv(s) && s.querySelectorAll('path,rect,circle,polyline,line').length > 12).length;
        frame.rows = ov.querySelectorAll('table tr').length;
        frame.bad = (t.match(/(no data|not available|failed to load|could not load|couldn.t load|error loading|not found|try again later)/ig) || []).slice(0, 4);
        frame.head = t.replace(/\s+/g, ' ').slice(0, 160);
      }
      if (d && d.body) {
        const t = d.body.innerText || '';
        const fv = el => { const r = el.getBoundingClientRect(); return r.width > 40 && r.height > 30; };
        frame.text = t.length;
        frame.charts = [...d.querySelectorAll('canvas')].filter(fv).length + [...d.querySelectorAll('svg')].filter(s => fv(s) && s.querySelectorAll('path,rect,circle,polyline,line').length > 12).length;
        frame.rows = d.querySelectorAll('table tbody tr').length;
        frame.bad = (t.match(/(no data|not available|unavailable|failed to load|could not load|couldn.t load|error loading|not found|try again later)/ig) || []).slice(0, 4);
        frame.head = t.replace(/\s+/g, ' ').slice(0, 160);
      }
    } catch (e) { frame.err = String(e).slice(0, 80); }
  }
  const panel = dt && dt.classList.contains('on') ? { text: (document.getElementById('dtbody') || dt).innerText.length,
    head: (document.getElementById('dtbody') || dt).innerText.replace(/\s+/g, ' ').slice(0, 160) } : null;
  return { canv: canv, legend: legend, frame: frame, panel: panel, url: location.search.slice(0, 80),
    body: document.body.innerText.length, layout: document.querySelectorAll('.pane,.cell,[data-pane]').length,
    fixed: [...document.querySelectorAll('body > div,body > section')].filter(e => vis(e) && ['fixed', 'absolute'].includes(getComputedStyle(e).position)).map(e => e.id || e.className).join(',').slice(0, 300) };
}"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=30) as resp:
        return resp.read().decode("utf-8", "replace")


def catalog():
    js = r"""global.window={};global.document={addEventListener(){},querySelector(){return null},getElementById(){return null},readyState:'loading'};
require(process.argv[1]);process.stdout.write(JSON.stringify(window.jhBbGo.catalog()));"""
    return json.loads(subprocess.check_output(["node", "-e", js, str(ROOT / "jh-chart-bbgo.js")]))


def grade(f, a, b):
    if b.get("frame"):
        fr = b["frame"]
        if fr.get("text", 0) < 300:
            return "EMPTY PAGE"
        if not fr.get("charts") and not fr.get("rows"):
            return "PAGE, NO CHART/TABLE"
        return "PAGE OK" if not fr.get("bad") else "PAGE CHECK"
    if b.get("panel"):
        return "PANEL OK" if b["panel"]["text"] > 200 and "Loading" not in b["panel"]["head"][:40] else "PANEL THIN"
    changed = (a.get("canv") != b.get("canv") or a.get("legend") != b.get("legend") or a.get("layout") != b.get("layout")
               or a.get("fixed") != b.get("fixed") or a.get("url") != b.get("url") or abs(b.get("body", 0) - a.get("body", 0)) > 40)
    return "CHART CHANGED" if changed else "NOTHING SEEN"


def main():
    from ops_report import report
    A = load("ops_6846")
    only = [x.upper() for x in sys.argv[1:]] or ['BOLL', 'ICHI', 'VWAP', 'SAR', 'PIV', 'FIB', 'GAP', 'HILO', 'EMA', 'SMA', 'NEWS', 'INSC', 'BUYB', 'GSEAS', 'AVG', 'VOL', 'SESS', 'FVG', 'EQH', 'OR', 'IB', 'ONH', 'ADR', 'LRCH', 'EAVWAP', 'GSESS', 'SEP', 'RATIO', 'VSSPX', 'RSPX', 'REL', 'GPDESK', 'LIN', 'LOG', 'PCT', 'IDX', 'MULT', 'HELP']
    with report(NAME) as r:
        r.heading("ops 7691 - Bloomberg-style commands inside chart.html, part 3 of 3")
        try:
            cat = catalog()
        except Exception as e:  # noqa: BLE001
            r.fail("could not read the command list: %s" % e)
            sys.exit(1)
        if only:
            cat = [f for f in cat if f["id"] in only]
        r.kv(commands=len(cat))
        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        rows, counts = [], {}
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script(held)
            for f in cat:
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:120]))
                res, a, b = {}, {}, {}
                try:
                    page.goto(BASE + "/chart.html?s=AAPL", wait_until="domcontentloaded", timeout=60000)
                    for _ in range(20):
                        page.wait_for_timeout(500)
                        if page.evaluate("() => !!(window.jhBbGo && (window.lastBars || []).length)"):
                            break
                    page.wait_for_timeout(800)
                    a = page.evaluate(STATE)
                    res = page.evaluate("(fn) => { try { return window.jhBbGo.run(fn, null, {}); } catch (e) { return {ok:false, err:String(e).slice(0,120)}; } }", f["id"])
                    for _ in range(12):
                        page.wait_for_timeout(1000)
                        b = page.evaluate(STATE)
                        fr = b.get("frame")
                        if fr and fr.get("text", 0) > 300 and (fr.get("charts") or fr.get("rows")):
                            break
                        if b.get("panel") and b["panel"]["text"] > 200 and "Loading" not in b["panel"]["head"][:40]:
                            break
                    bars = page.evaluate("() => (window.lastBars || []).length")
                except Exception as e:  # noqa: BLE001
                    res, bars = {"ok": False, "err": str(e)[:140]}, 0
                g = grade(f, a, b) if res.get("ok") else "RUN FAILED"
                counts[g] = counts.get(g, 0) + 1
                rows.append((f["id"], f["n"], g, res, b, errs, bars))
                page.close()
            ctx.close()
            browser.close()
        r.section("by command")
        for fid, n, g, res, b, errs, bars in rows:
            what = b.get("frame") or b.get("panel") or {"canvases": b.get("canv"), "legend": (b.get("legend") or "")[:80]}
            r.log("%-7s %-34s [%s] bars %s | %s | %s%s" % (fid, n[:34], g, bars, json.dumps(what)[:260],
                                                         res.get("err") or "", (" | errs " + "; ".join(errs[:2])) if errs else ""))
        r.section("summary")
        r.kv(**{k.replace(" ", "_").replace(",", "").replace("/", "_").lower(): v for k, v in counts.items()})
        weak = [x[0] for x in rows if x[2] in ("EMPTY PAGE", "PAGE, NO CHART/TABLE", "PANEL THIN", "NOTHING SEEN", "RUN FAILED")]
        r.ok("ran %s commands; %s need a look: %s" % (len(rows), len(weak), weak))


if __name__ == "__main__":
    main()

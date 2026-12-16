#!/usr/bin/env python3
"""ops 8034 - live proof (Khalid 2026-12-16 21:20 / 21:21 UTC): GO fills the page edge to edge instead of a narrow middle
column, and keeps a command center bar (JustHodl home, Chart, Home, Menu, market tape, clock) with a clear way back to the
chart; on the chart, GO's window has a Chart button beside the X. Desktop 1920 wide, 1366 wide, phone, and inside the chart.
Read-only: a headless browser with its own storage opens justhodl.ai pages and takes screenshots.
"""
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_8034_go_fill_command_bar_proof"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131 Safari/537.36"

FACTS = """() => { const w = document.querySelector('.gofs .wrap'), b = document.getElementById('gocc'), c = document.getElementById('gocc-chart');
  const x = document.getElementById('go-x'), g = document.querySelector('#board .grid');
  const r = e => { if (!e) return null; const q = e.getBoundingClientRect(); return [Math.round(q.x), Math.round(q.y), Math.round(q.width), Math.round(q.height)]; };
  const cols = g ? getComputedStyle(g).gridTemplateColumns.split(' ').length : 0;
  return { vw: innerWidth, wrap: r(w), bar: r(b), barShown: !!b && getComputedStyle(b).display !== 'none', chart: r(c), chartText: c ? c.textContent : '',
    menu: !!document.getElementById('gocc-menu') && getComputedStyle(document.getElementById('gocc-menu')).display !== 'none',
    tape: ((document.getElementById('gocc-tape') || {}).textContent || '').slice(0, 80), clock: (document.getElementById('gocc-clock') || {}).textContent || '',
    x: r(x), cols }; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def main():
    from ops_report import report
    P = load("ops_8032")
    shots, problems = {}, []
    with report(NAME) as r:
        A = load("ops_6846")
        sync_playwright = A.ensure_playwright(r.log)
        try:
            with sync_playwright() as p:
                br = A.launch(p, r.log)
                ready = "() => !!document.getElementById('gocc-chart') && getComputedStyle(document.querySelector('.gofs .wrap')).maxWidth === 'none'"

                # ------------------------------------------------ GO page on wide and normal screens
                for vw, vh, tag in ((1920, 1080, "wide"), (1366, 768, "laptop")):
                    ctx = br.new_context(viewport={"width": vw, "height": vh}, user_agent=UA)
                    page = ctx.new_page()
                    errs = []
                    page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:200]))
                    if P.wait_live(page, r, "/bb-go.html", ready, "GO page %s" % tag, tries=14 if tag == "wide" else 3):
                        page.wait_for_timeout(4000)
                        f = page.evaluate(FACTS)
                        r.log("GO %s: %s" % (tag, json.dumps(f)[:600]))
                        side = vw - (f["wrap"][2] if f["wrap"] else 0)
                        if side > 40:
                            problems.append("GO %s: %d px of margin left" % (tag, side))
                        if not f["barShown"] or not f["chart"] or "Chart" not in f["chartText"]:
                            problems.append("GO %s: command bar or Chart button missing: %s" % (tag, json.dumps(f)[:300]))
                        if f["x"] and f["bar"] and not (f["x"][1] < f["bar"][1] + f["bar"][3]):
                            problems.append("GO %s: X sits below the command bar" % tag)
                        shots["go-" + tag] = page.screenshot(type="jpeg", quality=55)
                        if tag == "wide":
                            page.evaluate("() => { const m = document.getElementById('gocc-menu'); if (m && getComputedStyle(m).display !== 'none') m.click(); }")
                            page.wait_for_timeout(1200)
                            mv = page.evaluate("() => { const d = document.querySelector('.jhnav-drawer'); if (!d) return null; const q = d.getBoundingClientRect(); const top = document.elementFromPoint(q.x + 60, q.y + 200); return { open: d.classList.contains('jhnav-open'), onTop: !!(top && d.contains(top)) }; }")
                            r.log("menu: %s" % json.dumps(mv))
                            if f["menu"] and not (mv and mv["open"] and mv["onTop"]):
                                problems.append("GO: Menu did not open the side menu above GO: %s" % json.dumps(mv))
                            shots["go-menu"] = page.screenshot(type="jpeg", quality=55)
                            page.keyboard.press("Escape")
                            page.goto(BASE + "/chart.html?s=SPY&nocache=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                            page.wait_for_timeout(4000)
                            page.goto(BASE + "/bb-go.html?nocache=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                            page.wait_for_timeout(6000)
                            page.click("#gocc-chart")
                            page.wait_for_timeout(5000)
                            r.log("Chart button went to %s" % page.url)
                            if "/chart.html" not in page.url:
                                problems.append("GO's Chart button did not go back to the chart: %s" % page.url)
                    r.log("GO %s errors: %s" % (tag, errs[:5]))
                    ctx.close()

                # ------------------------------------------------ GO inside the chart
                ctx = br.new_context(viewport={"width": 1600, "height": 900}, user_agent=UA)
                page = ctx.new_page()
                if P.wait_live(page, r, "/chart.html?s=SPY", "() => !!(window.jhBbGo && jhBbGo.openGo)", "chart", tries=6):
                    page.wait_for_timeout(5000)
                    page.evaluate("() => jhOpenWorkspace('go')")
                    page.wait_for_timeout(7000)
                    c = page.evaluate("""() => { const o = document.getElementById('ws-overlay'), f = o && o.querySelector('iframe'), b = document.getElementById('wsgob');
                      let w = 0, bar = null; try { const d = f.contentDocument; w = d.querySelector('.gofs .wrap').getBoundingClientRect().width; bar = getComputedStyle(d.getElementById('gocc')).display; } catch (e) {}
                      return { full: o && o.getAttribute('data-full'), fw: f ? f.clientWidth : 0, wrapW: Math.round(w), innerBar: bar, gob: b ? b.textContent : '' }; }""")
                    r.log("GO on chart: %s" % json.dumps(c))
                    if c["full"] != "go" or not c["gob"] or c["fw"] - c["wrapW"] > 40:
                        problems.append("GO on the chart: %s" % json.dumps(c))
                    shots["chart-go"] = page.screenshot(type="jpeg", quality=55)
                    page.click("#wsgob")
                    page.wait_for_timeout(1200)
                    shut = page.evaluate("() => { const o = document.getElementById('ws-overlay'); return o ? o.className : 'gone'; }")
                    r.log("after Chart button on the chart: overlay class %r" % shut)
                    if shut == "on":
                        problems.append("the Chart button on the chart's GO window did not close GO")
                ctx.close()

                # ------------------------------------------------ phone
                ctx = br.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, is_mobile=True, has_touch=True, device_scale_factor=2)
                page = ctx.new_page()
                page.goto(BASE + "/bb-go.html?nocache=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                page.wait_for_timeout(9000)
                f = page.evaluate(FACTS)
                r.log("phone GO: %s" % json.dumps(f)[:600])
                if not f["barShown"] or not f["chart"] or (f["chart"][0] + f["chart"][2] > 390 - 44):
                    problems.append("phone: Chart button missing or under the X: %s" % json.dumps(f)[:300])
                if f["wrap"] and 390 - f["wrap"][2] > 16:
                    problems.append("phone: %d px of margin" % (390 - f["wrap"][2]))
                shots["phone-go"] = page.screenshot(type="jpeg", quality=55)
                ctx.close()
                br.close()
        except Exception as e:  # noqa: BLE001
            problems.append("stopped early: %s" % str(e)[:300])
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(screenshots=len(shots), problems=len(problems))
        for pr in problems:
            r.warn(pr)
        r.ok("GO fill + command bar proof: %d problem(s)" % len(problems))


if __name__ == "__main__":
    main()

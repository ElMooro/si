#!/usr/bin/env python3
"""ops 8030 - live proof of the chart tool bars, the main / second chart menu and the search everything look
(Khalid, 2026-12-16 15:40 UTC: "add all tools and bottom and left to my chart and chart pro ... drop down menu ... switch betwen my
main chart and 2nd chart ... search bar ... designed like this search everything. Color tabs etc").
Read-only: opens chart.html and chart-pro.html on justhodl.ai, waits for the new scripts to be live, draws with the mouse and through
JHDrawKit on the second chart (in this headless browser's own storage only), opens the menus and the search, takes screenshots at
desktop and phone size. Writes nothing but this report.
"""
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_8030_chart_toolbars_proof"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131 Safari/537.36"

MAIN_FACTS = """() => { const g = id => document.getElementById(id);
  const r = e => { if (!e) return null; const b = e.getBoundingClientRect(); return [Math.round(b.x), Math.round(b.y), Math.round(b.width), Math.round(b.height)]; };
  return { qb: !!g('jhqb'), qbRect: r(g('jhqb')), quick: document.querySelectorAll('#jhqb [data-qt]').length,
    afterRanges: !!(g('jhqb') && g('jhqb').previousElementSibling && g('jhqb').previousElementSibling.id === 'rngbar'),
    clock: (document.querySelector('#jhqb .clk') || {}).textContent || '', sw: !!g('jhcs'), swRect: r(g('jhcs')),
    swText: (g('jhcs') || {}).innerText || '', look: !!g('jhus-look'), kit: !!window.JHDrawKit, rail: document.querySelectorAll('#rail button').length }; }"""

PRO_FACTS = """() => { const g = id => document.getElementById(id);
  const r = e => { if (!e) return null; const b = e.getBoundingClientRect(); return [Math.round(b.x), Math.round(b.y), Math.round(b.width), Math.round(b.height)]; };
  const K = window.JHDrawKit, H = K && K.handle && K.handle();
  return { rail: r(g('jhdk-rail')), railBtns: document.querySelectorAll('#jhdk-rail button').length, bar: r(g('jhdk-bar')),
    quick: document.querySelectorAll('#jhdk-bar [data-tool]').length, clock: (document.querySelector('#jhdk-bar .clk') || {}).textContent || '',
    grid: r(g('layout-grid')), svg: r(document.querySelector('.jhdk-svg')), handle: !!H, sym: H ? H.sym : null,
    bars: H ? H.series.data().length : 0, sw: !!g('jhcs'), swText: (g('jhcs') || {}).innerText || '',
    search: !!window.JHChartProSearch, goSym: typeof window.jhGoSymbol, ph: (g('search-input') || {}).placeholder || '',
    drawings: K ? K.list() : null }; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def wait_live(page, r, path, check, label, tries=24):
    """Pages may still be deploying: reload until the new script answers."""
    for i in range(tries):
        page.goto(BASE + path + ("&" if "?" in path else "?") + "nocache=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
        page.wait_for_timeout(12000)
        try:
            if page.evaluate(check):
                r.log("%s live after %d load(s)" % (label, i + 1))
                return True
        except Exception as e:  # noqa: BLE001
            r.log("%s check: %s" % (label, str(e)[:160]))
        page.wait_for_timeout(20000)
    r.warn("%s: new scripts not live" % label)
    return False


def main():
    from ops_report import report
    shots, problems = {}, []
    with report(NAME) as r:
        A = load("ops_6846")
        sync_playwright = A.ensure_playwright(r.log)
        try:
            with sync_playwright() as p:
                br = A.launch(p, r.log)

                # ---------------------------------------------------------------- main chart, desktop
                ctx = br.new_context(viewport={"width": 1600, "height": 900}, user_agent=UA)
                ctx.add_init_script("try { sessionStorage.setItem('jh-autohide-session', '0'); } catch (e) {}")
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:200]))
                if wait_live(page, r, "/chart.html?s=SPY", "() => !!document.getElementById('jhqb') && !!document.getElementById('jhcs-m') && !!(window.JHChartSwitch && JHChartSwitch.go)", "main chart"):
                    f = page.evaluate(MAIN_FACTS)
                    r.log("main facts: %s" % json.dumps(f))
                    if not (f["qb"] and f["afterRanges"] and f["quick"] >= 10 and f["sw"] and f["look"]):
                        problems.append("main chart bars: %s" % json.dumps(f)[:300])
                    shots["m1-full"] = page.screenshot(type="jpeg", quality=62)
                    shots["m2-bottom"] = page.screenshot(type="jpeg", quality=75, clip={"x": 0, "y": 780, "width": 1600, "height": 120})
                    # pick a quick tool (the engine's own rail should follow) and open the every-tool list
                    page.click("#jhqb [data-qt=fib]")
                    page.wait_for_timeout(600)
                    r.log("rail after quick fib: %s" % page.evaluate("() => (document.querySelector('#rail .on, #rail [aria-pressed=true]') || {}).title || ''"))
                    page.click("#jhqb [data-more]")
                    page.wait_for_timeout(600)
                    shots["m3-every-tool"] = page.screenshot(type="jpeg", quality=70, clip={"x": 0, "y": 300, "width": 900, "height": 600})
                    page.keyboard.press("Escape")
                    page.mouse.click(800, 400)
                    # the menu
                    page.click("#jhcs > button")
                    page.wait_for_timeout(500)
                    shots["m4-menu"] = page.screenshot(type="jpeg", quality=72, clip={"x": 0, "y": 0, "width": 900, "height": 320})
                    page.keyboard.press("Escape")
                    # the search, coloured tabs
                    page.evaluate("() => window.JHUniSearch && JHUniSearch.open({ q: 'BTBT' })")
                    page.wait_for_timeout(7000)
                    shots["m5-search"] = page.screenshot(type="jpeg", quality=66)
                    chips = page.evaluate("() => [...document.querySelectorAll('#jhus .us-chip')].map(c => c.dataset.tab + ':' + getComputedStyle(c).color)")
                    r.log("search chips: %s" % chips)
                    if len(set(c.split(":", 1)[1] for c in chips[1:])) < 8:
                        problems.append("search tabs are not coloured: %s" % chips[:6])
                    page.evaluate("() => { const t = [...document.querySelectorAll('#jhus .us-chip')].find(c => c.dataset.tab === 'crypto'); t && t.click(); }")
                    page.wait_for_timeout(3500)
                    shots["m6-search-crypto"] = page.screenshot(type="jpeg", quality=66)
                    page.keyboard.press("Escape")
                    # the menu opens the second chart window over the main chart (same symbol); inside it, Main chart closes it
                    page.click("#jhcs > button")
                    page.wait_for_timeout(300)
                    page.click("#jhcs-m [data-go=pro]")
                    win = None
                    for _ in range(60):
                        page.wait_for_timeout(1000)
                        win = page.evaluate("""() => { const o = document.getElementById('jh-second'), f = o && o.querySelector('iframe');
                          if (!o || !o.classList.contains('on') || !f) return null; let d = null; try { d = f.contentDocument; } catch (e) {}
                          return { src: f.getAttribute('src'), rail: !!(d && d.getElementById('jhdk-rail')), bar: !!(d && d.getElementById('jhdk-bar')),
                            sw: d && d.getElementById('jhcs') ? d.getElementById('jhcs').innerText : '', url: location.pathname }; }""")
                        if win and win["rail"] and win["sw"]:
                            break
                    r.log("menu -> second chart window: %s" % json.dumps(win))
                    if not (win and "s=SPY" in (win["src"] or "") and win["rail"] and win["bar"] and win["url"].endswith("/chart.html")):
                        problems.append("menu did not open the second chart window with its tool bars: %s" % json.dumps(win))
                    page.wait_for_timeout(5000)
                    shots["m7-second-window"] = page.screenshot(type="jpeg", quality=62)
                    fr = page.frame_locator("#jh-second iframe")
                    try:
                        fr.locator("#jhcs > button").click(timeout=10000)
                        page.wait_for_timeout(400)
                        fr.locator("#jhcs-m [data-go=main]").click(timeout=10000)
                        page.wait_for_timeout(1200)
                    except Exception as e:  # noqa: BLE001
                        problems.append("menu inside the second chart window: %s" % str(e)[:160])
                    shut = page.evaluate("() => { const o = document.getElementById('jh-second'); return !!o && !o.classList.contains('on'); }")
                    r.log("Main chart inside the window closes it: %s" % shut)
                    if not shut:
                        problems.append("Main chart inside the second chart window did not close it")
                    # a bare main chart opens the second chart window when that was the last pick
                    page.evaluate("() => localStorage.setItem('jh-chart-layout', 'pro')")
                    page.goto(BASE + "/chart.html", wait_until="domcontentloaded", timeout=90000)
                    auto = False
                    for _ in range(45):
                        page.wait_for_timeout(1000)
                        auto = page.evaluate("() => { const o = document.getElementById('jh-second'); return !!o && o.classList.contains('on'); }")
                        if auto:
                            break
                    r.log("bare /chart.html with the second chart picked -> window open %s, page %s" % (auto, page.url))
                    if not auto or "chart-pro" in page.url:
                        problems.append("bare main chart did not open the second chart window: %s %s" % (auto, page.url))
                    page.evaluate("() => localStorage.setItem('jh-chart-layout', 'main')")
                r.log("main script errors: %s" % errs[:6])
                ctx.close()

                # ---------------------------------------------------------------- second chart, desktop
                ctx = br.new_context(viewport={"width": 1600, "height": 900}, user_agent=UA)
                ctx.add_init_script("try { sessionStorage.setItem('jh-autohide-session', '0'); } catch (e) {}")
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:200]))
                if wait_live(page, r, "/chart-pro.html?s=SPY", "() => !!document.getElementById('jhdk-rail') && !!(window.JHDrawKit && JHDrawKit.handle()) && !!(window.JHChartSwitch && JHChartSwitch.go) && getComputedStyle(document.getElementById('jhdk-bar')).position === 'sticky'", "second chart"):
                    f = page.evaluate(PRO_FACTS)
                    r.log("pro facts: %s" % json.dumps(f))
                    if not (f["rail"] and f["railBtns"] >= 15 and f["bar"] and f["quick"] >= 10 and f["handle"] and f["sw"] and f["search"]):
                        problems.append("second chart bars: %s" % json.dumps(f)[:300])
                    if f["bar"] and f["bar"][1] + f["bar"][3] > 900:
                        problems.append("second chart bottom bar is below the window: %s" % f["bar"])
                    shots["p1-full"] = page.screenshot(type="jpeg", quality=62)
                    # draw a trend line with the mouse
                    svg = page.evaluate("() => { const b = document.querySelector('.jhdk-svg').getBoundingClientRect(); return [b.x, b.y, b.width, b.height]; }")
                    x0, y0, w, h = svg
                    page.evaluate("() => JHDrawKit.setTool('trend')")
                    page.mouse.click(x0 + w * 0.35, y0 + h * 0.70)
                    page.wait_for_timeout(250)
                    page.mouse.click(x0 + w * 0.70, y0 + h * 0.30)
                    page.wait_for_timeout(500)
                    # a Fib retracement and a long position placed on real bars through the kit
                    placed = page.evaluate("""() => { const H = JHDrawKit.handle(), d = H.series.data(), n = d.length;
                      const t = i => { const x = d[Math.max(0, n + i)].time; return typeof x === 'number' ? x : Date.parse((typeof x === 'string' ? x : x.year + '-' + String(x.month).padStart(2, '0') + '-' + String(x.day).padStart(2, '0')) + 'T00:00:00Z') / 1000; };
                      const c = i => { const b = d[Math.max(0, n + i)]; return b.close != null ? b.close : b.value; };
                      let lo = Infinity, hi = -Infinity, il = 0, ih = 0;
                      for (let i = -120; i < 0; i++) { const v = c(i); if (v < lo) { lo = v; il = i; } if (v > hi) { hi = v; ih = i; } }
                      JHDrawKit.add({ k: 'fib', pts: [{ t: t(il), p: lo }, { t: t(ih), p: hi }] });
                      JHDrawKit.add({ k: 'longp', pts: [{ t: t(-30), p: c(-30) }, { t: t(-5), p: c(-30) * 1.08 }] });
                      return { n, lo, hi, list: JHDrawKit.list() }; }""")
                    r.log("placed: %s" % json.dumps(placed)[:800])
                    kinds = [d["kind"] for d in placed["list"]]
                    if not ("trend" in kinds and "fib" in kinds and "longp" in kinds):
                        problems.append("drawings: %s" % kinds)
                    page.wait_for_timeout(800)
                    shots["p2-drawn"] = page.screenshot(type="jpeg", quality=66)
                    svgtext = page.evaluate("() => document.querySelector('.jhdk-svg').innerHTML.length")
                    r.log("svg markup length %d" % svgtext)
                    # open a group's list from the left bar
                    page.evaluate("() => { const b = document.querySelector('#jhdk-rail [data-grp=fib]'); b && b.dispatchEvent(new MouseEvent('contextmenu', { bubbles: true })); }")
                    page.wait_for_timeout(500)
                    shots["p3-fib-list"] = page.screenshot(type="jpeg", quality=72, clip={"x": 0, "y": 150, "width": 700, "height": 600})
                    page.keyboard.press("Escape")
                    shots["p4-bottom"] = page.screenshot(type="jpeg", quality=75, clip={"x": 0, "y": 780, "width": 1600, "height": 120})
                    # the drawings come back after a reload (kept per symbol)
                    page.reload(wait_until="domcontentloaded")
                    page.wait_for_timeout(15000)
                    after = page.evaluate("() => window.JHDrawKit ? JHDrawKit.list().map(d => d.kind) : null")
                    r.log("after reload: %s" % after)
                    if not after or len(after) < 3:
                        problems.append("drawings not kept after reload: %s" % after)
                    # the menu and the search
                    page.click("#jhcs > button")
                    page.wait_for_timeout(500)
                    shots["p5-menu"] = page.screenshot(type="jpeg", quality=72, clip={"x": 700, "y": 0, "width": 900, "height": 320})
                    page.keyboard.press("Escape")
                    page.click("#search-input")
                    page.wait_for_timeout(2500)
                    page.keyboard.type("BTBT", delay=60)
                    page.wait_for_timeout(7000)
                    open_ = page.evaluate("() => !!(document.getElementById('jhus') && document.getElementById('jhus').classList.contains('on'))")
                    r.log("second chart search dialog open: %s" % open_)
                    if not open_:
                        problems.append("second chart search did not open the dialog")
                    shots["p6-search"] = page.screenshot(type="jpeg", quality=66)
                    # pick NVDA from the dialog: it loads on the second chart
                    page.keyboard.press("Control+a")
                    page.keyboard.type("NVDA", delay=60)
                    page.wait_for_timeout(5000)
                    page.keyboard.press("Enter")
                    page.wait_for_timeout(9000)
                    act = page.evaluate("() => { try { return State.activeTicker; } catch (e) { return null; } }")
                    r.log("after picking NVDA: active %s, url %s" % (act, page.url))
                    if act != "NVDA":
                        problems.append("pick did not load on the second chart: %s" % act)
                    shots["p7-nvda"] = page.screenshot(type="jpeg", quality=62)
                    page.evaluate("() => JHDrawKit.clear && JHDrawKit.clear()")
                r.log("pro script errors: %s" % errs[:6])
                ctx.close()

                # ---------------------------------------------------------------- phone
                for label, path in (("phone-main", "/chart.html?s=SPY"), ("phone-pro", "/chart-pro.html?s=SPY")):
                    ctx = br.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2, is_mobile=True, has_touch=True)
                    page = ctx.new_page()
                    perr = []
                    page.on("pageerror", lambda e, perr=perr: perr.append(str(e)[:200]))
                    page.goto(BASE + path + "&nocache=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                    page.wait_for_timeout(15000)
                    shots[label] = page.screenshot(type="jpeg", quality=55)
                    r.log("%s errors: %s" % (label, perr[:4]))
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
        r.ok("chart tool bars proof: %d problem(s)" % len(problems))


if __name__ == "__main__":
    main()

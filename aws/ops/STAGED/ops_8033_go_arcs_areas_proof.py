#!/usr/bin/env python3
"""ops 8033 - live proof, second pass: a command run inside GO's window on the chart opens in that window (8032 found it
replaced the whole chart page), GO on a phone, and the new chart tools (Khalid 2026-12-16 18:09 UTC): Rounding top /
Rounding bottom arcs and Resistance area / Support area, as drawing tools on both charts and as indicators on the main chart.
Read-only: a headless browser with its own storage opens justhodl.ai pages, draws in that browser only, takes screenshots.
"""
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_8033_go_arcs_areas_proof"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131 Safari/537.36"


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

                # ------------------------------------------------ main chart: GO command opens inside GO's window
                ctx = br.new_context(viewport={"width": 1600, "height": 900}, user_agent=UA)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:200]))
                ready = "() => !!(window.JHArcAreas && window.jhArcDraw && window.jhSrAreasSvg) && !!(window.jhBbGo && jhBbGo.openGo) && (window.INDS || []).some(i => i.id === 'resarea')"
                if P.wait_live(page, r, "/chart.html?s=SPY", ready, "chart with arcs"):
                    page.wait_for_timeout(5000)
                    page.evaluate("() => jhOpenWorkspace('go')")
                    page.wait_for_timeout(6000)
                    try:
                        fr = page.frame_locator("#ws-overlay iframe")
                        fr.locator("#q").fill("REPO")
                        fr.locator("#q").press("Enter")
                    except Exception as e:  # noqa: BLE001
                        r.log("typing in GO: %s" % str(e)[:200])
                    page.wait_for_timeout(6000)
                    after = page.evaluate("""() => { const o = document.getElementById('ws-overlay');
                      return { url: location.pathname, ov: !!o, cls: o && o.className, full: o && o.getAttribute('data-full'), src: o && (o.querySelector('iframe') || {}).src || '',
                        head: o && (o.querySelector('.wshd span') || {}).textContent, recent: localStorage.getItem('jh_go_recent_cmd') }; }""")
                    r.log("REPO inside GO: %s" % json.dumps(after)[:500])
                    if after["url"] != "/chart.html" or not after["ov"] or "/repo.html" not in (after["src"] or ""):
                        problems.append("REPO inside GO did not open in the chart's window: %s" % json.dumps(after)[:300])
                    if after.get("full") == "go":
                        problems.append("the repo page kept GO's full screen mark")
                    if not after.get("recent") or "REPO" not in after["recent"]:
                        problems.append("REPO was not remembered as a recent command")
                    shots["chart-go-repo"] = page.screenshot(type="jpeg", quality=55)
                    page.evaluate("() => { const x = document.getElementById('wsx'); if (x) x.click(); }")
                    page.wait_for_timeout(800)

                    # -------------------------------------------- Rounding top drawn with three clicks
                    page.evaluate("() => { try { jhSetLayout && jhSetLayout(1); } catch (e) {} }")
                    box = page.evaluate("() => { const b = document.getElementById('chart').getBoundingClientRect(); return [b.x, b.y, b.width, b.height]; }")
                    r.log("chart box %s" % box)
                    ok = page.evaluate("() => jhSetTool('rtop')")
                    r.log("tool rtop: %s" % ok)
                    bx, by, bw, bh = box
                    for fx, fy in ((0.52, 0.62), (0.66, 0.18), (0.80, 0.62)):
                        page.mouse.click(bx + bw * fx, by + bh * fy)
                        page.wait_for_timeout(350)
                    page.wait_for_timeout(800)
                    arc = page.evaluate("""() => { const s = document.getElementById('draw'); const t = s ? s.textContent : '';
                      return { has: /Rounding top/.test(t), text: (t.match(/Rounding top[^\\n]{0,80}/) || [''])[0], broke: /Broke down/.test(t),
                        path: !!(s && [...s.querySelectorAll('path')].some(p => / A[0-9.]+ [0-9.]+ 0 0 1 /.test(p.getAttribute('d') || ''))) }; }""")
                    r.log("main chart rounding top: %s" % json.dumps(arc))
                    if not arc["has"] or not arc["path"]:
                        problems.append("main chart: the rounding top was not drawn: %s" % json.dumps(arc))
                    shots["main-rounding-top"] = page.screenshot(type="jpeg", quality=60)

                    # -------------------------------------------- Resistance area hand-drawn (2 clicks)
                    page.evaluate("() => jhSetTool('resz')")
                    page.mouse.click(bx + bw * 0.30, by + bh * 0.30)
                    page.wait_for_timeout(300)
                    page.mouse.click(bx + bw * 0.36, by + bh * 0.36)
                    page.wait_for_timeout(800)
                    hz = page.evaluate("() => { const t = (document.getElementById('draw') || {}).textContent || ''; return (t.match(/Resistance area[^\\n]{0,70}/) || [''])[0]; }")
                    r.log("hand-drawn resistance area: %r" % hz)
                    if not hz:
                        problems.append("main chart: the hand-drawn resistance area is missing")

                    # -------------------------------------------- indicators
                    page.evaluate("() => { jhToggleIndicator('resarea', true); jhToggleIndicator('suparea', true); }")
                    page.wait_for_timeout(5000)
                    ind = page.evaluate("""() => { const t = (document.getElementById('patov') || {}).textContent || '';
                      const L = window.JHArcAreas.last || {}; const f = z => z.map(q => [+q.lo.toFixed(2), +q.hi.toFixed(2), q.touches]);
                      return { res: /Resistance area/.test(t), sup: /Support area/.test(t), close: L.close, rz: f(L.res || []), sz: f(L.sup || []),
                        menu: !!document.body.innerHTML.match(/Resistance area/) }; }""")
                    r.log("indicators: %s" % json.dumps(ind))
                    if not ind["res"] or not ind["sup"]:
                        problems.append("main chart: the area indicators did not draw: %s" % json.dumps(ind)[:300])
                    for z in ind.get("rz") or []:
                        if ind.get("close") and z[1] < ind["close"]:
                            problems.append("a resistance area sits below the close: %s" % z)
                    for z in ind.get("sz") or []:
                        if ind.get("close") and z[0] > ind["close"]:
                            problems.append("a support area sits above the close: %s" % z)
                    shots["main-areas"] = page.screenshot(type="jpeg", quality=60)
                    # weekly, like his photo
                    page.evaluate("() => { try { jhSetTf('1w'); } catch (e) {} }")
                    page.wait_for_timeout(9000)
                    wk = page.evaluate("() => { const L = window.JHArcAreas.last || {}; return { close: L.close, res: (L.res || []).length, sup: (L.sup || []).length, draw: /Rounding top/.test((document.getElementById('draw') || {}).textContent || '') }; }")
                    r.log("weekly: %s" % json.dumps(wk))
                    shots["main-weekly"] = page.screenshot(type="jpeg", quality=60)
                r.log("chart script errors: %s" % errs[:5])
                ctx.close()

                # ------------------------------------------------ second chart
                ctx = br.new_context(viewport={"width": 1600, "height": 900}, user_agent=UA)
                page = ctx.new_page()
                perr = []
                page.on("pageerror", lambda e, perr=perr: perr.append(str(e)[:200]))
                if P.wait_live(page, r, "/chart-pro.html?s=SPY", "() => !!(window.JHDrawKit && JHDrawKit.TOOLS.rtop && window.JHArcAreas) && !!document.querySelector('svg.jhdk-svg')", "second chart", tries=10):
                    page.wait_for_timeout(5000)
                    sb = page.evaluate("() => { const b = document.querySelector('svg.jhdk-svg').getBoundingClientRect(); return [b.x, b.y, b.width, b.height]; }")
                    r.log("second chart layer %s" % sb)
                    sx, sy, sw, sh = sb
                    page.evaluate("() => JHDrawKit.setTool('rtop')")
                    for fx, fy in ((0.50, 0.65), (0.65, 0.20), (0.80, 0.65)):
                        page.mouse.click(sx + sw * fx, sy + sh * fy)
                        page.wait_for_timeout(350)
                    page.evaluate("() => JHDrawKit.setTool('supz')")
                    page.mouse.click(sx + sw * 0.25, sy + sh * 0.78)
                    page.wait_for_timeout(300)
                    page.mouse.click(sx + sw * 0.30, sy + sh * 0.84)
                    page.wait_for_timeout(1000)
                    k = page.evaluate("() => { const t = document.querySelector('svg.jhdk-svg').textContent; return { list: JHDrawKit.list().map(d => d.kind), top: (t.match(/Rounding top[^\\n]{0,70}/) || [''])[0], sup: (t.match(/Support area[^\\n]{0,70}/) || [''])[0] }; }")
                    r.log("second chart: %s" % json.dumps(k))
                    if "rtop" not in k["list"] or not k["top"]:
                        problems.append("second chart: rounding top missing: %s" % json.dumps(k)[:300])
                    if "supz" not in k["list"] or not k["sup"]:
                        problems.append("second chart: support area missing: %s" % json.dumps(k)[:300])
                    shots["second-chart-tools"] = page.screenshot(type="jpeg", quality=60)
                r.log("second chart errors: %s" % perr[:5])
                ctx.close()

                # ------------------------------------------------ GO wording and phone
                ctx = br.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, is_mobile=True, has_touch=True, device_scale_factor=2)
                page = ctx.new_page()
                page.goto(BASE + "/bb-go.html?nocache=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                page.wait_for_timeout(9000)
                pf = page.evaluate(P.GO_FACTS)
                old = page.evaluate("() => (document.body.innerText.match(/Bloomberg\\s*(<GO>|GO)\\b[^\\n]{0,40}/) || [''])[0]")
                r.log("phone GO: %s; old name text: %r" % (json.dumps(pf)[:500], old))
                if old:
                    problems.append("GO still says the old name: %s" % old)
                if not pf["x"] or pf["x"][0] + pf["x"][2] > 390 or not pf["xTop"] or not all(pf["cover"]):
                    problems.append("phone: GO's X or full screen wrong: %s %s" % (pf["x"], pf["cover"]))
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
        r.ok("GO, arcs and areas proof: %d problem(s)" % len(problems))


if __name__ == "__main__":
    main()

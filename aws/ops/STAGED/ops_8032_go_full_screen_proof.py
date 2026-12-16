#!/usr/bin/env python3
"""ops 8032 - live proof of GO renamed, GO full screen with one X, and the new GO keys
(Khalid, 2026-12-16 17:43-17:46 UTC: "change the Bloomberg Go name to just GO", "the Go engine should always open full screen and
have the mark to close it", "think of other features like go that would make my system versatile and easy to use").
Read-only: opens bb-go.html, a normal page and chart.html on justhodl.ai in a headless browser (its own storage only), checks GO
fills the window above the site's bars, the X and Esc close it, Ctrl+G opens GO, "?" shows the shortcut sheet, GO lists recent
pages and commands; rechecks the second chart's bottom bar; screenshots at desktop and phone size. Writes nothing but this report.
"""
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_8032_go_full_screen_proof"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131 Safari/537.36"

GO_FACTS = """() => { const g = id => document.getElementById(id);
  const r = e => { if (!e) return null; const b = e.getBoundingClientRect(); return [Math.round(b.x), Math.round(b.y), Math.round(b.width), Math.round(b.height)]; };
  const W = innerWidth, H = innerHeight, x = g('go-x');
  const top = (px, py) => { const e = document.elementFromPoint(px, py); return e ? (e.id || e.className || e.tagName) : null; };
  const inGo = (px, py) => { const e = document.elementFromPoint(px, py); return !!(e && (e.closest('#gofs') || e.closest('#go-x'))); };
  return { title: document.title, h1: (document.querySelector('h1') || {}).textContent, bloomberg: /Bloomberg/.test(document.title + ' ' + document.body.innerText),
    vw: [W, H], gofs: r(g('gofs')), x: r(x), xText: x ? x.textContent : null, xTop: x ? document.elementFromPoint(x.getBoundingClientRect().x + 10, x.getBoundingClientRect().y + 10) === x : false,
    cover: [inGo(5, 5), inGo(5, H - 5), inGo(W - 5, H - 5), inGo(W / 2, H / 2)], corner: top(5, 5),
    recent: (g('recent') || {}).innerText || '', keys: !!window.jhGoKeys, fns: document.querySelectorAll('.fn[data-fn]').length }; }"""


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
        page.wait_for_timeout(10000)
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

                # ---------------------------------------------------------------- GO page, desktop
                ctx = br.new_context(viewport={"width": 1600, "height": 900}, user_agent=UA)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:200]))
                if wait_live(page, r, "/bb-go.html", "() => !!document.getElementById('go-x') && !!document.getElementById('recent') && !!window.jhGoKeys", "GO page"):
                    page.wait_for_timeout(3000)
                    f = page.evaluate(GO_FACTS)
                    r.log("GO page: %s" % json.dumps(f)[:900])
                    if f["h1"] != "GO" or f["bloomberg"] or not f["title"].startswith("GO "):
                        problems.append("GO page still shows the old name: %s / %s" % (f["h1"], f["title"]))
                    if not all(f["cover"]) or not f["gofs"] or f["gofs"][2] < 1590 or f["gofs"][3] < 890:
                        problems.append("GO does not fill the window: %s %s" % (f["gofs"], f["cover"]))
                    if not f["x"] or not f["xTop"] or f["x"][2] < 36:
                        problems.append("GO's X is missing or covered: %s" % f["x"])
                    shots["go-page"] = page.screenshot(type="jpeg", quality=60)

                    # from a normal page: recent page, "?" sheet, Ctrl+G, the X goes back
                    page.goto(BASE + "/liquidity.html?nocache=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                    page.wait_for_timeout(9000)
                    keys = page.evaluate("() => !!window.jhGoKeys")
                    r.log("liquidity page has GO keys: %s; recent pages %s" % (keys, page.evaluate("() => localStorage.getItem('jh_go_recent_pg')")))
                    if not keys:
                        problems.append("GO keys did not load on a normal page")
                    page.mouse.click(800, 600)
                    page.keyboard.press("Shift+Slash")
                    page.wait_for_timeout(800)
                    n = page.evaluate("() => { const s = document.getElementById('jgk'); return s ? s.querySelectorAll('kbd').length : 0; }")
                    r.log("? sheet rows: %s" % n)
                    if n < 20:
                        problems.append("the ? shortcut sheet did not open (%s rows)" % n)
                    shots["shortcuts"] = page.screenshot(type="jpeg", quality=60)
                    page.keyboard.press("Escape")
                    page.wait_for_timeout(400)
                    if page.evaluate("() => !!document.getElementById('jgk')"):
                        problems.append("Esc did not close the shortcut sheet")
                    page.keyboard.press("Control+g")
                    try:
                        page.wait_for_url("**/bb-go.html**", timeout=20000)
                    except Exception:  # noqa: BLE001
                        pass
                    page.wait_for_timeout(5000)
                    r.log("after Ctrl+G: %s" % page.url)
                    if "/bb-go.html" not in page.url:
                        problems.append("Ctrl+G did not open GO from a page: %s" % page.url)
                    else:
                        g2 = page.evaluate(GO_FACTS)
                        r.log("GO recent: %r" % g2["recent"][:300])
                        if "Liquidity" not in g2["recent"]:
                            problems.append("GO does not list the recent page")
                        shots["go-recent"] = page.screenshot(type="jpeg", quality=60)
                        page.click("#go-x")
                        page.wait_for_timeout(6000)
                        r.log("after X: %s" % page.url)
                        if "/liquidity.html" not in page.url:
                            problems.append("GO's X did not go back to the page it was opened from: %s" % page.url)
                r.log("GO page script errors: %s" % errs[:5])
                ctx.close()

                # ---------------------------------------------------------------- chart: GO full screen window
                ctx = br.new_context(viewport={"width": 1600, "height": 900}, user_agent=UA)
                ctx.add_init_script("try { sessionStorage.setItem('jh-autohide-session', '0'); } catch (e) {}")
                page = ctx.new_page()
                cerr = []
                page.on("pageerror", lambda e, cerr=cerr: cerr.append(str(e)[:200]))
                if wait_live(page, r, "/chart.html?s=SPY", "() => !!(window.jhBbGo && jhBbGo.openGo) && !!window.jhGoKeys && !!document.getElementById('btn-go')", "chart"):
                    page.wait_for_timeout(4000)
                    page.evaluate("() => { const g = document.getElementById('goyell'); if (g) g.value = ''; document.getElementById('btn-go').click(); }")
                    page.wait_for_timeout(7000)
                    cf = page.evaluate("""() => { const o = document.getElementById('ws-overlay'); const b = o && o.querySelector('.wsbox'); const x = document.getElementById('wsx');
                      const rr = e => { if (!e) return null; const q = e.getBoundingClientRect(); return [Math.round(q.x), Math.round(q.y), Math.round(q.width), Math.round(q.height)]; };
                      const f = o && o.querySelector('iframe'); let h1 = null; try { h1 = f.contentDocument.querySelector('h1').textContent; } catch (e) {}
                      return { cls: o ? o.className : null, full: o ? o.getAttribute('data-full') : null, box: rr(b), x: rr(x), head: (o && o.querySelector('.wshd span') || {}).textContent, h1: h1,
                        frameX: (() => { try { const d = f.contentDocument; return getComputedStyle(d.getElementById('go-x')).display; } catch (e) { return null; } })() }; }""")
                    r.log("chart GO window: %s" % json.dumps(cf))
                    if cf["full"] != "go" or not cf["box"] or cf["box"][2] < 1590 or cf["box"][3] < 890:
                        problems.append("GO on the chart is not full screen: %s" % json.dumps(cf))
                    if not cf["x"] or cf["x"][2] < 36 or cf["head"] != "GO":
                        problems.append("GO window X or name wrong: %s" % json.dumps(cf))
                    shots["chart-go"] = page.screenshot(type="jpeg", quality=60)
                    page.keyboard.press("Escape")
                    page.wait_for_timeout(800)
                    if page.evaluate("() => document.getElementById('ws-overlay').className") != "":
                        problems.append("Esc did not close GO on the chart")
                    page.mouse.click(700, 400)
                    page.keyboard.press("Control+g")
                    page.wait_for_timeout(2500)
                    full = page.evaluate("() => document.getElementById('ws-overlay').getAttribute('data-full')")
                    r.log("chart Ctrl+G -> %s" % full)
                    if full != "go":
                        problems.append("Ctrl+G did not open GO on the chart")
                    page.wait_for_timeout(5000)
                    # run a command inside GO's window: it is remembered as a recent command
                    try:
                        fr = page.frame_locator("#ws-overlay iframe")
                        fr.locator("#q").fill("REPO")
                        fr.locator("#q").press("Enter")
                        page.wait_for_timeout(5000)
                    except Exception as e:  # noqa: BLE001
                        r.log("typing in GO: %s" % str(e)[:200])
                    rc = page.evaluate("() => localStorage.getItem('jh_go_recent_cmd')")
                    after = page.evaluate("() => { const o = document.getElementById('ws-overlay'); return { cls: o.className, full: o.getAttribute('data-full'), src: (o.querySelector('iframe') || {}).src || '' }; }")
                    r.log("after REPO in GO: %s; recent %s" % (json.dumps(after), rc))
                    if not rc or "REPO" not in rc:
                        problems.append("a command run in GO was not remembered")
                    if after.get("full") == "go":
                        problems.append("a page opened from GO kept GO's full screen mark")
                    page.evaluate("() => { const x = document.getElementById('wsx'); if (x) x.click(); }")
                    page.wait_for_timeout(600)
                r.log("chart script errors: %s" % cerr[:5])
                ctx.close()

                # ---------------------------------------------------------------- second chart bottom bar recheck
                ctx = br.new_context(viewport={"width": 1600, "height": 900}, user_agent=UA)
                page = ctx.new_page()
                if wait_live(page, r, "/chart-pro.html?s=SPY", "() => !!document.getElementById('jhdk-bar') && !!(window.JHDrawKit && JHDrawKit.pinBar)", "second chart", tries=6):
                    page.wait_for_timeout(7000)
                    bf = page.evaluate("""() => { const b = document.getElementById('jhdk-bar'); const q = b.getBoundingClientRect();
                      return { bar: [Math.round(q.x), Math.round(q.y), Math.round(q.width), Math.round(q.height)], fix: b.classList.contains('fix'), vh: innerHeight,
                        kit: Object.keys(window.JHDrawKit || {}).join(',') }; }""")
                    r.log("second chart bar: %s" % json.dumps(bf))
                    if bf["bar"][1] + bf["bar"][3] > bf["vh"] + 2:
                        problems.append("second chart's bottom bar is below the window: %s" % json.dumps(bf))
                    shots["second-chart"] = page.screenshot(type="jpeg", quality=55)
                else:
                    r.log("second chart kit keys: %s" % page.evaluate("() => Object.keys(window.JHDrawKit || {}).join(',') + ' | ' + Array.from(document.scripts).map(s => s.src).filter(s => /draw-kit|pro-dock/.test(s)).join(' ')"))
                ctx.close()

                # ---------------------------------------------------------------- phone
                ctx = br.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, is_mobile=True, has_touch=True, device_scale_factor=2)
                page = ctx.new_page()
                perr = []
                page.on("pageerror", lambda e, perr=perr: perr.append(str(e)[:200]))
                page.goto(BASE + "/bb-go.html?nocache=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                page.wait_for_timeout(9000)
                pf = page.evaluate(GO_FACTS)
                r.log("phone GO: %s" % json.dumps(pf)[:600])
                if not pf["x"] or pf["x"][0] + pf["x"][2] > 390 or not pf["xTop"] or not all(pf["cover"]):
                    problems.append("phone: GO's X or full screen wrong: %s %s" % (pf["x"], pf["cover"]))
                shots["phone-go"] = page.screenshot(type="jpeg", quality=55)
                r.log("phone errors: %s" % perr[:4])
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
        r.ok("GO full screen proof: %d problem(s)" % len(problems))


if __name__ == "__main__":
    main()

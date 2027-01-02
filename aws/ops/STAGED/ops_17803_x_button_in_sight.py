#!/usr/bin/env python3
"""ops 17803 - the named Post to X button, his view with the chart and the list of his posts, live at his laptop's window size and at
phone width, and the phone app's own screens (Khalid Jan 1 00:04 UTC: "I should have the option to post charts directly on x and chat
about them. I dont see that feature").  Every address of X is answered here on the runner: nothing reaches X, nothing can be posted.
Pictures show open data only. Reads only; prints no keys."""
from pathlib import Path
import base64
import importlib.util
import json
import os
import re
import subprocess
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
NAME, BASE = "ops_17803_x_button_in_sight", "https://justhodl.ai"
AT = """() => { const b = document.getElementById('jhpx-btn'); if (!b) return null; const r = b.getBoundingClientRect(), e = document.elementFromPoint(r.left + r.width / 2, r.top + r.height / 2); return { text: b.innerText.trim(), cls: b.className, x: Math.round(r.left), y: Math.round(r.top), w: Math.round(r.width), h: Math.round(r.height), top: !!(e && b.contains(e)), over: e && !b.contains(e) ? (e.id || e.className || e.tagName) + '' : '' }; }"""
WIN = """() => { const x = document.getElementById('jhpx'); return x && { ready: x.getAttribute('data-ready'), stop: x.getAttribute('data-stop'), img: !!x.querySelector('img'), view: !!x.querySelector('#jhpx-v'), under: (x.querySelector('#jhpx-c') || {}).value, text: x.innerText.slice(0, 500), off: [...x.querySelectorAll('.a button')].map(b => [b.innerText, b.disabled]) }; }"""
VIEW = "Are layoffs still low enough? What do you see?"


def main():
    from ops_report import report
    import door_browser as D
    spec = importlib.util.spec_from_file_location("a", next((ROOT / "aws/ops/STAGED").glob("ops_6846_*.py")))
    A = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(A)
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:1200])
            if not ok:
                fails.append(t)
            return ok
        plain = lambda t: re.sub(r"\?v=[\w.-]+|\s+", "", t)  # noqa: E731
        for f in ("jh-post-x.js", "jh-x-desk.js", "jh-tool-cats.js"):
            with urllib.request.urlopen(urllib.request.Request("%s/%s?n=%d" % (BASE, f, time.time()), headers={"User-Agent": "Mozilla/5.0 jh-ops"}), timeout=60) as x:
                got = x.read().decode()
                check(plain(got) == plain((ROOT / f).read_text(encoding="utf-8")) if f != "jh-tool-cats.js" else '"t-x", label: "Post to X"' in got, "the site serves %s as it is in the repository" % f)

        def until(page, js, secs=40):
            end = time.time() + secs
            while time.time() < end:
                try:
                    v = page.evaluate(js)
                except Exception:
                    v = None
                if v:
                    return v
                page.wait_for_timeout(500)
            return None
        with A.ensure_playwright(r.log)() as p:
            browser = A.launch(p, r.log)
            for label, vp, scale in (("desktop", {"width": 1536, "height": 730}, 1.25), ("phone", {"width": 390, "height": 844}, 2)):
                ph = label == "phone"
                ctx = browser.new_context(viewport=vp, device_scale_factor=scale, has_touch=ph, is_mobile=ph)
                ctx.add_cookies([D.cookie()])
                ctx.grant_permissions(["clipboard-read", "clipboard-write"], origin=BASE)
                ctx.route("**/*", D.as_the_app())
                asked = []

                def x(route):
                    asked.append(route.request.url)
                    route.fulfill(status=200, content_type="text/html", body="<title>X stand-in</title>")
                ctx.route("https://x.com/**", x)
                ctx.route("https://www.tradingview.com/**", x)
                page, errs = ctx.new_page(), []
                page.on("pageerror", lambda e: errs.append(str(e)[:200]))

                def snap(k, q=62):
                    shots["%s-%s" % (label, k)] = page.screenshot(type="jpeg", quality=q)

                def window():
                    return until(page, "() => { const x = document.getElementById('jhpx'); return x && (x.getAttribute('data-stop') || x.getAttribute('data-ready')); }", 25) and page.evaluate(WIN)
                for sym in ("fred:UNRATE", "lib:coinmetrics/btc.PriceUSD", "NVDA", "BTC-USD"):
                    key = re.sub(r"\W+", "-", sym)
                    page.goto("about:blank")
                    page.goto("%s/chart.html#s=%s&tf=1D" % (BASE, sym), wait_until="domcontentloaded")
                    until(page, "() => { const b = document.getElementById('jhpx-btn'); return b && b.className === 'line'; }", 45)
                    page.wait_for_timeout(6000)
                    at = page.evaluate(AT)
                    check(at and "Post to X" in at["text"] and at["top"] and at["w"] > 60, "%s: %s: the chart shows the named button, in sight and free: %s" % (label, sym, at))
                    if sym.startswith(("fred", "lib")):
                        snap("chart-" + key)
                    elif at:
                        page.screenshot(type="jpeg", quality=60, clip={"x": 0, "y": max(0, at["y"] - 14), "width": vp["width"], "height": 46}, path="/tmp/c.jpg")
                        shots["%s-line-%s" % (label, key)] = Path("/tmp/c.jpg").read_bytes()
                    try:
                        page.click("#jhpx-btn", timeout=6000)
                    except Exception as e:
                        check(False, "%s: %s: the button can be pressed: %s" % (label, sym, str(e)[-300:]))
                        continue
                    st = window()
                    r.log("%s %s -> %s" % (label, sym, json.dumps(st)))
                    if not check(st and st["view"], "%s: %s: the window asks for his view" % (label, sym)):
                        continue
                    n0 = len(asked)
                    page.fill("#jhpx-v", VIEW)
                    if sym.startswith(("fred", "lib")):
                        check(st["ready"] == "1" and st["img"] and "Source:" in (st["under"] or ""), "%s: %s: a picture, and its source under his view" % (label, sym))
                        snap("window-" + key)
                    else:
                        check(st["stop"] and not st["img"] and "TradingView" in (st["under"] or ""), "%s: %s: no picture of licensed prices, TradingView's way instead" % (label, sym))
                        shots["%s-window-%s" % (label, key)] = page.locator("#jhpx .w").screenshot(type="jpeg", quality=62)
                        page.click("#jhpx [data-tv]")
                        page.wait_for_timeout(700)
                    go = page.locator("#jhpx [data-go]")
                    check(go.count() and go.is_enabled(), "%s: %s: X can be opened" % (label, sym))
                    if go.count() and go.is_enabled():
                        go.click()
                        page.wait_for_timeout(1500)
                        new = asked[n0:]
                        check(any(u.startswith("https://x.com/intent/tweet?text=Are%20layoffs") or u.startswith("https://x.com/intent/tweet?text=Are+layoffs") for u in new), "%s: %s: X's own post window opens with his view: %s" % (label, sym, new))
                        check(page.locator("#jhpx .sent").count() == 1, "%s: %s: the window says where the replies will be" % (label, sym))
                        if sym == "fred:UNRATE" and not ph:
                            kinds = page.evaluate("async () => { try { return (await navigator.clipboard.read()).map(i => i.types.join()).join(); } catch (e) { return String(e); } }")
                            check("image/png" in kinds, "desktop: the picture is on the clipboard (%s)" % kinds)
                            snap("sent")
                    for q in ctx.pages[1:]:
                        q.close()
                # pages: in the corner, in sight from the start and after a scroll
                for name in ("auctions.html", "plumbing.html", "fed-buying.html", "investor-styles.html", "opportunity-finder.html", "crypto-desk.html", "portfolio-engine.html", "sharadar.html"):
                    page.goto("%s/%s" % (BASE, name), wait_until="domcontentloaded")
                    private = name in ("portfolio-engine.html", "sharadar.html")
                    b = until(page, "() => !!document.getElementById('jhpx-btn')", 12 if private else 30)
                    if private:
                        check(not b and page.evaluate("() => !!window.JHPostX"), "%s: %s has no Post button" % (label, name))
                        continue
                    page.wait_for_timeout(6500)
                    a = page.evaluate(AT)
                    page.evaluate("() => scrollTo(0, 900)")
                    page.wait_for_timeout(700)
                    z = page.evaluate(AT)
                    check(a and z and a["top"] and z["top"] and z["y"] < vp["height"] - 30, "%s: %s: the button is in the corner, also after a scroll: %s %s" % (label, name, a, z))
                    if name in ("auctions.html", "crypto-desk.html"):
                        snap("page-" + name.split(".")[0], 55)
                    if name == "auctions.html" and not ph:
                        box = page.evaluate("() => { for (const s of document.querySelectorAll('svg,canvas')) { const r = s.getBoundingClientRect(); if (r.width > 380 && r.height > 160 && r.top > 60 && r.bottom < innerHeight + 200) return [r.left + r.width / 2, Math.min(innerHeight - 40, r.top + r.height / 2)]; } return null; }")
                        if check(box, "desktop: auctions: a chart to put the mouse on"):
                            page.mouse.move(box[0], box[1])
                            page.wait_for_timeout(600)
                            check(page.locator("#jhpx-chip").count() == 1, "desktop: a chart under the mouse shows its own Post to X")
                            snap("mouse-on-chart", 55)
                # the ready charts open the window by themselves
                page.goto("about:blank")
                page.goto(BASE + "/chart.html?post=1#s=fred:DGS10", wait_until="domcontentloaded")
                st = until(page, "() => !!document.getElementById('jhpx')", 50) and window()
                check(st and st["ready"] == "1" and "DGS10" in (st["under"] or ""), "%s: a ready chart opens with its window: %s" % (label, st and st["under"]))
                # his posts
                page.goto(BASE + "/x-desk.html", wait_until="domcontentloaded")
                check(until(page, "() => document.documentElement.getAttribute('data-xd-ready') === '1'"), label + ": the X page is ready")
                n = page.locator("#xd-posts .xd-p").count()
                check(n >= 1, "%s: what was sent is on the list (%d)" % (label, n))
                page.fill("#xd-name", "@someone")
                page.click("#xd-me button")
                n0 = len(asked)
                if n:
                    page.locator("#xd-posts .xd-p button.p").first.click()
                    page.wait_for_timeout(1200)
                page.locator("#xd-chat button.p").click()
                page.wait_for_timeout(1200)
                new = asked[n0:]
                check(len(new) == 2 and "from%3Asomeone" in new[0] and "layoffs" in new[0] and new[1] == "https://x.com/notifications/mentions", "%s: a post is found again, and the replies to him open: %s" % (label, new))
                for q in ctx.pages[1:]:
                    q.close()
                page.evaluate("() => scrollTo(0, 0)")
                page.wait_for_timeout(600)
                snap("x-page")
                page.evaluate("() => document.getElementById('s-mine').scrollIntoView()")
                page.wait_for_timeout(500)
                snap("your-posts")
                wide = page.evaluate("() => document.documentElement.scrollWidth - innerWidth")
                check(wide <= 1, "%s: the X page fits the width (%s)" % (label, wide))
                r.log("%s script errors %s" % (label, errs[:8]))
                ctx.close()
            # ---- the phone app's own screens, as the phone's shell serves them ----
            M = ROOT / "mobile"
            subprocess.run(["npm", "ci", "--no-audit", "--no-fund"], cwd=M, check=True, stdout=subprocess.DEVNULL, timeout=240)
            subprocess.run(["node", "scripts/build.mjs"], cwd=M, check=True, stdout=subprocess.DEVNULL, timeout=120)
            dev = subprocess.Popen(["node", "scripts/dev.mjs"], cwd=M, env={**os.environ, "JH_COOKIE": D.cookie_value(), "JH_APP": D.APP, "JH_PEOPLE": "1"}, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            try:
                time.sleep(3)
                ctx = browser.new_context(viewport={"width": 412, "height": 892}, device_scale_factor=2, is_mobile=True, has_touch=True, timezone_id="America/Chicago")
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e: errs.append(str(e)[:200]))
                page.goto("http://127.0.0.1:8866/")
                until(page, "() => !!window.__jhsay && !!window.__jhup", 15)
                page.evaluate("() => { localStorage.setItem('jh:me', JSON.stringify({ email: 'owner@example.com', role: 'owner' })); window.__jhsay('room', { top: 30, bottom: 48, keys: 0 }); }")
                page.reload()
                until(page, "() => !!window.__go", 15)
                page.evaluate("() => window.__jhsay('room', { top: 30, bottom: 48, keys: 0 })")
                page.wait_for_timeout(5000)
                pill = page.locator(".tab.on .xpill")
                if check(pill.count() == 1, "phone app: the first screen has Post with the X mark"):
                    top = page.locator(".tab.on .top").bounding_box()
                    shots["app-today"] = page.screenshot(type="jpeg", quality=62, clip={"x": 0, "y": 0, "width": 412, "height": round(top["y"] + top["height"] + 6)})
                    pill.tap()
                    until(page, "() => document.querySelectorAll('.rp').length > 5", 30)
                    page.wait_for_timeout(1200)
                    shots["app-ready"] = page.screenshot(type="jpeg", quality=62)
                    page.locator(".rp").first.tap()
                    until(page, "() => !!document.querySelector('.sheet img.shot')", 15)
                    page.wait_for_timeout(900)
                    shots["app-post"] = page.screenshot(type="jpeg", quality=62)
                    page.locator(".sheet .btn.x").tap()
                    page.wait_for_timeout(600)
                    sent = page.evaluate("() => (window.__shared || []).slice(-1)[0]")
                    check(sent and sent["bytes"] > 20000, "phone app: the picture and words go to the phone's share list: %s" % sent)
                page.evaluate("() => { localStorage.setItem('jh:sharePane', '\"sent\"'); localStorage.setItem('jh:sym', '\"BTC-USD\"'); }")
                page.reload()
                until(page, "() => !!window.__go", 15)
                page.evaluate("() => { window.__jhsay('room', { top: 30, bottom: 48, keys: 0 }); window.__go('share'); }")
                page.wait_for_timeout(2000)
                shots["app-my-posts"] = page.screenshot(type="jpeg", quality=62)
                check(page.locator(".xq").count() >= 1, "phone app: what was sent is under My posts")
                page.evaluate("() => window.__go('chart')")
                page.wait_for_timeout(6000)
                k = page.locator(".kit .xp")
                if check(k.count() == 1 and "Post to X" in k.inner_text(), "phone app: the chart's button says Post to X"):
                    bb = k.bounding_box()
                    shots["app-chart-row"] = page.screenshot(type="jpeg", quality=70, clip={"x": 0, "y": bb["y"] - 60, "width": 412, "height": min(892 - bb["y"] + 60, 150)})
                    k.tap()
                    page.wait_for_timeout(2500)
                    t = page.evaluate("() => (document.querySelector('.sheet') || {}).innerText || ''")
                    check("Post to X" in t and "Post to the feed" in t, "phone app: the chart's sheet offers X first, the feed below: %r" % t[:300])
                    b2 = page.locator(".sheet .btn.x")
                    if b2.count():
                        b2.scroll_into_view_if_needed()
                        page.wait_for_timeout(400)
                        q = page.locator(".sheet textarea").first.bounding_box()
                        shots["app-chart-sheet"] = page.screenshot(type="jpeg", quality=62, clip={"x": 0, "y": max(0, q["y"] - 60), "width": 412, "height": min(892 - max(0, q["y"] - 60), 420)})
                r.log("phone app script errors %s" % errs[:8])
                ctx.close()
            except Exception as e:  # the site's own checks above still get their report
                check(False, "phone app screens: " + str(e)[-600:])
            finally:
                dev.terminate()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            r.lines += [b64[i:i + 3000] for i in range(0, len(b64), 3000)]
            r.lines.append("SHOT-END -->")
        r.log("failed: %d" % len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

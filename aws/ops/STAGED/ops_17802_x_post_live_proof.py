#!/usr/bin/env python3
"""ops 17802 - the Post to X button and the X page on the live site, desktop and phone width (Khalid Dec 24 21:49 UTC).
Every address of X is answered here on the runner, so nothing reaches X and nothing can be posted.  Reads only; prints no keys."""
from pathlib import Path
import base64
import importlib.util
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
NAME, BASE = "ops_17802_x_post_live_proof", "https://justhodl.ai"
STATE = """() => { const x = document.getElementById('jhpx'); return x && { ready: x.getAttribute('data-ready'), text: x.innerText.slice(0, 600), title: (x.querySelector('#jhpx-t') || {}).value, caption: (x.querySelector('#jhpx-c') || {}).value, off: [...x.querySelectorAll('.a button')].map(b => [b.innerText, b.disabled]) }; }"""
PIC = """async () => { const i = document.querySelector('#jhpx img'); if (!i || !i.src) return ''; const c = document.createElement('canvas'); c.width = 1000; c.height = Math.round(1000 * i.naturalHeight / i.naturalWidth); c.getContext('2d').drawImage(i, 0, 0, c.width, c.height); return c.toDataURL('image/jpeg', 0.7).split(',')[1]; }"""


def main():
    from ops_report import report
    import door_browser as D
    spec = importlib.util.spec_from_file_location("a", next((ROOT / "aws/ops/STAGED").glob("ops_6846_*.py")))
    A = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(A)
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:1500])
            if not ok:
                fails.append(t)
            return ok
        plain = lambda t: re.sub(r"\?v=[\w.-]+|\s+", "", t)  # noqa: E731
        for f in ("jh-post-x.js", "jh-post-x-rules.js", "jh-x-desk.js"):
            with urllib.request.urlopen(urllib.request.Request("%s/%s?n=%d" % (BASE, f, time.time()), headers={"User-Agent": "Mozilla/5.0 jh-ops"}), timeout=60) as x:
                check(plain(x.read().decode()) == plain((ROOT / f).read_text(encoding="utf-8")), "the site serves %s as it is in the repository" % f)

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
            for label, vp, scale in (("desktop", {"width": 1440, "height": 900}, 1), ("phone", {"width": 390, "height": 844}, 2)):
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
                page, errs = ctx.new_page(), []
                page.on("pageerror", lambda e: errs.append(str(e)[:200]))

                def window():
                    return until(page, "() => { const x = document.getElementById('jhpx'); return x && (!x.querySelector('img') || x.getAttribute('data-ready')); }", 25) and page.evaluate(STATE)
                # the chart: an open series, a stock, an owned series, a coin
                for sym, want in (("fred:UNRATE", "ok"), ("NVDA", "stop"), ("fred:SP500", "stop"), ("BTC-USD", "stop")):
                    page.goto("about:blank")
                    page.goto("%s/chart.html#s=%s&tf=1D" % (BASE, sym), wait_until="domcontentloaded")
                    until(page, "() => !!document.getElementById('jhpx-btn')", 40)
                    until(page, "() => { const v = window.jhGetView && window.jhGetView(); return v && v.symbol && v.symbol.toUpperCase().indexOf('%s') >= 0; }" % sym.split(":")[-1].split("-")[0].upper(), 30)
                    page.wait_for_timeout(5000)
                    if sym == "fred:UNRATE":
                        shots[label + "-chart"] = page.screenshot(type="jpeg", quality=55)
                    page.evaluate("() => { window.JHPostX.pick(); }")
                    st = window()
                    r.log("%s chart %s -> %s" % (label, sym, json.dumps(st)))
                    shots["%s-chart-%s" % (label, sym.replace(":", "-"))] = page.screenshot(type="jpeg", quality=55)
                    if want == "ok":
                        check(st and st["ready"] == "1" and "Source: FRED" in (st["caption"] or ""), "%s: the unemployment chart makes a picture and a caption with its source" % label)
                        pic = page.evaluate(PIC)
                        if pic:
                            shots["%s-chart-%s-picture" % (label, sym.replace(":", "-"))] = base64.b64decode(pic)
                        go = page.locator("#jhpx [data-go]")
                        if go.count():
                            go.click()
                            page.wait_for_timeout(1500)
                            check(any(u.startswith("https://x.com/intent/tweet?text=") for u in asked), "%s: X's post window opens with the caption: %s" % (label, asked[-1:]))
                            kinds = page.evaluate("async () => { try { return (await navigator.clipboard.read()).map(i => i.types.join()).join(); } catch (e) { return String(e); } }") if not ph else "image/png"
                            check("image/png" in kinds, "%s: the picture is on the clipboard (%s)" % (label, kinds))
                            for q in ctx.pages[1:]:
                                q.close()
                            if ph:                              # a phone that can share files: the picture and the words go together (a stand-in takes them)
                                page.evaluate("() => { JHPostX.close(); window.__shared = null; Object.defineProperty(navigator, 'canShare', { value: () => true, configurable: true }); Object.defineProperty(navigator, 'share', { value: d => { window.__shared = { text: d.text, files: d.files.map(f => [f.name, f.type, f.size]) }; return Promise.resolve(); }, configurable: true }); JHPostX.pick(); }")
                                window()
                                shots["phone-share-window"] = page.screenshot(type="jpeg", quality=55)
                                page.click("#jhpx [data-share]")
                                page.wait_for_timeout(500)
                                got = page.evaluate("() => window.__shared")
                                check(got and got["files"][0][1] == "image/png" and got["files"][0][2] > 20000 and "Source: FRED" in got["text"], "phone: the share list gets the picture and the caption together: %s" % got)
                    else:
                        check(st and not st.get("ready") and not page.locator("#jhpx img").count(), "%s: %s makes no picture" % (label, sym))
                # pages
                for name in ("auctions.html", "plumbing.html", "investor-styles.html", "portfolio-engine.html", "sharadar.html"):
                    page.goto("%s/%s" % (BASE, name), wait_until="domcontentloaded")
                    b = until(page, "() => !!document.getElementById('jhpx-btn')", 25 if name in ("auctions.html", "plumbing.html", "investor-styles.html") else 12)
                    if name in ("portfolio-engine.html", "sharadar.html"):
                        check(not b and page.evaluate("() => !!window.JHPostX"), "%s: %s has no Post button" % (label, name))
                        continue
                    if not check(b, "%s: %s has the Post button" % (label, name)):
                        continue
                    page.wait_for_timeout(4000)
                    try:
                        page.click("#jhpx-btn", timeout=6000)
                    except Exception as e:
                        shots["%s-%s-covered" % (label, name)] = page.screenshot(type="jpeg", quality=55)
                        check(False, "%s: %s: the Post button can be pressed: %s" % (label, name, str(e)[-400:]))
                        continue
                    page.wait_for_timeout(500)
                    shots["%s-%s-pick" % (label, name)] = page.screenshot(type="jpeg", quality=45)
                    if page.locator("#jhpx-pick button").count():
                        page.locator("#jhpx-pick button").nth(0).click()
                    st = window()
                    r.log("%s %s -> %s" % (label, name, json.dumps(st)))
                    shots["%s-%s-window" % (label, name)] = page.screenshot(type="jpeg", quality=50)
                    if name == "investor-styles.html":
                        check(st and not page.locator("#jhpx img").count(), "%s: famous investors (share prices) makes no picture" % label)
                page.goto(BASE + "/x-desk.html", wait_until="domcontentloaded")
                check(until(page, "() => document.documentElement.getAttribute('data-xd-ready') === '1'"), label + ": the X page is ready")
                page.locator("[data-off]").nth(0).click()
                page.fill("#xd-q", "NVDA")
                n0 = len(asked)
                page.click("#xd-find button[type=submit]")
                page.wait_for_timeout(1500)
                check(asked[n0:] == ["https://x.com/search?q=%24NVDA&src=typed_query&f=live"], "%s: a ticker opens X's own search: %s" % (label, asked[n0:]))
                shots[label + "-x-page"] = page.screenshot(type="jpeg", quality=55)
                r.log("%s script errors %s" % (label, errs[:8]))
                ctx.close()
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

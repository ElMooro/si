#!/usr/bin/env python3
"""ops 17801 - the Post to X button and the X page drawn on the runner from the repository's own files and the live documents, before
the site build (Khalid Dec 24 21:49 UTC).  Every address of X is answered here on the runner, so nothing reaches X and nothing can be
posted.  Changes nothing; prints no keys."""
from pathlib import Path
import base64
import gzip
import http.server
import importlib.util
import json
import sys
import threading

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_17801_x_post_preview"
BASE = "http://127.0.0.1:8765"
STATE = """() => { const x = document.getElementById('jhpx'); return x && { ready: x.getAttribute('data-ready'), text: x.innerText.slice(0, 700), title: (x.querySelector('#jhpx-t') || {}).value, caption: (x.querySelector('#jhpx-c') || {}).value, off: [...x.querySelectorAll('.a button')].map(b => [b.innerText, b.disabled]) }; }"""
PIC = """async () => { const i = document.querySelector('#jhpx img'); if (!i || !i.src) return ''; const b = await (await fetch(i.src)).blob(); const c = await createImageBitmap(b); const k = document.createElement('canvas'); k.width = 1000; k.height = Math.round(1000 * c.height / c.width); k.getContext('2d').drawImage(c, 0, 0, k.width, k.height); return k.toDataURL('image/jpeg', 0.7).split(',')[1]; }"""


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")

    class H(http.server.SimpleHTTPRequestHandler):
        def __init__(self, *a, **k):
            super().__init__(*a, directory=str(ROOT), **k)

        def do_GET(self):
            p = self.path.split("?")[0]
            if not p.startswith("/data/"):
                return super().do_GET()
            try:
                b = s3.get_object(Bucket="justhodl-dashboard-live", Key=p[1:])["Body"].read()
                b = gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
                self.send_response(200)
            except Exception:
                b = b"{}"
                self.send_response(404)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b)

        def log_message(self, *a):
            pass
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 8765), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    spec = importlib.util.spec_from_file_location("a", next((ROOT / "aws/ops/STAGED").glob("ops_6846_*.py")))
    A = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(A)
    with report(NAME) as r:
        shots = {}
        with A.ensure_playwright(r.log)() as p:
            browser = A.launch(p, r.log)
            for label, vp, scale in (("desktop", {"width": 1440, "height": 900}, 1), ("phone", {"width": 390, "height": 844}, 2)):
                ctx = browser.new_context(viewport=vp, device_scale_factor=scale, has_touch=label == "phone", is_mobile=label == "phone")
                ctx.grant_permissions(["clipboard-read", "clipboard-write"], origin=BASE)
                asked = []

                def x(route):
                    asked.append(route.request.url)
                    route.fulfill(status=200, content_type="text/html", body="<title>X stand-in</title>")
                ctx.route("https://x.com/**", x)
                page, errs = ctx.new_page(), []
                page.on("pageerror", lambda e: errs.append(str(e)[:200]))
                for name in ("fed-buying.html", "auctions.html", "plumbing.html", "repo.html", "world-curves.html", "portfolio-engine.html"):
                    try:
                        page.goto(BASE + "/" + name, wait_until="domcontentloaded")
                        page.wait_for_timeout(9000)
                        has = page.evaluate("() => { const b = document.getElementById('jhpx-btn'), q = b && b.getBoundingClientRect(); return b && [b.className, b.parentElement.id, Math.round(q.left), Math.round(q.top), Math.round(q.width), Math.round(q.height)]; }")
                        r.log("%s %s button %s errors %s" % (label, name, has, errs[-2:]))
                        if not has:
                            continue
                        page.click("#jhpx-btn")
                        page.wait_for_timeout(500)
                        n = page.locator("#jhpx-pick button").count()
                        names = page.evaluate("() => [...document.querySelectorAll('#jhpx-pick button')].map(b => b.getAttribute('aria-label')).slice(0, 30)")
                        r.log("  to pick %d %s" % (n, json.dumps(names)))
                        shots["%s-%s-pick" % (label, name)] = page.screenshot(type="jpeg", quality=50)
                        for i in ([0, 2] if n > 2 else [0] if n else [None]):
                            if i is not None:
                                if page.locator("#jhpx-pick").count() == 0:
                                    page.click("#jhpx-btn")
                                    page.wait_for_timeout(300)
                                page.locator("#jhpx-pick button").nth(i).click()
                            page.wait_for_timeout(2500)
                            st = page.evaluate(STATE)
                            r.log("  chart %s -> %s" % (i, json.dumps(st)))
                            if not st:
                                continue
                            shots["%s-%s-%s-window" % (label, name, i)] = page.screenshot(type="jpeg", quality=55)
                            pic = page.evaluate(PIC) if st.get("ready") == "1" else ""
                            if pic and label == "desktop":
                                shots["%s-%s-%s-picture" % (label, name, i)] = base64.b64decode(pic)
                            go = page.locator("#jhpx [data-go]")
                            if go.count() and go.is_enabled():
                                before = len(asked)
                                go.click()
                                page.wait_for_timeout(1500)
                                kinds = page.evaluate("async () => { try { return (await navigator.clipboard.read()).map(i => i.types); } catch (e) { return String(e); } }") if label == "desktop" else ""
                                r.log("  handed over: X address %s, clipboard %s" % (asked[before:], json.dumps(kinds)))
                                for q in ctx.pages[1:]:
                                    q.close()
                                page.bring_to_front()
                            page.keyboard.press("Escape")
                            page.wait_for_timeout(200)
                    except Exception as e:
                        r.log("  %s %s stopped: %s" % (label, name, str(e)[:300]))
                page.goto(BASE + "/x-desk.html", wait_until="domcontentloaded")
                page.wait_for_timeout(5000)
                shots[label + "-x-empty"] = page.screenshot(type="jpeg", quality=60)
                page.locator("[data-off]").nth(0).click()
                page.locator("[data-off]").nth(0).click()
                for t in ("https://x.com/i/lists/1234567", "repo market", "@CFTC", "https://example.com"):
                    page.fill("#xd-new", t)
                    page.click("#xd-add button")
                r.log("%s x-desk said %r, list %s" % (label, page.inner_text("#xd-say"), page.evaluate("() => localStorage.getItem('jh_xdesk')")))
                page.fill("#xd-q", "NVDA")
                page.wait_for_timeout(300)
                shots[label + "-x-list"] = page.screenshot(type="jpeg", quality=60, full_page=True)
                n0 = len(asked)
                page.click("#xd-find button[type=submit]")
                page.wait_for_timeout(1000)
                page.locator("#xd-mine button").nth(1).click()
                page.wait_for_timeout(1000)
                page.locator("#xd-list button").nth(0).click()
                page.wait_for_timeout(1000)
                r.log("%s x-desk opened %s; wide %s; errors %s" % (label, json.dumps(asked[n0:]), page.evaluate("() => document.documentElement.scrollWidth - document.documentElement.clientWidth"), errs))
                ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            r.lines += [b64[i:i + 3000] for i in range(0, len(b64), 3000)]
            r.lines.append("SHOT-END -->")


if __name__ == "__main__":
    main()

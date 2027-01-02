#!/usr/bin/env python3
"""ops 7433 - read-only browser check of the engine-data section (Khalid, 2026-12-11: "check all data generated be
engine is viewable and available in engine feont page bcs a lot of it isnt").
Opens a sample of live pages in headless Chrome and checks that each one listed in jh-engine-pages.js gains an
"Engine data" section with one entry per document, that the first document opens and shows its values, and that no
page script error comes from the kit. Screenshots go to the private ops bucket. GET only; writes blocked.
7433: the two desks whose page navigated during 7431; logs every navigation and waits for the page to settle."""
from pathlib import Path
import json
import re
import subprocess
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report

SITE = "https://justhodl.ai/"
PRIVATE = "justhodl-ops-private-857687956942"
SHOTS = "ops/7433-engine-data"
PAGES = ["strong.html", "wyckoff-desk.html"]


def poll(page, js, arg=None, timeout=45.0):
    """Playwright's wait_for_function is refused by the site's content policy (7430), so poll with evaluate."""
    import time
    end = time.time() + timeout
    while True:
        try:
            if page.evaluate(js, arg):
                return True
        except Exception:
            pass
        if time.time() > end:
            return False
        page.wait_for_timeout(500)


def main():
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    fails = []
    with report("ops_7433_engine_data_browser_check") as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1200])
            if not ok:
                fails.append(text)
        r.heading("7433 - engine data on every engine page: live pages in a browser")
        p = subprocess.run([sys.executable, "-m", "pip", "install", "-q", "playwright==1.49.1"], capture_output=True, text=True)
        r.log("pip install playwright rc=%s %s" % (p.returncode, (p.stderr or "")[-300:]))
        from playwright.sync_api import sync_playwright
        src = urllib.request.urlopen(urllib.request.Request(SITE + "jh-engine-pages.js?v=7433", headers={"User-Agent": "JustHodl-Ops/1.0", "Cache-Control": "no-cache"}), timeout=30).read().decode()
        M = json.loads(re.search(r"var M = (\{.*\});\n", src).group(1))
        check(len(M) > 300, "live jh-engine-pages.js lists %d pages" % len(M))
        with sync_playwright() as pw:
            exe = next((x for x in ("/usr/bin/google-chrome", "/usr/bin/google-chrome-stable") if Path(x).exists()), None)
            if not exe:
                subprocess.run([sys.executable, "-m", "playwright", "install", "chromium"], capture_output=True, timeout=300)
            browser = pw.chromium.launch(executable_path=exe, headless=True)
            for name in PAGES:
                route = name + "index.html" if name.endswith("/") else name
                want = len(M.get(route, []))
                r.section("%s (%d documents in the map)" % (name, want))
                ctx = browser.new_context(viewport={"width": 1440, "height": 1000})
                ctx.route("**/*", lambda rt: rt.abort() if rt.request.method not in ("GET", "HEAD", "OPTIONS") else rt.continue_())
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e: errs.append(str(e)[:240]))
                navs = []
                page.on("framenavigated", lambda f: navs.append(f.url) if f == page.main_frame else None)
                try:
                    resp = page.goto(SITE + name + "?v=7433", wait_until="load", timeout=90000)
                    page.wait_for_timeout(8000)
                    r.log("navigations: %s; now at %s" % (navs, page.url))
                    check(resp is not None and resp.status == 200, "%s loads (HTTP %s)" % (name, resp and resp.status))
                    if not poll(page, "(n)=>document.querySelectorAll('[data-jed=\"auto\"] .jed-doc').length>=n", want):
                        r.log("section did not reach %d documents in 45 s" % want)
                    got = page.evaluate("()=>{const h=document.querySelector('[data-jed=\"auto\"]');return h?{docs:h.querySelectorAll('.jed-doc').length,head:(h.querySelector('.jed-h')||h).textContent.trim().slice(0,240),sheet:!!h.closest('.jed-modal'),jump:!!document.querySelector('.jed-jump')}:null}")
                    r.log("section: %s" % got)
                    check(got is not None and got["docs"] == want, "%s: Engine data section has %s of %d documents" % (name, got and got["docs"], want))
                    if got and got["docs"]:
                        if got["sheet"]:
                            page.click(".jed-jump")
                        page.evaluate("()=>{const d=document.querySelector('[data-jed=\"auto\"] .jed-doc');d.scrollIntoView();d.querySelector('summary').click();}")
                        if not poll(page, "()=>{const d=document.querySelector('[data-jed=\"auto\"] .jed-doc');return d&&d.open&&d.querySelectorAll('.jed-blk,.jed-cell,.jed-kv,.jed-msg a').length>0}", None, 60):
                            r.log("first document did not finish loading in 60 s")
                        first = page.evaluate("()=>{const d=document.querySelector('[data-jed=\"auto\"] .jed-doc');return {open:d.open,summary:d.querySelector('summary').textContent.trim().slice(0,200),blocks:d.querySelectorAll('.jed-blk').length,cells:d.querySelectorAll('.jed-cell,.jed-kv > *').length,msg:(d.querySelector('.jed-msg')||{}).textContent||''}}")
                        r.log("first document: %s" % first)
                        check(first["open"] and (first["blocks"] > 0 or first["cells"] > 0 or "too large" in first["msg"]),
                              "%s: the first document opens and shows its values" % name)
                        png = page.screenshot(full_page=False)
                        key = "%s/%s.png" % (SHOTS, route.replace("/", "_"))
                        s3.put_object(Bucket=PRIVATE, Key=key, Body=png, ContentType="image/png", ServerSideEncryption="AES256")
                        r.log("screenshot s3://%s/%s" % (PRIVATE, key))
                    kit = [e for e in errs if "jed" in e.lower() or "JHEngine" in e]
                    r.log("page errors (%d): %s" % (len(errs), errs[:4]))
                    check(not kit, "%s: no script error from the engine-data kit" % name)
                except Exception as e:
                    check(False, "%s: %s" % (name, str(e)[:300]))
                ctx.close()
            browser.close()
        (r.ok if not fails else r.fail)("clean" if not fails else "%d check(s) failed" % len(fails))
    if fails:
        sys.exit(1)
    return 0


if __name__ == "__main__":
    main()

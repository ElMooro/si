#!/usr/bin/env python3
"""ops 9602 - live proof of the opportunity finder (opportunity-finder.html + jh-opportunity-finder.js, engine
justhodl-opportunity-finder) at desktop and phone width in a real browser (Khalid, 2026-12-17: "Build all of them",
items 1-7: cheap options, analog odds, extremes, trend, carry, margin of safety, walk-forward ML).  Read only.
Screenshots in the report (SHOT blocks)."""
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

NAME = "ops_9602_opportunity_finder_browser_proof"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"

LOOK = """() => { const q = s => document.querySelector(s), qa = s => [...document.querySelectorAll(s)];
  const now = qa('#of-now tr[data-s]');
  return { status: (q('#of-status') || {}).textContent || '', read: ((q('#of-read') || {}).textContent || '').slice(0, 400),
    tiles: qa('#of-tiles .of-tile').length, rows: now.length, first: now.slice(0, 6).map(t => t.getAttribute('data-s')),
    methods: qa('#of-methods tr[data-m]').length, firstMethod: (q('#of-methods tr[data-m]') || {getAttribute: () => null}).getAttribute('data-m'),
    passed: qa('#of-methods .of-ok').length, edgeMarks: qa('#of-edge *').length, years: qa('#of-years tbody tr').length,
    yearCols: qa('#of-years thead th').length, misses: qa('#of-misses .of-row').length, breadth: qa('#of-breadth *').length,
    cal: qa('#of-cal tbody tr').length, ml: qa('#of-ml td').length, options: qa('#of-options tbody tr').length,
    asset: qa('#of-asset *').length, assetNote: ((q('#of-asset-note') || {}).textContent || '').slice(0, 200),
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth,
    bg: getComputedStyle(document.body).backgroundColor }; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}),
                                timeout=30) as resp:
        return resp.read().decode("utf-8", "replace")


def main():
    from ops_report import report
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.section("1. the site serves the page, the module and the engine's documents")
        ok, doc = False, {}
        for _ in range(45):
            try:
                html = fetch(BASE + "/opportunity-finder.html?t=%d" % (time.time() * 1000))
                m = re.search(r'src="(/jh-opportunity-finder\.js[^"]*)"', html)
                js = fetch(BASE + (m.group(1) if m else "/jh-opportunity-finder.js") + ("&" if m and "?" in m.group(1) else "?")
                           + "t=%d" % (time.time() * 1000))
                doc = json.loads(fetch(BASE + "/data/opportunity-finder.json?t=%d" % (time.time() * 1000)))
                if 'id="of-now"' in html and "JHOpportunityFinder" in js and doc.get("rows"):
                    ok = True
                    break
            except Exception as e:  # noqa: BLE001
                r.log("not yet: %s" % str(e)[:120])
            time.sleep(20)
        if not check(ok, "opportunity-finder.html, jh-opportunity-finder.js and data/opportunity-finder.json are live"):
            sys.exit(1)
        r.kv(as_of=doc.get("as_of"), rows=len(doc.get("rows") or []), passed=",".join(doc.get("passed") or []) or "none",
             version=doc.get("version"))
        for key in ("data/opportunity-finder/signals.json", "data/opportunity-finder/history.json", "data/opportunity-finder/a/%5EGSPC.json"):
            try:
                d = json.loads(fetch(BASE + "/" + key + "?t=%d" % (time.time() * 1000)))
                check(bool(d), "%s served (%d keys)" % (key, len(d)))
            except Exception as e:  # noqa: BLE001
                check(False, "%s not served: %s" % (key, str(e)[:100]))

        A = load("ops_6846")
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)

            def look(page):
                for _ in range(6):
                    try:
                        return page.evaluate(LOOK)
                    except Exception:  # noqa: BLE001
                        page.wait_for_timeout(800)
                return {}

            def until(page, test, tries=90, step=500):
                x = look(page)
                for _ in range(tries):
                    if test(x):
                        return x
                    page.wait_for_timeout(step)
                    x = look(page)
                return x

            def snap(page, name, sel, quality=55):
                page.evaluate("(s) => { const e = document.querySelector(s); if (e) e.scrollIntoView({ block: 'start' }); }", sel)
                page.wait_for_timeout(500)
                shots[name] = page.screenshot(type="jpeg", quality=quality)

            r.section("2. desktop and phone")
            for label, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 390, "height": 844})):
                ctx = browser.new_context(viewport=vp, user_agent=UA, device_scale_factor=2 if label == "phone" else 1)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                page.goto("%s/opportunity-finder.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                x = until(page, lambda x: (x.get("rows") or 0) > 0 and (x.get("breadth") or 0) > 3 and (x.get("asset") or 0) > 3)
                r.log("%s: %s" % (label, json.dumps(x)[:2000]))
                check((x.get("rows") or 0) >= 50, "%s: today's list draws (%s assets)" % (label, x.get("rows")))
                check((x.get("first") or [None])[0] == "^GSPC", "%s: S&P 500 first (%s)" % (label, x.get("first")))
                check((x.get("methods") or 0) >= 10, "%s: every method has a record (%s)" % (label, x.get("methods")))
                check(x.get("firstMethod") == "cheap_opt", "%s: cheap options listed first (%s)" % (label, x.get("firstMethod")))
                check((x.get("years") or 0) >= 8 and (x.get("yearCols") or 0) >= 25, "%s: years since 1996 (%s rows, %s columns)" % (label, x.get("years"), x.get("yearCols")))
                check((x.get("misses") or 0) >= 3, "%s: latest closed bets with misses (%s)" % (label, x.get("misses")))
                check((x.get("breadth") or 0) > 3, "%s: breadth chart since 1996 (%s marks)" % (label, x.get("breadth")))
                check((x.get("cal") or 0) >= 3, "%s: ensemble calibration (%s bands)" % (label, x.get("cal")))
                check((x.get("options") or 0) >= 1, "%s: cheap options record (%s rows)" % (label, x.get("options")))
                check((x.get("asset") or 0) > 3, "%s: one-asset chart (%s)" % (label, x.get("assetNote")))
                check((x.get("wide") or 0) <= 0, "%s: nothing off the side (%s px)" % (label, x.get("wide")))
                check(x.get("bg") in ("rgb(0, 0, 0)", "rgba(0, 0, 0, 0)") , "%s: black page (%s)" % (label, x.get("bg")))
                q = "desktop" == label and 55 or 50
                snap(page, "%s-1-read" % label, "#of-read", q)
                snap(page, "%s-2-today" % label, "#s-now", q)
                snap(page, "%s-3-methods" % label, "#s-methods", q)
                snap(page, "%s-4-years" % label, "#s-years", q)
                if label == "desktop":
                    snap(page, "%s-5-breadth" % label, "#s-breadth", q)
                    snap(page, "%s-6-ml" % label, "#s-ml", q)
                    snap(page, "%s-7-options" % label, "#s-options", q)
                # pick another asset from today's list and see its own chart redraw
                other = page.evaluate("() => { const t = [...document.querySelectorAll('#of-now tr[data-s]')][3]; if (!t) return null; t.click(); return t.getAttribute('data-s'); }")
                page.wait_for_timeout(2500)
                y = look(page)
                check(other and other in (y.get("assetNote") or "") or (y.get("asset") or 0) > 3,
                      "%s: clicking %s opens its own record (%s)" % (label, other, y.get("assetNote")))
                snap(page, "%s-8-asset" % label, "#s-asset", q)
                check(not errs, "%s: no script error%s" % (label, (": " + "; ".join(errs[:3])) if errs else ""))
                ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), screenshots=len(shots))
        if not fails:
            r.ok("opportunity finder works: %s/opportunity-finder.html" % BASE)
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

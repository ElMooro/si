#!/usr/bin/env python3
"""ops 8782 - live proof of "Earnings calls: listen live" (jh-earnings-calls.js) on earnings.html and
earnings-season.html, desktop and phone width, in a real browser (Khalid, 2026-12-16: "Do we have a way to listening
to earnings call live? If we do add to the engine earnings").  Read only.  Screenshots in the report (SHOT blocks)."""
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

NAME = "ops_8782_earnings_calls_browser_proof"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"

LOOK = """() => { const h = document.getElementById('ecl'); if (!h) return {};
  const rows = [...h.querySelectorAll('.ecl-row[data-ecl-t]')];
  const notLive = rows.filter(x => x.getAttribute('data-ecl-status') !== 'live');
  return { ready: h.getAttribute('data-ecl-ready'), rows: rows.length,
    first: rows.slice(0, 6).map(x => x.getAttribute('data-ecl-t') + ':' + x.getAttribute('data-ecl-status') + (x.querySelector('.ecl-sp') ? ':sp' : '')),
    firstNotLiveSp: !!(notLive[0] && notLive[0].querySelector('.ecl-sp')),
    links: [...h.querySelectorAll('.ecl-act a')].slice(0, 8).map(a => a.textContent.trim() + ' ' + a.getAttribute('href')),
    nLinks: h.querySelectorAll('.ecl-act a').length, live: h.querySelectorAll('[data-ecl-live]').length,
    cards: h.querySelectorAll('.ecl-card').length, chipOn: (h.querySelector('.ecl-chip.on') || {}).textContent,
    times: [...h.querySelectorAll('.ecl-time b')].slice(0, 6).map(b => b.textContent),
    top: (h.getBoundingClientRect().top + scrollY) | 0,
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""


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

        r.section("1. the site serves the pages with the module")
        ok = False
        for _ in range(45):
            try:
                a = fetch(BASE + "/earnings.html?t=%d" % (time.time() * 1000))
                b = fetch(BASE + "/earnings-season.html?t=%d" % (time.time() * 1000))
                m = re.search(r'src="(/jh-earnings-calls\.js[^"]*)"', a)
                js = fetch(BASE + (m.group(1) if m else "/jh-earnings-calls.js") + ("&" if m and "?" in m.group(1) else "?")
                           + "t=%d" % (time.time() * 1000))
                if 'id="ecl"' in a and 'id="ecl"' in b and "jhEarningsCalls" in js:
                    ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(ok, "earnings.html and earnings-season.html carry the listen live section"):
            sys.exit(1)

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

            def until(page, test, tries=80, step=500):
                x = look(page)
                for _ in range(tries):
                    if test(x):
                        return x
                    page.wait_for_timeout(step)
                    x = look(page)
                return x

            def snap(page, name, quality=55):
                page.evaluate("() => { const e = document.getElementById('ecl'); if (e) e.scrollIntoView({ block: 'start' }); }")
                page.wait_for_timeout(600)
                shots[name] = page.screenshot(type="jpeg", quality=quality)

            r.section("2. desktop and phone")
            for label, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 390, "height": 844})):
                for pg in ("earnings.html", "earnings-season.html"):
                    ctx = browser.new_context(viewport=vp, user_agent=UA, device_scale_factor=2 if label == "phone" else 1)
                    page = ctx.new_page()
                    errs = []
                    page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                    page.goto("%s/%s?nocache=%d" % (BASE, pg, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                    x = until(page, lambda x: x.get("ready") == "1")
                    r.log("%s %s first view: %s" % (label, pg, json.dumps(x)[:1500]))
                    tag = "%s-%s" % (label, pg.replace(".html", ""))
                    snap(page, "%s-1-first-view" % tag, 55 if label == "desktop" else 50)
                    page.evaluate("() => { const b = document.querySelector('#ecl [data-ecl-view=\"all\"]'); if (b) b.click(); }")
                    page.wait_for_timeout(500)
                    y = look(page)
                    r.log("%s %s next 2 weeks: %s" % (label, pg, json.dumps(y)[:1500]))
                    check(y.get("ready") == "1" and (y.get("rows") or 0) >= 5, "%s %s: the call list draws (%s rows)" % (label, pg, y.get("rows")))
                    check(y.get("firstNotLiveSp"), "%s %s: S&P 500 members first (%s)" % (label, pg, y.get("first")))
                    check((y.get("nLinks") or 0) >= 5, "%s %s: webcast links (%s)" % (label, pg, y.get("nLinks")))
                    check(all(t.endswith(" CT") or t == "Not set yet" for t in y.get("times") or []) and y.get("times"),
                          "%s %s: times in Chicago time (%s)" % (label, pg, y.get("times")))
                    check((y.get("wide") or 0) <= 0, "%s %s: nothing off the side (%s px)" % (label, pg, y.get("wide")))
                    snap(page, "%s-2-next-two-weeks" % tag, 55 if label == "desktop" else 50)
                    page.evaluate("() => { const b = document.querySelector('#ecl [data-ecl-view=\"past\"]'); if (b) b.click(); }")
                    page.wait_for_timeout(500)
                    z = look(page)
                    r.log("%s %s past week: %s" % (label, pg, json.dumps(z)[:1200]))
                    if label == "desktop" and pg == "earnings.html":
                        snap(page, "%s-3-past-week" % tag)
                    check(not errs, "%s %s: no script error%s" % (label, pg, (": " + "; ".join(errs[:3])) if errs else ""))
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
            r.ok("listen live section works: %s/earnings.html and %s/earnings-season.html" % (BASE, BASE))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

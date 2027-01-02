#!/usr/bin/env python3
"""ops 7621 - read only, re-runnable: the long view (since 1996, with the change from a year earlier) on live engine pages.

Khalid, 2026-12-12: "Continue with visuals for the engines . Always think if tgr best visuals to interpret the engine data
and make sure it goes at least back to 1996 and add year change to detect trends reversal"

  1. the site serves jh-long-history.js and the engine pages hook that loads it
  2. on several engine pages in a real browser: the section appears, each card draws its level and year change from the
     live routes, the summary table has the S&P 500 first, the spans and views redraw, nothing runs off the side, no
     script error; which measures start after 1996 is logged from the cards
  3. a phone's width on one page

Screenshots are kept in the report (SHOT blocks) to be looked at. Nothing is written, nothing is invoked.
"""
from pathlib import Path
import base64
import importlib.util
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7621_long_view_live_proof"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
PAGES = ["yield-curve.html", "industry-cycle.html", "manufacturing.html", "unemployment.html", "credit-before-equity.html", "liquidity.html", "ecb.html", "altseason.html"]
LOOK = """() => { const n = s => document.querySelectorAll(s).length, h = document.querySelector('.jlh');
  return { has: !!h, cards: n('.jlh-card'), drawn: n('.jlh-card svg'), failed: n('.jlh-card .jlh-none'),
    bars: n('.jlh-card svg rect'), marks: n('.jlh-card svg polygon title'),
    sum: [...document.querySelectorAll('.jlh-sum tbody tr')].map(r => [...r.children].map(c => c.innerText.trim()).join(' | ')),
    reads: [...document.querySelectorAll('.jlh-card')].map(c => (c.querySelector('h3') || {}).innerText + ' :: ' + (c.querySelector('.jlh-read') || {}).innerText + ' :: ' + (c.querySelector('.jlh-note') || {}).innerText),
    firstYear: [...document.querySelectorAll('.jlh-card svg')].map(s => { const t = [...s.querySelectorAll('text')].map(x => x.textContent).filter(x => /^\\d{4}$/.test(x)); return t[0] || null; }),
    beforeJed: !!document.querySelector('.jlh + [data-jed]'), jed: !!document.querySelector('[data-jed]'),
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=30) as resp:
        return resp.read().decode("utf-8", "replace")


def main():
    from ops_report import report
    A = load("ops_6846")
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7621 - the long view on live engine pages, in a real browser (read only)")
        r.section("1. the site serves the kit and the hook")
        ok = False
        for _ in range(45):
            try:
                kit = fetch(BASE + "/jh-long-history.js?t=%d" % (time.time() * 1000))
                hook = fetch(BASE + "/jh-engine-pages.js?t=%d" % (time.time() * 1000))
                if "JHLongHistory" in kit and "__jhLongHistoryHook" in hook:
                    ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(ok, "the site serves jh-long-history.js (%s) and the hook loads it" % ((re.search(r"VERSION = '([^']+)'", kit or "") or [None, "?"])[1] if ok else "?")):
            sys.exit(1)

        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        sync_playwright = A.ensure_playwright(r.log)
        later = set()
        with sync_playwright() as p:
            browser = A.launch(p, r.log)

            def look(page):
                for _ in range(6):
                    try:
                        return page.evaluate(LOOK)
                    except Exception:  # noqa: BLE001
                        page.wait_for_timeout(800)
                return {}

            def settle(page):
                x = look(page)
                for _ in range(90):
                    if x.get("has") and x.get("cards") and (x.get("drawn", 0) + x.get("failed", 0)) >= x.get("cards"):
                        return x
                    if x.get("has"):
                        page.evaluate("() => { const h = document.querySelector('.jlh'); if (h) h.scrollIntoView({ block: 'start' }); }")
                    page.wait_for_timeout(700)
                    x = look(page)
                return x

            r.section("2. engine pages")
            for i, pg in enumerate(PAGES):
                ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
                ctx.add_init_script(held)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                page.goto("%s/%s?nocache=%d" % (BASE, pg, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                page.wait_for_timeout(3000)
                x = settle(page)
                r.log("%s: %s cards, %s drawn, %s not answered; %s bars, %s turn marks; before the engine data section: %s" % (pg, x.get("cards"), x.get("drawn"), x.get("failed"), x.get("bars"), x.get("marks"), x.get("beforeJed") if x.get("jed") else "no section"))
                for row in (x.get("sum") or [])[:16]:
                    r.log("   " + row)
                for rd in x.get("reads") or []:
                    if "source starts in" in rd:
                        later.add(rd.split(" :: ")[0] + " (" + re.search(r"starts in ([A-Z][a-z]{2} \d{4})", rd).group(1) + ")")
                check(x.get("has") and x.get("cards", 0) >= 4, "%s shows the long view with %s measures" % (pg, x.get("cards")))
                check(x.get("drawn", 0) >= x.get("cards", 99) - 1, "%s: %s of %s cards drawn from the live routes" % (pg, x.get("drawn"), x.get("cards")))
                check((x.get("sum") or [""])[0].startswith("S&P 500"), "%s: the summary table has the S&P 500 first" % pg)
                yrs = [y for y in x.get("firstYear") or [] if y]
                check(yrs and min(yrs) <= "1996", "%s: charts start in %s" % (pg, sorted(set(yrs))[:4]))
                check(x.get("wide", 1) <= 0, "%s: nothing off the side (%s px)" % (pg, x.get("wide")))
                if i < 3:
                    page.evaluate("() => document.querySelector('.jlh').scrollIntoView({ block: 'start' })")
                    page.wait_for_timeout(500)
                    shots["%d-%s" % (i + 1, pg.replace(".html", ""))] = page.screenshot(type="jpeg", quality=60, full_page=False)
                if i == 0:
                    seen = []
                    for sp, view in (("10", "both"), ("all", "yc"), ("since", "both")):
                        page.click('.jlh button[data-span="%s"]' % sp)
                        page.click('.jlh button[data-view="%s"]' % view)
                        page.wait_for_timeout(500)
                        y = look(page)
                        seen.append((sp, view, y.get("drawn")))
                    check(all(d for _, _, d in seen), "spans and views redraw the cards: %s" % seen)
                    page.click('.jlh button[data-view="yc"]')
                    page.wait_for_timeout(400)
                    shots["1b-year-change-view"] = page.screenshot(type="jpeg", quality=60)
                    page.click('.jlh button[data-view="both"]')
                    box = page.evaluate("() => { const s = document.querySelector('.jlh-card svg'); s.scrollIntoView({ block: 'center' }); const b = s.getBoundingClientRect(); return [b.x, b.y, b.width, b.height]; }")
                    page.mouse.move(box[0] + box[2] * 0.6, box[1] + box[3] * 0.4)
                    page.wait_for_timeout(300)
                    tip = page.evaluate("() => { const t = document.querySelector('.jlh-tip'); return t && t.style.display === 'block' ? t.innerText : null; }")
                    check(bool(tip), "pointing at a chart shows the month, level and year change: %s" % tip)
                check(not errs, "%s: no script error%s" % (pg, (": " + "; ".join(errs[:3])) if errs else ""))
                ctx.close()

            r.section("3. a phone's width")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs3 = []
            page.on("pageerror", lambda e: errs3.append(str(e)[:180]))
            page.goto("%s/yield-curve.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            page.wait_for_timeout(3000)
            y = settle(page)
            check(y.get("drawn", 0) >= 4 and y.get("wide", 1) <= 0, "on a phone the cards draw (%s) and nothing runs off the side (%s px)" % (y.get("drawn"), y.get("wide")))
            page.evaluate("() => document.querySelector('.jlh-card').scrollIntoView({ block: 'start' })")
            page.wait_for_timeout(400)
            shots["9-phone"] = page.screenshot(type="jpeg", quality=55)
            check(not errs3, "no script error on the phone%s" % ((": " + "; ".join(errs3[:3])) if errs3 else ""))
            ctx.close()
            browser.close()
        r.log("measures whose source starts after January 1996: %s" % "; ".join(sorted(later)))
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), pages=len(PAGES), screenshots=len(shots))
        if not fails:
            r.ok("the long view works on the live engine pages")
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

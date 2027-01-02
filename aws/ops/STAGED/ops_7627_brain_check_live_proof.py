#!/usr/bin/env python3
"""ops 7627 - read only, re-runnable: the brain check page on the live site, in a real browser.

Khalid, 2026-12-12: use the brain notes to improve the system after checking them "against history".

  1. the site serves brain-check.html, jh-brain-check.js and data/brain-check.json
  2. desktop width: tiles with the S&P 500 first, the switched-on table, the board of every idea with the S&P 500 row
     on top and held-up ideas first, theme buttons redraw, a click on an idea opens its chart since 1996 with the
     S&P 500's year change under it, nothing off the side, no script error
  3. a phone's width: nothing off the side

Screenshots are kept in the report (SHOT blocks). Nothing is written, nothing is invoked.
"""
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
NAME = "ops_7627_brain_check_live_proof"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
LOOK = """() => { const n = s => document.querySelectorAll(s).length;
  const rows = [...document.querySelectorAll('#bc-board tbody tr')];
  const yrs = [...document.querySelectorAll('#bc-detail svg text')].map(x => x.textContent).filter(x => /^\\d{4}$/.test(x));
  return { status: (document.getElementById('bc-status') || {}).innerText, tiles: n('#bc-tiles > *'),
    firstTile: ((document.querySelector('#bc-tiles .ws-tl') || {}).innerText || ''),
    firing: n('#bc-firing tbody tr'), board: rows.length, firstRow: rows[0] ? rows[0].innerText.slice(0, 40) : '',
    secondChip: rows[1] ? ((rows[1].querySelector('.bc-chip') || {}).innerText || '') : '',
    themes: n('#bc-themes button'), detail: n('#bc-detail svg'), years: yrs.slice(0, 1).concat(yrs.slice(-1)),
    bars: n('#bc-detail svg rect'), intake: (document.getElementById('bc-intake') || {}).innerText,
    nan: /NaN|undefined/.test(document.getElementById('bc-host').innerHTML),
    tiles_text: [...document.querySelectorAll('#bc-tiles > *')].map(t => t.innerText.replace(/\\s+/g, ' ').slice(0, 200)),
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

        r.heading("ops 7627 - the brain check page, live, in a real browser (read only)")
        r.section("1. the site serves the page, its module and the document")
        ok = False
        for _ in range(45):
            try:
                page_html = fetch(BASE + "/brain-check.html?t=%d" % (time.time() * 1000))
                mod = fetch(BASE + "/jh-brain-check.js?t=%d" % (time.time() * 1000))
                doc = json.loads(fetch(BASE + "/data/brain-check.json?t=%d" % (time.time() * 1000)))
                if "JHBrainCheck.mount" in page_html and "claimText" in mod and doc.get("rules"):
                    ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(ok, "the site serves brain-check.html, jh-brain-check.js and data/brain-check.json"):
            sys.exit(1)
        r.kv(counts=json.dumps(doc.get("counts")), generated=doc.get("generated"))
        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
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

            def settle(page):
                x = look(page)
                for _ in range(60):
                    if x.get("board") and x.get("tiles"):
                        return x
                    page.wait_for_timeout(700)
                    x = look(page)
                return x

            r.section("2. desktop width")
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:180]))
            page.goto("%s/brain-check.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            page.wait_for_timeout(2500)
            x = settle(page)
            r.log("status: %s" % x.get("status"))
            for t in x.get("tiles_text") or []:
                r.log("   tile: " + t)
            check(x.get("tiles", 0) >= 6 and x.get("firstTile", "").upper().startswith("S&P 500"), "%s tiles, the S&P 500 first (%s)" % (x.get("tiles"), x.get("firstTile")))
            check(x.get("board", 0) >= 37, "the board lists %s rows" % x.get("board"))
            check(x.get("firstRow", "").startswith("S&P 500"), "the S&P 500 row on top (%s)" % x.get("firstRow"))
            check(x.get("secondChip", "").startswith("Held"), "held-up ideas first (%s)" % x.get("secondChip"))
            check(x.get("firing", 0) >= 1, "switched-on ideas listed: %s" % x.get("firing"))
            check("notes in the brain now" in (x.get("intake") or "").lower(), "the new-note section reads the brain store")
            check(not x.get("nan"), "no broken values on the page")
            check(x.get("wide", 1) <= 0, "nothing off the side (%s px)" % x.get("wide"))
            shots["1-top"] = page.screenshot(type="jpeg", quality=60)
            seen = []
            for sel in ('[data-bc-theme="Credit"]', '[data-bc-theme="now"]', '[data-bc-theme="all"]'):
                page.click(sel)
                page.wait_for_timeout(400)
                y = look(page)
                seen.append((sel, y.get("board"), y.get("firstRow", "")[:7]))
            r.log("theme buttons: %s" % seen)
            check(all(s[1] and s[2] == "S&P 500" for s in seen), "theme buttons redraw with the S&P 500 row on top")
            page.click('#bc-board [data-bc-open]')
            for _ in range(20):
                y = look(page)
                if y.get("detail"):
                    break
                page.wait_for_timeout(400)
            r.log("chart years %s, %s bars" % (y.get("years"), y.get("bars")))
            check(y.get("detail") == 1 and (y.get("years") or ["9999"])[0] <= "2000", "a click opens the idea's chart from 1996 (%s)" % y.get("years"))
            check((y.get("bars") or 0) > 200, "the S&P 500's year change is drawn under it (%s bars)" % y.get("bars"))
            shots["2-detail"] = page.screenshot(type="jpeg", quality=60)
            page.evaluate("() => document.getElementById('bc-board').scrollIntoView({ block: 'start' })")
            page.wait_for_timeout(300)
            shots["3-board"] = page.screenshot(type="jpeg", quality=60)
            check(not errs, "no script error%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("3. a phone's width")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs3 = []
            page.on("pageerror", lambda e: errs3.append(str(e)[:180]))
            page.goto("%s/brain-check.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            page.wait_for_timeout(2500)
            y = settle(page)
            check(y.get("board") and y.get("wide", 1) <= 0, "on a phone the page draws and nothing runs off the side (%s px)" % y.get("wide"))
            shots["4-phone"] = page.screenshot(type="jpeg", quality=55)
            check(not errs3, "no script error on the phone%s" % ((": " + "; ".join(errs3[:3])) if errs3 else ""))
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
            r.ok("the brain check page works live")
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""ops 7623 - read only, re-runnable: the trend turns page on the live site, in a real browser.

Khalid, 2026-12-12: "Continue with visuals for the engines ... at least back to 1996 and add year change to detect trends
reversal", then "Continue".

  1. the site serves trend-turns.html, jh-trend-turns.js and data/trend-turns.json
  2. desktop width: tiles, both charts from 1996, recent turns and every board table with the S&P 500 first, the span,
     markets and board buttons redraw, pointing at the chart shows a month, a click on a name opens its long view since
     1996, nothing off the side, no script error
  3. a phone's width: nothing off the side
  4. the long view on an engine page links to the page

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
NAME = "ops_7623_trend_turns_live_proof"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
LOOK = """() => { const n = s => document.querySelectorAll(s).length, first = s => { const b = document.querySelector(s + ' [data-tt-open]'); return b ? b.getAttribute('data-tt-open') : null; };
  const yrs = s => [...document.querySelectorAll(s + ' svg text')].map(x => x.textContent).filter(x => /^\\d{4}$/.test(x));
  return { status: (document.getElementById('tt-status') || {}).innerText, tiles: n('#tt-tiles > *'), breadth: n('#tt-breadth svg'), turns: n('#tt-turns svg'),
    recent: n('#tt-recent tbody tr'), board: n('#tt-board tbody tr'), losing: n('#tt-losing tbody tr'), gaining: n('#tt-gaining tbody tr'),
    firstRecent: first('#tt-recent'), firstBoard: first('#tt-board'), firstLosing: first('#tt-losing'), firstGaining: first('#tt-gaining'),
    yearsB: yrs('#tt-breadth').slice(0, 1).concat(yrs('#tt-breadth').slice(-1)), nan: /NaN|undefined/.test(document.getElementById('tt-host').innerHTML),
    tiles_text: [...document.querySelectorAll('#tt-tiles > *')].map(t => t.innerText.replace(/\\s+/g, ' ').slice(0, 200)),
    long: n('#tt-long .jlh-card'), longDrawn: n('#tt-long .jlh-card svg'), test: (document.getElementById('tt-test') || {}).innerText,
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

        r.heading("ops 7623 - the trend turns page, live, in a real browser (read only)")
        r.section("1. the site serves the page, its module and the document")
        ok = False
        for _ in range(45):
            try:
                page_html = fetch(BASE + "/trend-turns.html?t=%d" % (time.time() * 1000))
                mod = fetch(BASE + "/jh-trend-turns.js?t=%d" % (time.time() * 1000))
                kit = fetch(BASE + "/jh-long-history.js?t=%d" % (time.time() * 1000))
                doc = json.loads(fetch(BASE + "/data/trend-turns.json?t=%d" % (time.time() * 1000)))
                if "JHTrendTurns.mount" in page_html and "JHTrendTurns" in mod and "trend-turns.html" in kit and doc.get("measures"):
                    ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(ok, "the site serves trend-turns.html, jh-trend-turns.js, the long view with its link, and data/trend-turns.json"):
            sys.exit(1)
        r.kv(month=doc["head"].get("month"), econ=doc["head"].get("econ"), markets=doc["head"].get("markets"), generated=doc.get("generated"))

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
                    if x.get("breadth") and x.get("board"):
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
            page.goto("%s/trend-turns.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            page.wait_for_timeout(2500)
            x = settle(page)
            r.log("status: %s" % x.get("status"))
            for t in x.get("tiles_text") or []:
                r.log("   tile: " + t)
            r.log("rows: recent %s, board %s, losing steam %s, gaining %s; chart years %s" % (x.get("recent"), x.get("board"), x.get("losing"), x.get("gaining"), x.get("yearsB")))
            check(x.get("tiles", 0) >= 5, "%s tiles" % x.get("tiles"))
            check(x.get("breadth") == 1 and x.get("turns") == 1, "both charts drawn")
            check((x.get("yearsB") or ["9999"])[0] <= "1996", "the breadth chart starts in %s" % (x.get("yearsB") or ["?"])[0])
            for k in ("firstRecent", "firstBoard", "firstLosing"):
                check(x.get(k) == "spx", "%s: the S&P 500 first (%s)" % (k, x.get(k)))
            check(x.get("board", 0) >= 141, "the board lists %s rows" % x.get("board"))
            check(not x.get("nan"), "no broken values on the page")
            check(x.get("wide", 1) <= 0, "nothing off the side (%s px)" % x.get("wide"))
            shots["1-top"] = page.screenshot(type="jpeg", quality=60)
            page.evaluate("() => document.getElementById('tt-breadth').scrollIntoView({ block: 'center' })")
            box = page.evaluate("() => { const b = document.querySelector('#tt-breadth svg').getBoundingClientRect(); return [b.x, b.y, b.width, b.height]; }")
            page.mouse.move(box[0] + box[2] * 0.5, box[1] + box[3] * 0.3)
            page.wait_for_timeout(300)
            tip = page.evaluate("() => (document.getElementById('tt-tip') || {}).innerText")
            check(bool(tip and re.search(r"\d{4}", tip)), "pointing at the chart shows a month: %s" % (tip or "")[:200])
            shots["2-charts"] = page.screenshot(type="jpeg", quality=60)
            seen = []
            for sel in ('[data-tt-span="2016-01"]', '[data-tt-mkt]', '[data-tt-board="economy"]', '[data-tt-board="waiting"]', '[data-tt-recent="12"]', '[data-tt-board="all"]'):
                page.click(sel)
                page.wait_for_timeout(400)
                y = look(page)
                seen.append((sel, y.get("breadth"), y.get("board"), y.get("recent"), y.get("firstBoard")))
            r.log("buttons: %s" % seen)
            check(all(s[1] == 1 and s[2] and s[4] == "spx" for s in seen), "spans, markets and board filters redraw with the S&P 500 on top")
            nm = page.evaluate("() => { const b = document.querySelectorAll('#tt-recent [data-tt-open]')[1]; return b ? b.getAttribute('data-tt-open') : null; }")
            page.click('#tt-recent [data-tt-open="%s"]' % nm)
            for _ in range(40):
                y = look(page)
                if y.get("long") and y.get("longDrawn") >= y.get("long"):
                    break
                page.wait_for_timeout(600)
            styled = page.evaluate("() => !!document.getElementById('jlh-css') && getComputedStyle(document.querySelector('#tt-long .jlh-card')).borderRadius !== '0px'")
            check(styled, "the opened long view carries its own styles")
            check(y.get("long", 0) >= 2 and y.get("longDrawn", 0) >= 2, "a click on %s opens its long view next to the S&P 500 (%s cards, %s drawn)" % (nm, y.get("long"), y.get("longDrawn")))
            shots["3-long-view"] = page.screenshot(type="jpeg", quality=60)
            page.evaluate("() => document.getElementById('tt-board').scrollIntoView({ block: 'start' })")
            page.wait_for_timeout(300)
            shots["4-board"] = page.screenshot(type="jpeg", quality=60)
            check(not errs, "no script error%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("3. a phone's width")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs3 = []
            page.on("pageerror", lambda e: errs3.append(str(e)[:180]))
            page.goto("%s/trend-turns.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            page.wait_for_timeout(2500)
            y = settle(page)
            check(y.get("breadth") == 1 and y.get("wide", 1) <= 0, "on a phone the page draws and nothing runs off the side (%s px)" % y.get("wide"))
            page.evaluate("() => document.getElementById('tt-breadth').scrollIntoView({ block: 'start' })")
            page.wait_for_timeout(300)
            shots["5-phone"] = page.screenshot(type="jpeg", quality=55)
            check(not errs3, "no script error on the phone%s" % ((": " + "; ".join(errs3[:3])) if errs3 else ""))
            ctx.close()

            r.section("4. the long view on an engine page links here")
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            page.goto("%s/manufacturing.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            link = False
            for _ in range(40):
                try:
                    link = page.evaluate("() => { const h = document.querySelector('.jlh'); if (h) h.scrollIntoView({ block: 'start' }); return !!document.querySelector('.jlh-lede a[href=\"/trend-turns.html\"]'); }")
                except Exception:  # noqa: BLE001  (the page may swap its address once while loading)
                    link = False
                if link:
                    break
                page.wait_for_timeout(700)
            check(link, "the long view on the manufacturing page links to the trend turns page")
            spx = ""
            for _ in range(40):
                try:
                    spx = page.evaluate("() => { const r = document.querySelector('.jlh-sum tbody tr'); return r ? r.innerText : ''; }") or ""
                except Exception:  # noqa: BLE001
                    spx = ""
                if spx.startswith("S&P 500") and re.search(r"\d", spx):
                    break
                page.wait_for_timeout(700)
            check(spx.startswith("S&P 500") and " pts" not in spx.split("\t")[1 if "\t" in spx else 0][:20], "the S&P 500 level reads as an index, not in points of a rate: %s" % spx.replace("\t", " | ")[:200])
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
            r.ok("the trend turns page works live")
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

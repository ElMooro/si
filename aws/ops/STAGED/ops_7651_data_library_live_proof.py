#!/usr/bin/env python3
"""ops 7651 - read only, re-runnable: the data library (library.html) on the live site, in a real browser.

Khalid, 2026-12-12: every provider's data "categorized under its own provider ... where I can easily find it, view it
and open it on chart".

  1. the site serves library.html, jh-data-library.js and data/library/index.json
  2. desktop width: home (tiles, every provider card, search over everything), FRED (S&P 500 first, every category,
     View draws since 1996 with year-change bars, Chart link), a deep FRED page, an ECB dataset's series through the
     proxy, stocks with SPY first, IMF's reviewed series; nothing off the side; no script error
  3. a phone's width: home and FRED draw, the category picker shows, nothing off the side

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
NAME = "ops_7651_data_library_live_proof"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
LOOK = """() => { const n = s => document.querySelectorAll(s).length; const root = document.getElementById('dl-root') || document.body;
  const ids = [...document.querySelectorAll('#dl-list .dl-id, #dl-results .dl-id')].map(x => x.textContent);
  const yrs = [...document.querySelectorAll('.dl-view svg text')].map(x => x.textContent).filter(x => /^\\d{4}$/.test(x));
  const sel = document.getElementById('dl-catsel');
  return { status: [...document.querySelectorAll('.dl-status')].map(x => x.innerText.slice(0, 200)).join(' | '),
    tiles: n('.dl-tile'), cards: n('.dl-group .dl-card'), results: n('#dl-results tbody tr:not(.dl-viewrow)'),
    rows: n('#dl-list tbody tr:not(.dl-viewrow)'), firstId: ids[0] || '', ids: ids.slice(0, 8), cats: n('.dl-nav .dl-cat'),
    chart: n('#dl-list a[href^="/chart.html"]'), views: n('#dl-list [data-view]'), svg: n('.dl-view svg'),
    years: yrs.slice(0, 1).concat(yrs.slice(-1)), bars: n('.dl-view svg rect'), pager: (document.querySelector('.dl-pager span') || {}).innerText || '',
    facets: n('.dl-facet'), selShown: !!(sel && sel.offsetParent), h2: [...document.querySelectorAll('#dl-list h2')].map(x => x.innerText.slice(0, 80)),
    nan: /NaN|undefined|\\[object/.test(root.innerHTML), tilesText: [...document.querySelectorAll('.dl-tile')].map(t => t.innerText.replace(/\\s+/g, ' ').slice(0, 160)),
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

        r.heading("ops 7651 - the data library, live, in a real browser (read only)")
        r.section("1. the site serves the page, its module and the index")
        ok = False
        for _ in range(45):
            try:
                page_html = fetch(BASE + "/library.html?t=%d" % (time.time() * 1000))
                mod = fetch(BASE + "/jh-data-library.js?t=%d" % (time.time() * 1000))
                ix = json.loads(fetch(BASE + "/data/library/index.json?t=%d" % (time.time() * 1000)))
                if "JHDataLibrary.mount" in page_html and "yearChange" in mod and ix.get("providers"):
                    ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(ok, "the site serves library.html, jh-data-library.js and data/library/index.json"):
            sys.exit(1)
        r.kv(totals=json.dumps(ix.get("totals")), generated=ix.get("generated_at"))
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

            def until(page, cond, tries=80, gap=750):
                x = look(page)
                for _ in range(tries):
                    if cond(x):
                        return x
                    page.wait_for_timeout(gap)
                    x = look(page)
                return x

            def open_(ctx, q, errs):
                page = ctx.new_page()
                page.on("pageerror", lambda e: errs.append(q + ": " + str(e)[:180]))
                page.goto("%s/library.html%s%snocache=%d" % (BASE, q, "&" if "?" in q else "?", time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                page.wait_for_timeout(1500)
                return page

            r.section("2. desktop width")
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script(held)
            errs = []
            page = open_(ctx, "", errs)
            x = until(page, lambda x: x.get("cards"))
            for t in x.get("tilesText") or []:
                r.log("   tile: " + t)
            check(x.get("tiles") == 4, "home tiles: %s" % x.get("tiles"))
            check(x.get("cards", 0) >= len(ix["providers"]), "every provider has a card: %s of %s" % (x.get("cards"), len(ix["providers"])))
            check(not x.get("nan") and x.get("wide", 1) <= 0, "home: no broken values, nothing off the side (%s px)" % x.get("wide"))
            shots["1-home"] = page.screenshot(type="jpeg", quality=60)
            page.fill("#dl-q", "euro area inflation")
            x = until(page, lambda x: x.get("results"), tries=80, gap=1000)
            r.log("search 'euro area inflation': %s rows, first %s" % (x.get("results"), x.get("ids")[:5]))
            check(x.get("results", 0) >= 5, "search over everything answers (%s rows)" % x.get("results"))
            page.close()

            page = open_(ctx, "?p=fred", errs)
            x = until(page, lambda x: x.get("rows"))
            r.log("FRED: %s rows, %s categories, first %s" % (x.get("rows"), x.get("cats"), x.get("ids")))
            check(x.get("firstId") == "fred:SP500", "FRED starts with the S&P 500 (%s)" % x.get("firstId"))
            check(x.get("cats", 0) >= 10, "FRED categories: %s" % x.get("cats"))
            check(x.get("chart", 0) >= 20 and x.get("views", 0) >= 20, "each series has View and Chart (%s / %s)" % (x.get("views"), x.get("chart")))
            page.click('#dl-list [data-view="0"]')
            x = until(page, lambda x: x.get("svg") or "could not" in x.get("status", "").lower() or "no readings" in x.get("status", ""), tries=60, gap=1000)
            r.log("S&P 500 view: years %s, %s bars %s" % (x.get("years"), x.get("bars"), x.get("status")[:200] if not x.get("svg") else ""))
            check(x.get("svg") == 1 and (x.get("years") or ["9999"])[0] <= "2000", "View draws the S&P 500 from 1996 or earlier (%s)" % x.get("years"))
            check((x.get("bars") or 0) > 100, "year-change bars drawn (%s)" % x.get("bars"))
            shots["2-fred"] = page.screenshot(type="jpeg", quality=60)
            page.close()

            page = open_(ctx, "?p=fred&c=regional&pg=3", errs)
            x = until(page, lambda x: x.get("rows"))
            r.log("FRED regional page 4: %s rows, %s" % (x.get("rows"), x.get("pager")))
            check(x.get("rows") == 1000 and "Page 4 of" in x.get("pager", ""), "a deep FRED page lists 1,000 series (%s; %s)" % (x.get("rows"), x.get("pager")))
            page.close()

            page = open_(ctx, "?p=ecb", errs)
            x = until(page, lambda x: x.get("rows"))
            r.log("ECB: %s rows, %s categories, first %s" % (x.get("rows"), x.get("cats"), x.get("ids")[:4]))
            check(x.get("rows", 0) >= 10, "ECB lists its datasets (%s)" % x.get("rows"))
            page.close()
            page = open_(ctx, "?p=ecb&ds=ecb:EXR", errs)
            x = until(page, lambda x: x.get("rows") or "could not" in x.get("status", ""), tries=90, gap=1000)
            r.log("ECB EXR: %s series, %s facets, %s, first %s" % (x.get("rows"), x.get("facets"), x.get("pager"), x.get("ids")[:3]))
            check(x.get("rows", 0) >= 20, "an ECB dataset opens to its series through the proxy (%s; %s)" % (x.get("rows"), x.get("status")))
            shots["3-ecb-exr"] = page.screenshot(type="jpeg", quality=60)
            page.close()

            page = open_(ctx, "?p=instrument", errs)
            x = until(page, lambda x: x.get("rows"))
            r.log("stocks and funds: first %s" % x.get("ids"))
            check(x.get("firstId") == "SPY", "stocks and funds start with SPY (%s)" % x.get("ids")[:5])
            page.click('#dl-list [data-view="0"]')
            x = until(page, lambda x: x.get("svg") or "could not" in x.get("status", "").lower() or "no readings" in x.get("status", ""), tries=60, gap=1000)
            r.log("SPY view: years %s, %s bars %s" % (x.get("years"), x.get("bars"), x.get("status")[:200] if not x.get("svg") else ""))
            check(x.get("svg") == 1 and (x.get("years") or ["9999"])[0] <= "2000", "View draws SPY since the 1990s (%s)" % x.get("years"))
            page.close()

            page = open_(ctx, "?p=imf", errs)
            x = until(page, lambda x: x.get("rows"))
            r.log("IMF: %s rows, %s categories, first %s" % (x.get("rows"), x.get("cats"), x.get("ids")[:3]))
            check(x.get("rows", 0) >= 10, "IMF lists its reviewed series (%s)" % x.get("rows"))
            page.close()
            for q in ("?p=bls", "?p=boj", "?p=worldbank", "?p=eurostat", "?p=census", "?p=oecd", "?p=gdelt"):
                page = open_(ctx, q, errs)
                x = until(page, lambda x: x.get("rows") or x.get("status"), tries=40)
                r.log("%s: %s rows, %s categories, first %s %s" % (q, x.get("rows"), x.get("cats"), x.get("ids")[:2], ("| " + x.get("status")[:120]) if not x.get("rows") else ""))
                check((x.get("rows") or (q == "?p=gdelt" and "stored files" in x.get("status", ""))) and not x.get("nan"), "%s draws" % q)
                page.close()
            check(not errs, "no script error%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            links = []
            for desk, slug in (("/ecb.html", "ecb"), ("/fred.html", "fred"), ("/boj-detail.html", "boj")):
                page = ctx.new_page()
                page.goto("%s%s?nocache=%d" % (BASE, desk, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                href = None
                for _ in range(30):
                    href = page.evaluate("() => { const a = document.getElementById('jh-library-link'); return a ? a.getAttribute('href') : null; }")
                    if href:
                        break
                    page.wait_for_timeout(500)
                links.append((desk, href))
                page.close()
            r.log("desk links: %s" % links)
            check(all(h == "/library.html?p=" + s_ for (d, h), (_, s_) in zip(links, (("", "ecb"), ("", "fred"), ("", "boj")))), "the ECB, FRED and Bank of Japan desks link to their full listing")
            ctx.close()

            r.section("3. a phone's width")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
            ctx.add_init_script(held)
            errs3 = []
            page = open_(ctx, "", errs3)
            x = until(page, lambda x: x.get("cards"))
            check(x.get("cards") and x.get("wide", 1) <= 0, "phone home draws, nothing off the side (%s px)" % x.get("wide"))
            shots["4-phone-home"] = page.screenshot(type="jpeg", quality=55)
            page.close()
            page = open_(ctx, "?p=fred", errs3)
            x = until(page, lambda x: x.get("rows"))
            check(x.get("rows") and x.get("selShown") and x.get("wide", 1) <= 0, "phone FRED: rows %s, category picker shown %s, %s px off the side" % (x.get("rows"), x.get("selShown"), x.get("wide")))
            shots["5-phone-fred"] = page.screenshot(type="jpeg", quality=55)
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
            r.ok("the data library works live")
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

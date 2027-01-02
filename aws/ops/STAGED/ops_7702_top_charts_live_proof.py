#!/usr/bin/env python3
"""ops 7702 - read only, re-runnable: charts at the top of the table pages, and how fast the fundamentals panel fills.

Khalid, 2026-12-13: "Keep working on both" (the table pages with no chart at the top, and the fundamentals panel GF that
could take over 10 seconds to fill).

  1. the site serves jh-top-chart.js, the hook that loads it, and the chart's panel code that reads its files at once
  2. on the 12 listed pages in a real browser: the top section appears above the page's own tables, every card draws,
     nothing runs off the side, no script error; one picture per page
  3. the fundamentals panel (GF) on the chart: seconds until it fills, first symbol and a second one
  4. a phone's width on one page

Pictures are kept in the report (SHOT blocks). Nothing is written, nothing is invoked.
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
NAME = "ops_7702_top_charts_live_proof"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
PAGES = ["sp500.html", "analyst-actions.html", "activist-filings.html", "earnings.html", "insider-clusters.html", "supply-chain.html",
         "yield-curve.html", "options.html", "bonds.html", "credit-before-equity.html", "13f.html", "alerts.html"]
LOOK = """() => { const h = document.querySelector('.jtc'); if (!h) return { has: false, state: window.__jhTopChartState || null, hooked: !!window.__jhTopChartHook, kit: !!window.JHTopChart };
  const cards = [...h.querySelectorAll('.jtc-card')], r = h.getBoundingClientRect();
  const tables = [...document.querySelectorAll('table')].filter(t => !h.contains(t) && t.getBoundingClientRect().height > 20);
  const firstTable = tables.length ? tables[0].getBoundingClientRect().top + scrollY : null;
  return { has: true, waiting: !!h.querySelector('.jtc-wait'), cards: cards.length,
    drawn: cards.filter(c => { const s = c.querySelector('svg'); return s && s.querySelectorAll('rect,path,circle').length >= 3; }).length,
    reads: cards.map(c => c.querySelector('h3').innerText + ' :: ' + ((c.querySelector('.jtc-read') || {}).innerText || '')),
    top: Math.round(r.top + scrollY), firstTable: firstTable == null ? null : Math.round(firstTable), height: Math.round(r.height),
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""
PANEL = """() => { const dt = document.getElementById('dtype'); if (!dt || !dt.classList.contains('on')) return null;
  const b = document.getElementById('dtbody') || dt, t = b.innerText || ''; return { n: t.length, head: t.replace(/\\s+/g, ' ').slice(0, 140) }; }"""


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

        r.heading("ops 7702 - charts at the top of the table pages, and the fundamentals panel speed (read only)")
        r.section("1. the site serves the new code")
        ok = False
        kit = hook = tv = ""
        seen = {}
        for _ in range(12):
            for key, path in (("kit", "/jh-top-chart.js"), ("hook", "/jh-engine-pages.js"), ("tv", "/jh-chart-tvsearch.js")):
                try:
                    seen[key] = fetch(BASE + path + "?t=%d" % (time.time() * 1000))
                except Exception as e:  # noqa: BLE001
                    seen[key] = "ERROR " + str(e)[:160]
            kit, hook, tv = seen["kit"], seen["hook"], seen["tv"]
            if "1.0.2" in kit and "JHTopChart" in kit and "__jhTopChartHook" in hook:
                ok = True
                break
            time.sleep(20)
        for key in ("kit", "hook", "tv"):
            r.log("%s: %s chars, starts %r" % (key, len(seen.get(key, "")), seen.get(key, "")[:90]))
        check("pYahoo" in tv, "the chart's panel code that reads its files at once is live")
        if not check(ok, "the site serves jh-top-chart.js %s and the hook that loads it" % ((re.search(r"VERSION = '([^']+)'", kit) or [None, "?"])[1])):
            sys.exit(1)

        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)

            def look(page, js=LOOK):
                for _ in range(6):
                    try:
                        return page.evaluate(js)
                    except Exception:  # noqa: BLE001
                        page.wait_for_timeout(700)
                return {}

            r.section("2. the table pages")
            for i, pg in enumerate(PAGES):
                ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
                ctx.add_init_script(held)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                t0 = time.time()
                page.goto("%s/%s?nocache=%d" % (BASE, pg, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                x = {}
                for _ in range(80):
                    page.wait_for_timeout(500)
                    x = look(page)
                    if x.get("has") and not x.get("waiting") and x.get("cards"):
                        break
                secs = time.time() - t0
                page.wait_for_timeout(1500)
                x = look(page) or x
                if not x.get("has"):
                    r.log("%s: no section; kit loaded %s, hook %s, state %s" % (pg, x.get("kit"), x.get("hooked"), x.get("state")))
                r.log("%s: %s cards, %s drawn, %.1f s; top at %s px, first table at %s px; %s px tall" % (pg, x.get("cards"), x.get("drawn"), secs, x.get("top"), x.get("firstTable"), x.get("height")))
                for rd in x.get("reads") or []:
                    r.log("   " + rd[:300])
                check(x.get("has") and x.get("cards", 0) >= 1 and x.get("drawn") == x.get("cards"), "%s: %s of %s top charts drawn" % (pg, x.get("drawn"), x.get("cards")))
                ft = x.get("firstTable")
                check(ft is None or (x.get("top") or 1e9) < ft, "%s: the charts sit above the page's tables (%s < %s)" % (pg, x.get("top"), ft))
                check(x.get("wide", 1) <= 0, "%s: nothing off the side (%s px)" % (pg, x.get("wide")))
                check(not errs, "%s: no script error%s" % (pg, (": " + "; ".join(errs[:3])) if errs else ""))
                try:
                    el = page.query_selector(".jtc")
                    if el:
                        el.scroll_into_view_if_needed()
                        page.wait_for_timeout(300)
                        shots["%02d-%s" % (i + 1, pg.replace(".html", ""))] = el.screenshot(type="jpeg", quality=55)
                except Exception as e:  # noqa: BLE001
                    r.log("picture of %s failed: %s" % (pg, str(e)[:120]))
                ctx.close()

            r.section("3. the fundamentals panel (GF) on the chart")
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:180]))
            times = []
            for sym in ("AAPL", "MSFT"):
                page.goto(BASE + "/chart.html?s=" + sym, wait_until="domcontentloaded", timeout=60000)
                for _ in range(40):
                    page.wait_for_timeout(500)
                    if page.evaluate("() => !!(window.jhBbGo && (window.lastBars || []).length)"):
                        break
                page.wait_for_timeout(800)
                res = page.evaluate("() => { try { return window.jhBbGo.run('GF', null, {}); } catch (e) { return {ok:false, err:String(e).slice(0,120)}; } }")
                t0, y = time.time(), None
                while time.time() - t0 < 45:
                    page.wait_for_timeout(250)
                    y = look(page, PANEL)
                    if y and y.get("n", 0) > 200 and "Loading" not in y.get("head", "")[:40]:
                        break
                s = time.time() - t0
                times.append(round(s, 1))
                r.log("GF %s: %s; filled after %.1f s: %s" % (sym, res, s, (y or {}).get("head")))
                if sym == "AAPL":
                    shots["20-gf-panel"] = page.screenshot(type="jpeg", quality=55)
            check(all(t < 8 for t in times), "the fundamentals panel fills in %s seconds (AAPL, then MSFT in a fresh load)" % times)
            check(not errs, "chart: no script error%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("4. a phone's width")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
            ctx.add_init_script(held)
            page = ctx.new_page()
            page.goto("%s/sp500.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            y = {}
            for _ in range(60):
                page.wait_for_timeout(500)
                y = look(page)
                if y.get("has") and not y.get("waiting"):
                    break
            check(y.get("drawn", 0) >= 1 and y.get("wide", 1) <= 0, "on a phone the top charts draw (%s) and nothing runs off the side (%s px)" % (y.get("drawn"), y.get("wide")))
            el = page.query_selector(".jtc")
            if el:
                el.scroll_into_view_if_needed()
                shots["30-phone"] = page.screenshot(type="jpeg", quality=55)
            ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), pages=len(PAGES), screenshots=len(shots))
        if not fails:
            r.ok("top charts and the faster fundamentals panel work live")
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

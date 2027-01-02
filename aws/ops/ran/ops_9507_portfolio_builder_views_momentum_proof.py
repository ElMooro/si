#!/usr/bin/env python3
"""ops 9507 - views section after the momentum column fix (it showed a volatility-scaled score as a percent) and 1.0.2 (picker estimates at a quarter of the trust, labelled estimates): portfolio-builder.html on the live site in a real browser (desktop and a phone's width).

Khalid, 2026-12-17 05:20 UTC: "I like the picking stocks and etfs and building portfolio ones so build them ... biggest
gains smallest risk in all asset classes". Waits for the site to serve the page and for today's engine document, then:
  1. desktop: every section drawn, S&P 500 first in the comparison, the buttons redraw (pick, method lines, YoY, years,
     weights, what made money), "your limits" solves in the browser, a typed sample list gives drift trades, no NaN
  2. a phone's width: nothing off the side, no script error
Screenshots go in the report (SHOT blocks). The sign-in held in the browser is made up (no account is touched); the
sample holdings are typed into a throwaway browser and never saved anywhere.
"""
from pathlib import Path
import base64
import gzip
import importlib.util
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_9507_portfolio_builder_views_momentum_proof"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
DOC = "https://justhodl-dashboard-live.s3.amazonaws.com/data/portfolio-builder.json"
T0 = time.time()
LOOK = """() => { const t = id => { const e = document.getElementById(id); return e ? e.innerText.replace(/\\s+/g, ' ').trim() : null; }, n = sel => document.querySelectorAll(sel).length,
  rows = sel => [...document.querySelectorAll(sel)].map(r => r.innerText.replace(/\\s+/g, ' ').trim());
  const A = window.jhPortfolioBuilder, st = A ? A.state() : {};
  return { st: st, status: (t('pb-status') || '').slice(0, 600), tiles: (t('pb-tiles') || '').slice(0, 700), views: (t('pb-views') || '').slice(0, 3000), alloc: n('#pb-alloc tbody tr'),
    alloc0: (rows('#pb-alloc tbody tr')[0] || '').slice(0, 120), allocText: (t('pb-alloc') || '').slice(0, 300), mix: (t('pb-mix') || '').slice(0, 300),
    compare: n('#pb-compare tbody tr'), cmp0: (rows('#pb-compare tbody tr')[0] || '').slice(0, 160), cmp0cls: (document.querySelector('#pb-compare tbody tr') || {}).className,
    cmpAll: rows('#pb-compare tbody tr').map(x => x.slice(0, 160)), paths: n('#pb-chart path'), chart: (document.querySelector('#pb-chart svg') || {innerHTML: ''}).innerHTML.length,
    years: n('#pb-years tbody tr'), yearsText: (t('pb-years') || '').slice(0, 300), yearsLast: (rows('#pb-years tbody tr').slice(-1)[0] || '').slice(0, 40),
    dd: n('#pb-dd tbody tr'), area: n('#pb-weights path'), weights: (document.querySelector('#pb-weights svg') || {innerHTML: ''}).innerHTML.length,
    rebal: n('#pb-rebal tbody tr'), rebal0: (rows('#pb-rebal tbody tr')[0] || '').slice(0, 160), attr: (t('pb-attr') || '').slice(0, 300), attrRows: n('#pb-attr tbody tr'),
    budget: (t('pb-budget') || '').slice(0, 400), hedge: (t('pb-hedge') || '').slice(0, 400), views: (t('pb-views') || '').slice(0, 500), viewRows: n('#pb-views tbody tr'),
    assets: n('#pb-assets tbody tr'), limits: (t('pb-l-out') || '').slice(0, 300), hold: (t('pb-hold-out') || '').slice(0, 500), holdRows: n('#pb-hold-out tbody tr'),
    all: document.body.innerText, wide: document.documentElement.scrollWidth - document.documentElement.clientWidth,
    gate: document.documentElement.classList.contains('jh-landing-on') }; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url, raw=False):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=30) as resp:
        b = resp.read()
        return b if raw else b.decode("utf-8", "replace")


def main():
    from ops_report import report
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.section("1. the site serves the page and today's document")
        page_ok, doc = False, None
        while time.time() - T0 < 40 * 60:
            try:
                html = fetch("%s/portfolio-builder.html?nocache=%d" % (BASE, time.time() * 1000))
                js = fetch("%s/jh-portfolio-builder.js?nocache=%d" % (BASE, time.time() * 1000))
                b = fetch(DOC + "?t=%d" % (time.time() * 1000), raw=True)
                doc = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
                if "pb-compare" in html and "momentum ÷ volatility" in js and doc.get("today"):
                    page_ok = True
                    break
            except Exception as e:  # noqa: BLE001
                r.log("waiting: %s" % str(e)[:120])
            time.sleep(30)
        if not check(page_ok, "the site serves portfolio-builder.html, its script and data/portfolio-builder.json"):
            sys.exit(1)
        r.log("document %s, as of %s, picker %s" % (doc.get("generated_at"), doc.get("as_of"), bool(doc["today"].get("picker"))))
        A = load("ops_6846")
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

            def until(page, test, tries=80, step=500):
                x = look(page)
                for _ in range(tries):
                    if test(x):
                        return x
                    page.wait_for_timeout(step)
                    x = look(page)
                return x

            def snap(page, name, sel=None, quality=60):
                if sel:
                    page.evaluate("(s) => { const e = document.querySelector(s); if (e) e.scrollIntoView({ block: 'start' }); }", sel)
                    page.wait_for_timeout(400)
                shots[name] = page.screenshot(type="jpeg", quality=quality)

            def click(page, sel):
                page.evaluate("(s) => { const e = document.querySelector(s); if (e) { e.scrollIntoView({ block: 'center' }); e.dispatchEvent(new MouseEvent('click', {bubbles: true})); } }", sel)
                page.wait_for_timeout(700)

            def typed(page, sel, text):
                page.evaluate("([s, v]) => { const e = document.querySelector(s); e.value = v; e.dispatchEvent(new Event('input', {bubbles: true})); }", [sel, text])
                page.wait_for_timeout(700)

            r.section("2. desktop")
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:180]))
            page.goto("%s/portfolio-builder.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            x = until(page, lambda x: (x.get("st") or {}).get("loaded") and (x.get("paths") or 0) >= 4 and x.get("attrRows"))
            r.log("status: %s" % x.get("status"))
            r.log("tiles: %s" % x.get("tiles"))
            r.log("allocation first row: %s | mix: %s" % (x.get("alloc0"), x.get("mix")))
            for row in x.get("cmpAll") or []:
                r.log("compare: %s" % row)
            r.log("rebalancing first: %s" % x.get("rebal0"))
            r.log("risk budget: %s" % x.get("budget"))
            r.log("hedge: %s" % x.get("hedge"))
            r.log("views: %s" % x.get("views"))
            text = x.get("all") or ""
            bad = [w for w in ("NaN", "undefined", "object Object", "Infinity") if w in text]
            check(not bad, "no NaN / undefined on the page (%s)" % bad)
            check((x.get("st") or {}).get("methods", 0) >= 8, "%s methods tested" % (x.get("st") or {}).get("methods"))
            check(x.get("cmp0cls") == "ps-pin" and "S&P 500" in (x.get("cmp0") or ""), "S&P 500 first in the comparison: %s" % x.get("cmp0"))
            check((x.get("alloc") or 0) >= 3, "allocation table: %s rows" % x.get("alloc"))
            check((x.get("paths") or 0) >= 4, "growth chart: %s lines" % x.get("paths"))
            check((x.get("years") or 0) >= 30 and (x.get("yearsLast") or "").startswith("1996"), "each-year grid: %s years, oldest %s" % (x.get("years"), x.get("yearsLast")))
            check((x.get("dd") or 0) >= 3 and (x.get("area") or 0) >= 3 and (x.get("rebal") or 0) >= 5, "worst falls %s, weights %s bands, rebalancing %s rules" % (x.get("dd"), x.get("area"), x.get("rebal")))
            vt = (x.get("views") or "").lower()
            check("trend rule + picker" in vt and "25% of the trust" in vt and "picker estimate" in vt and "like months" in vt and "momentum ÷ volatility" in vt, "views section: picker at 25%% of the trust, Picker estimate column with like months, momentum in volatilities: %s" % vt[:900])
            check((x.get("viewRows") or 0) >= 10 and (x.get("assets") or 0) >= 10, "views %s rows, funds %s rows" % (x.get("viewRows"), x.get("assets")))
            snap(page, "1-pick", "#pb-status")
            snap(page, "2-alloc", "#pb-alloc")
            click(page, '[data-pick="bl_growth"]')
            y = look(page)
            check(y.get("allocText") != x.get("allocText") or y.get("tiles") != x.get("tiles"), "Growth pick redraws the allocation")
            snap(page, "3-budget", "#s-budget")
            snap(page, "4-hedge", "#s-hedge")
            snap(page, "5-test", "#s-test")
            click(page, '[data-chart="yoy"]')
            y2 = look(page)
            check(y2.get("chart") != x.get("chart"), "year-over-year view redraws the chart")
            snap(page, "6-test-yoy", "#s-test")
            click(page, '[data-chart="dd"]')
            snap(page, "7-test-falls", "#s-test")
            click(page, '[data-m="hrp"]')
            y3 = look(page)
            check(y3.get("paths") != y2.get("paths") or y3.get("chart") != y2.get("chart"), "a method button takes its line off")
            click(page, '[data-yr="vs"]')
            y4 = look(page)
            check(y4.get("yearsText") != x.get("yearsText"), "years against the S&P 500 redraw the grid")
            snap(page, "8-years", "#s-years")
            snap(page, "9-falls", "#s-dd")
            click(page, '[data-w="hrp"]')
            y5 = look(page)
            check(y5.get("weights") != x.get("weights"), "risk parity weights redraw")
            snap(page, "10-weights", "#s-weights")
            snap(page, "11-rebal", "#s-rebal")
            click(page, '[data-a="hrp"]')
            y6 = look(page)
            check(y6.get("attr") != x.get("attr"), "what made money redraws for risk parity")
            snap(page, "12-attr", "#s-attr")
            snap(page, "13-views", "#s-views")
            page.evaluate("() => { const e = document.getElementById('pb-l-vol'); e.value = 6; e.dispatchEvent(new Event('input', {bubbles: true})); }")
            click(page, '#pb-l-run')
            y7 = until(page, lambda y: any(w in (y.get("limits") or "") for w in ("Solved", "stopped", "No mix", "cannot")), tries=30)
            check("Solved" in (y7.get("limits") or ""), "your limits solve in the browser: %s" % (y7.get("limits") or "")[:200])
            snap(page, "14-limits", "#s-limits")
            typed(page, "#pb-hold", "VOO 40000\nIEF 25000\nGLD 10000\nIBIT 3000\nCASH 12000")
            y8 = look(page)
            check((y8.get("holdRows") or 0) >= 3, "a typed sample list gives drift and trades: %s rows (%s)" % (y8.get("holdRows"), (y8.get("hold") or "")[:200]))
            snap(page, "15-holdings", "#s-holdings")
            y9 = look(page)
            bad = [w for w in ("NaN", "undefined", "object Object", "Infinity") if w in (y9.get("all") or "")]
            check(not bad, "still no NaN / undefined after the clicks (%s)" % bad)
            check(x.get("wide", 1) <= 0 and not x.get("gate"), "nothing off the side (%s px), no sign-in gate" % x.get("wide"))
            check(not errs, "no script error on the page%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("3. a phone's width")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs3 = []
            page.on("pageerror", lambda e: errs3.append(str(e)[:180]))
            page.goto("%s/portfolio-builder.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            y = until(page, lambda y: (y.get("st") or {}).get("loaded") and (y.get("paths") or 0) >= 4)
            check(y.get("cmp0cls") == "ps-pin", "phone: S&P 500 first")
            check(y.get("wide", 1) <= 0, "on a phone nothing runs off the side (%s px)" % y.get("wide"))
            snap(page, "16-phone-pick", "#pb-status", quality=55)
            snap(page, "17-phone-test", "#s-test", quality=55)
            snap(page, "18-phone-years", "#s-years", quality=55)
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
        if fails:
            sys.exit(1)
        r.ok("portfolio builder page works on the live site: %s/portfolio-builder.html" % BASE)


if __name__ == "__main__":
    main()

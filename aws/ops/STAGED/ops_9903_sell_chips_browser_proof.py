#!/usr/bin/env python3
"""ops 9903 - the sell chip (Sell / Watch / Hold) on the pick pages in a real browser.

Khalid, 2026-12-17 05:31 UTC: "And also we should add stratgies about when to sell not only when to buy".
  Asset picker, opportunity finder, portfolio builder and risk versus reward pages load jh-sell-rules.js with
  data-sell-auto: each listed row should carry a chip after its ticker. Counts chips, reads a few, screenshots each
  page at desktop width and one at a phone's width, and checks for script errors.
Screenshots go in the report (SHOT blocks). The sign-in held in the browser is made up (no account is touched).
Reads only.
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
NAME = "ops_9903_sell_chips_browser_proof"
BUCKET = "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
LOOK = """() => { const chips = [...document.querySelectorAll('.jh-sell-chip')];
  return { chips: chips.length, sample: chips.slice(0, 8).map(c => { const tr = c.closest('tr'); return (tr ? tr.innerText.replace(/\\s+/g, ' ').trim().slice(0, 70) : '') + ' => ' + c.textContent + ' | ' + (c.title || '').slice(0, 120); }),
    rows: document.querySelectorAll('tr[data-s]').length, trs: document.querySelectorAll('tr').length, script: !!window.JHSell,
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


PAGES = [("asset-picker.html", "tr[data-s]"), ("opportunity-finder.html", "tr[data-s]"), ("portfolio-builder.html", "tr"), ("risk-reward.html", "tr[data-s]")]


def main():
    from ops_report import report
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 9903 - sell chips on the pick pages")
        for pg, _ in PAGES:
            check("data-sell-auto" in fetch(BASE + "/" + pg + "?t=%d" % (time.time() * 1000)), "%s loads the sell chip script" % pg)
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

            def bad_words(text):
                return [w for w in ("NaN", "undefined", "object Object", "Infinity") if w in (text or "")]

            r.section("desktop")
            for pg, sel in PAGES:
                ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
                ctx.add_init_script(held)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e: errs.append(str(e)[:180]))
                page.goto("%s/%s?nocache=%d" % (BASE, pg, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                x = until(page, lambda x: (x.get("chips") or 0) > 0, tries=60, step=500)
                page.wait_for_timeout(2500)
                x = look(page)
                r.log("%s: %s chips, %s rows with data-s, %s rows, JHSell %s" % (pg, x.get("chips"), x.get("rows"), x.get("trs"), x.get("script")))
                for s in x.get("sample") or []:
                    r.log("  " + s)
                check((x.get("chips") or 0) >= 5, "%s: %s sell chips drawn" % (pg, x.get("chips")))
                check(x.get("wide", 1) <= 0, "%s: nothing off the side (%s px)" % (pg, x.get("wide")))
                check(not errs, "%s: no script error%s" % (pg, (": " + "; ".join(errs[:3])) if errs else ""))
                page.evaluate("() => { const c = document.querySelector('.jh-sell-chip'); if (c) c.scrollIntoView({ block: 'center' }); }")
                page.wait_for_timeout(500)
                shots[pg.replace(".html", "")] = page.screenshot(type="jpeg", quality=60)
                ctx.close()
            r.section("a phone's width")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
            ctx.add_init_script(held)
            page = ctx.new_page()
            page.goto("%s/asset-picker.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            y = until(page, lambda y: (y.get("chips") or 0) > 0, tries=60, step=500)
            check(y.get("wide", 1) <= 0, "asset picker on a phone: nothing off the side (%s px), %s chips" % (y.get("wide"), y.get("chips")))
            page.evaluate("() => { const c = document.querySelector('.jh-sell-chip'); if (c) c.scrollIntoView({ block: 'center' }); }")
            page.wait_for_timeout(500)
            shots["phone-asset-picker"] = page.screenshot(type="jpeg", quality=55)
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


if __name__ == "__main__":
    main()

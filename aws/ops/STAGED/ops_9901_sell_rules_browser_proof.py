#!/usr/bin/env python3
"""ops 9901 - sell.html (When to sell) in a real browser, desktop and a phone's width.

Khalid, 2026-12-17 05:31 UTC: "And also we should add stratgies about when to sell not only when to buy".
  1. the site serves sell.html and its script; the engine's two documents are there
  2. desktop: every section drawn, S&P 500 first, buttons redraw, no script error, no NaN
  3. a phone's width: nothing off the side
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
NAME = "ops_9901_sell_rules_browser_proof"
BUCKET = "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
LOOK = """() => { const t = id => { const e = document.getElementById(id); return e ? e.innerText.replace(/\\s+/g, ' ').trim() : null; }, n = s => document.querySelectorAll(s).length,
  rows = s => [...document.querySelectorAll(s)].map(r => r.innerText.replace(/\\s+/g, ' ').trim()), html = id => (document.getElementById(id) || {innerHTML: ''}).innerHTML.length;
  return { ready: document.documentElement.getAttribute('data-sr-ready'), status: t('sr-status'), tiles: (t('sr-tiles') || '').slice(0, 900), breadth: (t('sr-breadth') || '').slice(0, 300),
    board: n('#sr-board tbody tr'), board0: rows('#sr-board tbody tr')[0] || '', boardTop: rows('#sr-board tbody tr').slice(0, 6), boardHtml: html('sr-board'), boardNote: t('sr-board-note'),
    ypaths: n('#sr-years svg path, #sr-years svg rect'), yearsHtml: html('sr-years'), yrows: n('#sr-years-table tbody tr'), yr0: rows('#sr-years-table tbody tr')[0] || '',
    grid: n('#sr-grid tbody tr'), grid0: rows('#sr-grid tbody tr')[0] || '', sig: n('#sr-signals tbody tr'), sig0: rows('#sr-signals tbody tr')[0] || '', sigTop: rows('#sr-signals tbody tr').slice(1, 6),
    sigNote: t('sr-signals-note'), research: n('#sr-research tbody tr'), sources: (t('sr-sources') || '').slice(0, 1500),
    all: document.body.innerText, wide: document.documentElement.scrollWidth - document.documentElement.clientWidth,
    gate: document.documentElement.classList.contains('jh-landing-on') }; }"""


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
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 9901 - When to sell page in a real browser")
        r.section("1. the site serves the page and the documents")
        page_ok = False
        for _ in range(40):
            try:
                if 'id="sr-signals"' in fetch(BASE + "/sell.html?t=%d" % (time.time() * 1000)) and "data-sr-ready" in fetch(BASE + "/jh-sell-rules.js?t=%d" % (time.time() * 1000)):
                    page_ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(15)
        if not check(page_ok, "the site serves sell.html and its script"):
            sys.exit(1)
        for key in ("data/sell-rules.json", "data/sell-signals.json"):
            try:
                d = json.loads(fetch(BASE + "/" + key + "?t=%d" % (time.time() * 1000)))
                check(True, "%s served, written %s" % (key, d.get("generated_at")))
            except Exception as e:  # noqa: BLE001
                check(False, "%s not served: %s" % (key, str(e)[:120]))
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

            r.section("2. desktop")
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:180]))
            page.goto("%s/sell.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            x = until(page, lambda x: bool(x.get("ready")))
            for k in ("status", "tiles", "breadth", "board0", "boardTop", "boardNote", "yr0", "grid0", "sig0", "sigTop", "sigNote", "sources"):
                r.log("%s: %s" % (k, x.get(k)))
            check(x.get("ready"), "page drawn")
            check(not bad_words(x.get("all")), "no NaN / undefined on the page (%s)" % bad_words(x.get("all")))
            check("S&P 500" in (x.get("tiles") or ""), "S&P 500 tiles at the top")
            check((x.get("board") or 0) >= 15, "rule scoreboard: %s rows" % x.get("board"))
            check((x.get("ypaths") or 0) >= 3 and (x.get("yrows") or 0) >= 20, "year chart %s marks, year table %s rows" % (x.get("ypaths"), x.get("yrows")))
            check((x.get("grid") or 0) >= 15, "asset-class grid: %s rows" % x.get("grid"))
            check((x.get("sig") or 0) >= 50 and ("SPY" in (x.get("sig0") or "") or "S&P 500" in (x.get("sig0") or "")), "signals: %s rows, first %s" % (x.get("sig"), (x.get("sig0") or "")[:80]))
            check((x.get("research") or 0) >= 10, "research table: %s rows" % x.get("research"))
            snap(page, "1-now", "#s-now")
            snap(page, "2-board", "#s-board")
            click(page, '#sr-set button[data-k="all"]')
            y = look(page)
            check(y.get("boardHtml") != x.get("boardHtml"), "every-buy set redraws the scoreboard")
            click(page, '#sr-cls button[data-k="stock"]')
            y2 = look(page)
            r.log("stocks board: %s" % y2.get("boardTop"))
            check(y2.get("boardHtml") != y.get("boardHtml"), "asset-class button redraws the scoreboard")
            snap(page, "3-board-stocks-all", "#s-board")
            click(page, '#sr-set button[data-k="picks"]')
            click(page, '#sr-cls button[data-k="all"]')
            snap(page, "4-years", "#s-years")
            z = look(page)
            click(page, "#sr-yoy")
            z2 = look(page)
            check(z2.get("yearsHtml") != z.get("yearsHtml"), "change-on-a-year view redraws the year chart")
            click(page, '#sr-metric button[data-k="cvar"]')
            snap(page, "5-years-worst-yoy", "#s-years")
            snap(page, "6-grid", "#s-grid")
            snap(page, "7-signals", "#s-signals")
            click(page, '#sr-fv button[data-k="Sell"]')
            s1 = look(page)
            r.log("Sell filter: %s rows | %s" % (s1.get("sig"), s1.get("sigTop")))
            snap(page, "8-signals-sell", "#s-signals")
            snap(page, "9-research", "#s-research")
            snap(page, "10-sources", "#s-sources")
            check(x.get("wide", 1) <= 0 and not x.get("gate"), "nothing off the side (%s px), no sign-in gate" % x.get("wide"))
            check(not errs, "no script error on the page%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("3. a phone's width")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs3 = []
            page.on("pageerror", lambda e: errs3.append(str(e)[:180]))
            page.goto("%s/sell.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            y = until(page, lambda y: bool(y.get("ready")))
            check(y.get("wide", 1) <= 0, "on a phone: nothing runs off the side (%s px)" % y.get("wide"))
            snap(page, "p1-top", None, quality=55)
            snap(page, "p2-signals", "#s-signals", quality=55)
            check(not errs3, "on a phone: no script error%s" % ((": " + "; ".join(errs3[:3])) if errs3 else ""))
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
        r.ok("the When to sell page works on the live site: %s/sell.html" % BASE)


if __name__ == "__main__":
    main()

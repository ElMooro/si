#!/usr/bin/env python3
"""ops 7682 - re-runnable: the world indices monitor on the live site, in a real browser.

Khalid, 2026-12-12: "Add world indices monitor and under watch you should add one visual that tells me how advanced
indices, emerging markets, front tier markets, hong kong, s korea, japan markets are doing and then one indice that
combines all of them. ... I like to monitor global indices breadth"

  1. the site serves world-indices.html, jh-world-indices.js and data/world-indices.json
  2. desktop width: the breadth board (six groups and every market combined), tiles, the history chart since 1995 with
     year change bars, every market with the United States first, Hong Kong / Korea / Japan tables, states, movers, the
     test; group buttons, spans, tier filters and a market's own chart work; pointing at the chart shows a week;
     nothing off the side; no script error
  3. a phone's width: nothing off the side

Screenshots are kept in the report (SHOT blocks).
"""
from pathlib import Path
import base64
import gzip
import importlib.util
import io
import json
import re
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7682_world_indices_live_proof_2"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-world-indices"
FILES = ("lambda_function.py", "wi_core.py", "wi_universe.py")
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
LOOK = """() => { const n = s => document.querySelectorAll(s).length;
  const yrs = [...document.querySelectorAll('#wi-chart svg text.wi-yr')].map(x => x.textContent).filter(x => /^\\d{4}$/.test(x));
  const syms = [...document.querySelectorAll('#wi-markets [data-wi-mkt]')].map(b => b.getAttribute('data-wi-mkt'));
  return { status: (document.getElementById('wi-status') || {}).innerText, groups: n('#wi-board button.wi-brow'), bars: n('#wi-board .wi-stack i'),
    board: [...document.querySelectorAll('#wi-board button.wi-brow')].map(b => b.innerText.replace(/\\s+/g, ' ').slice(0, 160)),
    tiles: n('#wi-tiles > *'), chart: n('#wi-chart svg'), yoy: /change from a year before/.test((document.getElementById('wi-chart') || {}).innerHTML || ''),
    years: yrs.slice(0, 1).concat(yrs.slice(-1)), markets: n('#wi-markets tbody tr'), first: syms.slice(0, 3), singles: n('#wi-singles tbody tr'),
    states: n('#wi-states .wi-list'), movers: n('#wi-movers tbody tr'), test: n('#wi-test tbody tr'), title: (document.getElementById('wi-chart-title') || {}).innerText,
    mkt: n('#wi-mkt-chart svg'), mktTitle: (document.getElementById('wi-mkt-title') || {}).innerText,
    nan: /NaN|undefined|\\[object Object\\]/.test((document.getElementById('wi-host') || {}).innerHTML || ''),
    tiles_text: [...document.querySelectorAll('#wi-tiles > *')].map(t => t.innerText.replace(/\\s+/g, ' ').slice(0, 260)),
    colors: [...document.querySelectorAll('#wi-board .wi-stack i')].slice(0, 6).map(i => i.className + '=' + getComputedStyle(i).backgroundColor),
    over: (() => { const cw = document.documentElement.clientWidth; const out = [];
      document.querySelectorAll('body *').forEach(el => { const r = el.getBoundingClientRect(); if (r.width && r.right > cw + 1) {
        const kids = [...el.children].some(c => c.getBoundingClientRect().right > cw + 1); if (!kids) out.push((el.tagName + '#' + el.id + '.' + String(el.className).slice(0, 40) + ' ' + Math.round(r.right - cw)).slice(0, 90)); } });
      return out.slice(0, 8); })(),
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

        r.heading("ops 7682 - the world indices monitor, live, in a real browser")
        r.section("1. the site serves the page, its module and the document")
        ok, live = False, {}
        for _ in range(45):
            try:
                page_html = fetch(BASE + "/world-indices.html?t=%d" % (time.time() * 1000))
                mod = fetch(BASE + "/jh-world-indices.js?t=%d" % (time.time() * 1000))
                live = json.loads(fetch(BASE + "/data/world-indices.json?t=%d" % (time.time() * 1000)))
                if "JHWorldIndices.mount" in page_html and "wi-s-booming" in page_html and "wi-yr" in mod and (live.get("head") or {}).get("world_net") is not None:
                    ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(ok, "the site serves world-indices.html, jh-world-indices.js and a document with a world reading"):
            sys.exit(1)
        h = live.get("head") or {}
        r.kv(as_of=h.get("as_of"), world=h.get("world_net"), label=h.get("world_label"), markets=h.get("world_n"), generated=live.get("generated"))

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
                    if x.get("chart") and x.get("markets"):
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
            page.goto("%s/world-indices.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            page.wait_for_timeout(2500)
            x = settle(page)
            r.log("status: %s" % x.get("status"))
            for b in x.get("board") or []:
                r.log("   board: " + b)
            for t in x.get("tiles_text") or []:
                r.log("   tile: " + t)
            r.log("rows: markets %s, singles %s, states %s, movers %s, test %s; chart years %s; first %s" % (x.get("markets"), x.get("singles"), x.get("states"), x.get("movers"), x.get("test"), x.get("years"), x.get("first")))
            check(x.get("groups") == 7 and x.get("bars", 0) >= 8, "the breadth board: %s rows, %s bar pieces" % (x.get("groups"), x.get("bars")))
            check(any("Every market combined" in b for b in x.get("board") or []), "every market combined is on the board")
            check(x.get("tiles", 0) >= 6, "%s tiles" % x.get("tiles"))
            check(x.get("chart") == 1 and x.get("yoy"), "the history chart is drawn with year change bars")
            check((x.get("years") or ["9999"])[0] <= "1997", "the history starts in %s" % (x.get("years") or ["?"])[0])
            check((x.get("first") or [None])[0] == "^GSPC", "the United States first (%s)" % x.get("first"))
            check(x.get("markets", 0) >= 40 and x.get("singles", 0) >= 6 and x.get("states") == 5 and x.get("movers", 0) >= 6 and x.get("test", 0) >= 5, "tables filled")
            check(not x.get("nan"), "no broken values on the page")
            r.log("colors %s; over %s" % (x.get("colors"), x.get("over")))
            check(x.get("wide", 1) <= 0, "nothing off the side (%s px)" % x.get("wide"))
            shots["1-top"] = page.screenshot(type="jpeg", quality=60)
            page.evaluate("() => document.getElementById('s-line').scrollIntoView({ block: 'start' })")
            box = page.evaluate("() => { const b = document.querySelector('#wi-chart svg').getBoundingClientRect(); return [b.x, b.y, b.width, b.height]; }")
            page.mouse.move(box[0] + box[2] * 0.4, box[1] + box[3] * 0.5)
            page.wait_for_timeout(300)
            tip = page.evaluate("() => (document.getElementById('wi-tip') || {}).innerText")
            check(bool(tip and re.search(r"\d{4}", tip) and "net" in tip), "pointing at the chart shows a week: %s" % (tip or "")[:200])
            shots["2-chart"] = page.screenshot(type="jpeg", quality=60)
            seen = []
            for sel in ('[data-wi-pick="emerging"]', '[data-wi-span="2021-12-01"]', '[data-wi-pick="JP"]', '[data-wi-pick="world"]', '[data-wi-span="0000"]'):
                page.click(sel)
                page.wait_for_timeout(400)
                y = look(page)
                seen.append((sel, y.get("chart"), y.get("title")))
            r.log("buttons: %s" % seen)
            check(all(s[1] == 1 for s in seen) and "EMERGING" in (seen[0][2] or "").upper() and "JAPAN" in (seen[2][2] or "").upper(), "group buttons and spans redraw")
            page.click('[data-wi-tier="EM"]')
            page.wait_for_timeout(300)
            y = look(page)
            check(y.get("markets", 0) >= 10 and (y.get("first") or [None])[0] != "^GSPC", "the emerging filter shows %s markets" % y.get("markets"))
            page.click('[data-wi-tier="all"]')
            page.click('#wi-markets [data-wi-mkt="^N225"]')
            page.wait_for_timeout(300)
            y = look(page)
            for _ in range(30):
                if y.get("mkt"):
                    break
                page.wait_for_timeout(500)
                y = look(page)
            check(y.get("mkt") == 1 and "japan" in (y.get("mktTitle") or "").lower(), "a market's own chart since 1995: %s" % y.get("mktTitle"))
            shots["3-market"] = page.screenshot(type="jpeg", quality=60)
            page.evaluate("() => document.getElementById('s-board').scrollIntoView({ block: 'start' })")
            page.wait_for_timeout(300)
            shots["4-markets"] = page.screenshot(type="jpeg", quality=60)
            page.evaluate("() => document.getElementById('s-asia').scrollIntoView({ block: 'start' })")
            page.wait_for_timeout(300)
            shots["5-asia-states"] = page.screenshot(type="jpeg", quality=60)
            page.evaluate("() => document.getElementById('s-test').scrollIntoView({ block: 'start' })")
            page.wait_for_timeout(300)
            shots["6-test"] = page.screenshot(type="jpeg", quality=60)
            check(not errs, "no script error%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("3. a phone's width")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs3 = []
            page.on("pageerror", lambda e: errs3.append(str(e)[:180]))
            page.goto("%s/world-indices.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            page.wait_for_timeout(2500)
            y = settle(page)
            r.log("phone over %s" % (y.get("over"),))
            check(y.get("chart") == 1 and y.get("wide", 1) <= 0, "on a phone the page draws and nothing runs off the side (%s px)" % y.get("wide"))
            shots["7-phone"] = page.screenshot(type="jpeg", quality=55)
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
            r.ok("the world indices monitor works live")
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

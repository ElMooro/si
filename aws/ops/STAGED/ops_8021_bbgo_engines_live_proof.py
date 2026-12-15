#!/usr/bin/env python3
"""ops 8021 - read only, re-runnable: every main engine is a Bloomberg GO command, live on justhodl.ai.

Khalid, 2026-12-15: "Also i want you to add all my popular and useful and important engines such as repo, heatmaps,
Leaders etc to bloomberg go i like it that design i feel like it organize them better"

  1. the site serves the new command catalogue and GO page; every command's page answers
  2. desktop width: the board draws Popular, then Leaders with the S&P 500 first, then the heat maps; the filter and
     Enter open REPO; a click on LEAD opens the leaders page
  3. inside the chart: the command bar opens REPO in the overlay; chart.html?fn=SPMAP opens the S&P 500 market map
  4. a phone's width: two columns, nothing off the side

Pictures are kept in the report (SHOT blocks). Nothing is written, nothing is invoked.
"""
from pathlib import Path
import base64
import gzip
import importlib.util
import re
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_8021_bbgo_engines_live_proof"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
SRC = (ROOT / "jh-chart-bbgo.js").read_text()
HREFS = sorted(set(re.findall(r'href: "([^"]+)"', SRC)))
LOOK = """() => { const secs = [...document.querySelectorAll('#board .grp')];
  const vis = [...document.querySelectorAll('#board .fn')].filter(b => !b.classList.contains('hide'));
  const grid = document.querySelector('#board .grp:not(.pop) .grid');
  return { groups: secs.map(s => (s.querySelector('h2') || {}).innerText || ''),
    shown: secs.filter(s => !s.classList.contains('hide')).map(s => ((s.querySelector('h2') || {}).innerText || '').replace(/\\s+/g, ' ')),
    buttons: document.querySelectorAll('#board .fn').length, visible: vis.map(b => b.getAttribute('data-fn')).slice(0, 30),
    leaders: [...document.querySelectorAll('#g-leaders-strength .fn')].map(b => b.getAttribute('data-fn')).slice(0, 5),
    heat: [...document.querySelectorAll('#g-heat-maps .fn')].map(b => b.getAttribute('data-fn')).slice(0, 5),
    popular: [...document.querySelectorAll('#g-popular .fn')].map(b => b.getAttribute('data-fn')),
    chips: document.querySelectorAll('#chips a').length, hint: (document.getElementById('hint') || {}).innerText || '',
    h1: (document.querySelector('h1') || {}).innerText || '', topBadge: !!document.querySelector('.top .jh-secbadge'),
    cols: grid ? getComputedStyle(grid).gridTemplateColumns.split(' ').length : 0,
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, url: location.href }; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=30) as resp:
        raw = resp.read()
    return (gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw).decode("utf-8", "replace")


def status(href):
    url = BASE + href.split("#")[0]
    for _ in range(3):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=30) as resp:
                return href, resp.status
        except urllib.error.HTTPError as e:
            return href, e.code
        except Exception:  # noqa: BLE001
            time.sleep(3)
    return href, 0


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

        r.heading("ops 8021 - every main engine in Bloomberg GO (read only)")
        r.section("1. the site serves the catalogue, the page, and every command's page")
        ok = False
        for _ in range(40):
            try:
                js = fetch(BASE + "/jh-chart-bbgo.js?t=%d" % (time.time() * 1000))
                page = fetch(BASE + "/bb-go.html?t=%d" % (time.time() * 1000))
                ok = 'id: "SPXD"' in js and 'id: "REPO"' in js and "GO.popular" in page and "JUSTHODL &lt;GO&gt;" in page
            except Exception as e:  # noqa: BLE001
                r.log("not yet: %s" % str(e)[:160])
            if ok:
                break
            time.sleep(20)
        if not check(ok, "the site serves the new jh-chart-bbgo.js and bb-go.html"):
            sys.exit(1)
        with ThreadPoolExecutor(8) as ex:
            res = list(ex.map(status, HREFS))
        bad = [(h, s) for h, s in res if s != 200]
        r.log("%s command pages checked" % len(res))
        check(not bad, "every command's page answers (%s of %s)%s" % (len(res) - len(bad), len(res), (": %s" % bad[:12]) if bad else ""))

        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)

            def look(page):
                for _ in range(6):
                    try:
                        return page.evaluate(LOOK)
                    except Exception:  # noqa: BLE001
                        page.wait_for_timeout(700)
                return {}

            def snap(page, key, sel=None):
                try:
                    if sel:
                        el = page.query_selector(sel)
                        if el:
                            el.scroll_into_view_if_needed()
                            page.wait_for_timeout(400)
                    shots[key] = page.screenshot(type="jpeg", quality=50)
                except Exception as e:  # noqa: BLE001
                    r.log("picture %s failed: %s" % (key, str(e)[:120]))

            def go_page(width=1440, height=900):
                ctx = browser.new_context(viewport={"width": width, "height": height}, user_agent=UA, device_scale_factor=2 if width < 600 else 1)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                page.goto("%s/bb-go.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                x = {}
                for _ in range(40):
                    page.wait_for_timeout(400)
                    x = look(page)
                    if x.get("buttons", 0) > 300:
                        break
                return ctx, page, errs, x

            r.section("2. the GO page at desktop width")
            ctx, page, errs, x = go_page()
            r.log("groups %s" % x.get("groups"))
            r.log("popular %s" % x.get("popular"))
            check(x.get("buttons", 0) >= 380, "%s buttons on the board" % x.get("buttons"))
            g = [next((ln.strip() for ln in s.split("\n") if ln.strip() and not re.match(r"^(§[\d.]+|\d+)$", ln.strip())), "").lower() for s in x.get("groups") or []]
            check(g[:3] == ["popular", "leaders & strength", "heat maps"], "Popular, then Leaders, then Heat maps (%s)" % g[:4])
            check((x.get("popular") or [])[:4] == ["SPXD", "LEAD", "SPMAP", "REPO"], "popular row starts S&P 500, leaders, S&P 500 map, repo")
            check((x.get("leaders") or [])[:2] == ["SPXD", "LEAD"], "the S&P 500 tops the leaders group (%s)" % x.get("leaders"))
            check((x.get("heat") or [])[:1] == ["SPMAP"], "the S&P 500 market map tops the heat maps (%s)" % x.get("heat"))
            check("<GO>" in x.get("h1", ""), "the heading reads %r" % x.get("h1"))
            check(not x.get("topBadge"), "no section number on the command bar")
            check(x.get("chips", 0) >= 15, "%s group chips" % x.get("chips"))
            check(x.get("wide", 1) <= 0, "nothing off the side")
            snap(page, "01-top")
            snap(page, "02-heat", "#g-heat-maps")
            snap(page, "03-rates", "#g-rates-credit-plumbing")
            page.fill("#q", "liquidity")
            page.wait_for_timeout(500)
            y = look(page)
            r.log("filter liquidity: %s; hint %r" % (y.get("visible"), y.get("hint")))
            check("LIQD" in (y.get("visible") or []) and "Enter opens" in y.get("hint", ""), "typing liquidity filters the board")
            snap(page, "04-filter")
            page.fill("#q", "repo")
            page.wait_for_timeout(400)
            check("REPO" in look(page).get("hint", ""), "typing repo says Enter opens REPO")
            page.press("#q", "Enter")
            try:
                page.wait_for_url(re.compile(r"/repo\.html"), timeout=30000)
                check(True, "Enter on REPO opens the repo desk")
            except Exception as e:  # noqa: BLE001
                check(False, "Enter on REPO: %s (%s)" % (str(e)[:120], page.url))
            page.wait_for_timeout(2500)
            snap(page, "05-repo")
            check(not errs, "no script error on the GO page%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()
            ctx, page, errs, x = go_page()
            page.click('#g-leaders-strength [data-fn="LEAD"]')
            try:
                page.wait_for_url(re.compile(r"/leaders\.html"), timeout=30000)
                check(True, "a click on LEAD opens leaders vs S&P 500")
            except Exception as e:  # noqa: BLE001
                check(False, "LEAD click: %s (%s)" % (str(e)[:120], page.url))
            page.wait_for_timeout(3000)
            snap(page, "06-leaders")
            ctx.close()

            r.section("3. inside the chart")
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
            page.goto("%s/chart.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(40):
                page.wait_for_timeout(500)
                if page.evaluate("() => !!(window.jhBbGo && document.getElementById('cmdin'))"):
                    break
            page.wait_for_timeout(2500)
            page.evaluate("() => { const k = document.getElementById('cmdk'); if (k) k.className = 'on'; const i = document.getElementById('cmdin'); if (i) { i.value = ''; i.focus(); } }")
            page.keyboard.type("REPO")
            page.keyboard.press("Enter")
            src = None
            for _ in range(20):
                page.wait_for_timeout(500)
                src = page.evaluate("() => { const o = document.getElementById('ws-overlay'); const f = o && o.querySelector('iframe'); return o && /on/.test(o.className) && f ? f.getAttribute('src') : null; }")
                if src:
                    break
            check(src and "/repo.html" in src, "the chart's command bar opens REPO in the overlay (%s)" % src)
            page.wait_for_timeout(3000)
            snap(page, "10-chart-repo")
            ctx.close()
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            page = ctx.new_page()
            page.goto("%s/chart.html?s=SPY&fn=SPMAP&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            src = None
            for _ in range(40):
                page.wait_for_timeout(500)
                src = page.evaluate("() => { const o = document.getElementById('ws-overlay'); const f = o && o.querySelector('iframe'); return o && /on/.test(o.className) && f ? f.getAttribute('src') : null; }")
                if src:
                    break
            check(src and "/market-map.html" in src, "chart.html?fn=SPMAP opens the S&P 500 market map (%s)" % src)
            page.wait_for_timeout(3500)
            snap(page, "11-chart-spmap")
            ctx.close()
            check(not errs, "no script error from GO on the chart%s" % ((": " + "; ".join(errs[:3])) if errs else ""))

            r.section("4. a phone's width")
            ctx, page, errs, y = go_page(390, 844)
            check(y.get("cols") == 2, "two columns on a phone (%s)" % y.get("cols"))
            check(y.get("wide", 1) <= 0, "on a phone nothing runs off the side (%s px)" % y.get("wide"))
            snap(page, "20-phone-top")
            snap(page, "21-phone-leaders", "#g-leaders-strength")
            page.fill("#q", "heat")
            page.wait_for_timeout(400)
            snap(page, "22-phone-filter")
            check(not errs, "on a phone no script error%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for j in range(0, len(b64), 3000):
                r.lines.append(b64[j:j + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), screenshots=len(shots), commands=len(HREFS))
        if not fails:
            r.ok("every main engine opens from Bloomberg GO")
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

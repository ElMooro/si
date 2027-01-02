#!/usr/bin/env python3
"""ops 7586 - re-runnable, read only: the new and changed pages on the live site, in a real browser.

Khalid, 2026-12-12: "manufacturing and capacity utilization and industrial output should have their own engine ... check if
there is anything you need to add to us treasury auctions and how much treasuries fed is buying every week and overnight
repo market"

  1. manufacturing.html: status, tiles, the S&P 500 row first in output, capacity, orders, surveys, jobs, metals, world
     (United States first), every chart drawn (each span, the country picker), the test and sources; no broken values
  2. treasury-buyers.html: tiles, the Fed week by week (newest first), operations, auction buyers (all auctions first),
     investor class (total first), repo, every chart drawn
  3. industry-cycle.html, auctions.html, repo.html, securities-held-outright.html: each still loads with no script error
     and shows its new link
  4. chart.html: the Manufacturing button sits right after Unemployment and opens the page in the chart's workspace
  5. a phone's width for both new pages

Nothing is written; screenshots are kept in the report (SHOT blocks).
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
NAME = "ops_7586_manufacturing_treasury_buyers_browser_proof"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
COMMON = """const t = id => { const e = document.getElementById(id); return e ? e.innerText.replace(/\\s+/g, ' ').trim() : ''; };
  const n = s => document.querySelectorAll(s).length;
  const first = s => { const e = document.querySelector(s); return e ? e.innerText.replace(/\\s+/g, ' ').trim().slice(0, 160) : ''; };
  const body = document.body.innerText;
  const base = { broken: (body.match(/\\bundefined\\b|\\bNaN\\b|\\[object Object\\]/g) || []).length,
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, gate: document.documentElement.classList.contains('jh-landing-on') };"""
MF = "() => { " + COMMON + """
  const charts = Object.fromEntries(['out', 'cu', 'score', 'orders', 'reg', 'metals', 'jobs', 'hours', 'world'].map(k => [k, n('#mf-chart-' + k + ' svg polyline')]));
  return Object.assign(base, { status: t('mf-status').slice(0, 400), tiles: [...document.querySelectorAll('#mf-tiles .ws-tile')].map(e => e.innerText.replace(/\\s+/g, ' ').trim().slice(0, 160)),
    out1: first('#mf-output tbody tr'), out2: first('#mf-output tbody tr:nth-child(2)'), outRows: n('#mf-output tbody tr'), cuRows: n('#mf-capacity tbody tr'),
    orders: n('#mf-orders tbody tr'), surveys: n('#mf-surveys tbody tr'), jobs: n('#mf-jobs tbody tr'), freight: n('#mf-freight tbody tr'),
    metals: n('#mf-metals-table tbody tr'), metalsText: t('mf-metals').slice(0, 500), world1: first('#mf-world tbody tr'), worldRows: n('#mf-world tbody tr'),
    forward: t('mf-forward').slice(0, 300), test: t('mf-test').slice(0, 300), sources: t('mf-sources').slice(0, 400), charts: charts,
    picks: n('#mf-pick-area option') + n('#mf-pick-area button'), spans: [...document.querySelectorAll('#mf-host [data-mc-span]')].length }); }"""
TB = "() => { " + COMMON + """
  const charts = Object.fromEntries(['hold', 'buy', 'auc', 'ic', 'gcf', 'gap'].map(k => [k, n('#tb-chart-' + k + ' svg polyline')]));
  return Object.assign(base, { status: t('tb-status').slice(0, 400), tiles: [...document.querySelectorAll('#tb-tiles .ws-tile')].map(e => e.innerText.replace(/\\s+/g, ' ').trim().slice(0, 160)),
    week1: first('#tb-weekly tbody tr'), weeks: n('#tb-weekly tbody tr'), ops: n('#tb-ops tbody tr'), buyers1: first('#tb-buyers tbody tr'), buyers: n('#tb-buyers tbody tr'),
    recent: n('#tb-recent tbody tr'), recent1: first('#tb-recent tbody tr'), ic1: first('#tb-ic tbody tr'), ic: n('#tb-ic tbody tr'), repo: n('#tb-repo tbody tr'), repoText: t('tb-repo').slice(0, 300),
    read: t('tb-read').slice(0, 300), charts: charts }); }"""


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
            (r.ok if ok else r.fail)(str(text)[:1300])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7586 - manufacturing and Treasury buyers pages, in a real browser on the live site")
        r.section("0. the site serves the new files")
        ok = False
        for _ in range(45):
            try:
                ts = int(time.time() * 1000)
                mf, tb = fetch(BASE + "/manufacturing.html?t=%d" % ts), fetch(BASE + "/treasury-buyers.html?t=%d" % ts)
                eng = fetch(BASE + "/jh-chart-engine.js?t=%d" % ts)
                d1, d2 = fetch(BASE + "/data/manufacturing.json?t=%d" % ts), fetch(BASE + "/data/treasury-buyers.json?t=%d" % ts)
                if 'id="mf-host"' in mf and 'id="tb-host"' in tb and "btn-mfg" in eng and '"data_month"' in d1 and '"investor_class"' in d2:
                    ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(ok, "the site serves both pages, both documents and the chart engine with the Manufacturing button"):
            raise SystemExit(1)
        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref

        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)

            def look(page, js):
                for _ in range(6):
                    try:
                        return page.evaluate(js)
                    except Exception:  # noqa: BLE001
                        page.wait_for_timeout(800)
                return {}

            def until(page, js, test, tries=70, step=500):
                x = look(page, js)
                for _ in range(tries):
                    if test(x):
                        return x
                    page.wait_for_timeout(step)
                    x = look(page, js)
                return x

            def snap(page, name, sel=None, quality=60):
                if sel:
                    page.evaluate("(s) => { const e = document.querySelector(s); if (e) e.scrollIntoView({ block: 'start' }); }", sel)
                    page.wait_for_timeout(500)
                shots[name] = page.screenshot(type="jpeg", quality=quality)

            def open_page(path, width=1440, height=900):
                ctx = browser.new_context(viewport={"width": width, "height": height}, user_agent=UA, device_scale_factor=2 if width < 600 else 1)
                ctx.add_init_script(held)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e: errs.append(str(e)[:180]))
                page.goto("%s/%s%snocache=%d" % (BASE, path, "&" if "?" in path else "?", time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                return ctx, page, errs

            r.section("1. manufacturing.html")
            ctx, page, errs = open_page("manufacturing.html")
            x = until(page, MF, lambda x: x.get("outRows") and x.get("worldRows") and all((x.get("charts") or {}).values()))
            r.log("status: %s" % x.get("status"))
            for t in x.get("tiles") or []:
                r.log("   tile: %s" % t)
            check(len(x.get("tiles") or []) >= 8 and (x.get("tiles") or [""])[0].startswith("S&P 500"), "%d tiles, the S&P 500 first" % len(x.get("tiles") or []))
            check(x.get("out1", "").startswith("S&P 500 (SPY)") and x.get("out2", "").startswith("Total industry"), "output: %s | %s" % (x.get("out1"), x.get("out2")))
            check((x.get("outRows") or 0) >= 15 and (x.get("cuRows") or 0) >= 8, "output %s rows, capacity use %s rows" % (x.get("outRows"), x.get("cuRows")))
            check((x.get("orders") or 0) >= 6 and (x.get("surveys") or 0) >= 4 and (x.get("jobs") or 0) >= 3, "orders %s, surveys %s, jobs %s, freight %s rows" % (x.get("orders"), x.get("surveys"), x.get("jobs"), x.get("freight")))
            check((x.get("metals") or 0) >= 10 and "metal" in (x.get("metalsText") or "").lower(), "metals %s rows; %s" % (x.get("metals"), (x.get("metalsText") or "")[:240]))
            check(x.get("world1", "").startswith("United States") and (x.get("worldRows") or 0) >= 20, "world: %s rows, first %s" % (x.get("worldRows"), x.get("world1")[:60]))
            check(all((x.get("charts") or {}).values()), "charts drawn: %s" % x.get("charts"))
            check("industry" in (x.get("sources") or "").lower() or "Federal Reserve" in (x.get("sources") or ""), "sources: %s" % (x.get("sources") or "")[:300])
            check(x.get("broken", 1) == 0, "no broken values on the page (%s)" % x.get("broken"))
            check(x.get("wide", 1) <= 0 and not x.get("gate"), "nothing off the side (%s px), no sign-in gate" % x.get("wide"))
            spans = page.evaluate("() => [...new Set([...document.querySelectorAll('#mf-host [data-mc-span]')].map(b => b.getAttribute('data-mc-span')))]")
            seen = []
            for s in spans[:4]:
                page.click('#mf-host [data-mc-span="%s"] >> nth=0' % s)
                page.wait_for_timeout(500)
                seen.append((s, page.evaluate("() => document.querySelectorAll('#mf-chart-out svg polyline').length")))
            check(not spans or all(v for _, v in seen), "each span redraws: %s" % seen)
            opts = page.evaluate("() => { const s = document.querySelector('#mf-pick-area'); return s && s.tagName === 'SELECT' ? [...s.options].map(o => o.value).slice(0, 4) : []; }")
            if len(opts) > 1:
                page.select_option("#mf-pick-area", opts[1])
                page.wait_for_timeout(600)
                tt = page.evaluate("() => (document.getElementById('mf-chart-world-title') || {}).innerText || ''")
                check(page.evaluate("() => document.querySelectorAll('#mf-chart-world svg polyline').length") > 0, "the country picker redraws (%s): %s" % (opts[1], tt[:80]))
            snap(page, "mf-1-top")
            snap(page, "mf-2-output", "#s-output")
            snap(page, "mf-3-metals", "#s-metals")
            snap(page, "mf-4-charts", "#s-charts")
            check(not errs, "no script error on manufacturing.html%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("2. treasury-buyers.html")
            ctx, page, errs = open_page("treasury-buyers.html")
            x = until(page, TB, lambda x: x.get("weeks") and x.get("ic") and all((x.get("charts") or {}).values()))
            r.log("status: %s" % x.get("status"))
            for t in x.get("tiles") or []:
                r.log("   tile: %s" % t)
            check(len(x.get("tiles") or []) >= 5, "%d tiles" % len(x.get("tiles") or []))
            check((x.get("weeks") or 0) >= 20 and (x.get("ops") or 0) >= 5, "Fed week by week %s rows (newest: %s); operations %s" % (x.get("weeks"), x.get("week1")[:80], x.get("ops")))
            check(x.get("buyers1", "").startswith("All auctions") and (x.get("buyers") or 0) >= 5, "auction buyers: %s" % x.get("buyers1")[:120])
            check((x.get("recent") or 0) >= 10, "recent auctions %s rows, newest %s" % (x.get("recent"), x.get("recent1")[:80]))
            check(x.get("ic1", "").startswith("Total issued") and (x.get("ic") or 0) >= 9, "investor class: %s" % x.get("ic1")[:120])
            check((x.get("repo") or 0) >= 5, "repo %s rows: %s" % (x.get("repo"), x.get("repoText")[:200]))
            check(all((x.get("charts") or {}).values()), "charts drawn: %s" % x.get("charts"))
            check(x.get("broken", 1) == 0, "no broken values on the page (%s)" % x.get("broken"))
            check(x.get("wide", 1) <= 0 and not x.get("gate"), "nothing off the side (%s px), no sign-in gate" % x.get("wide"))
            snap(page, "tb-1-top")
            snap(page, "tb-2-weekly", "#s-weekly")
            snap(page, "tb-3-auctions", "#s-auctions")
            snap(page, "tb-4-ic", "#s-ic")
            snap(page, "tb-5-repo", "#s-repo")
            check(not errs, "no script error on treasury-buyers.html%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("3. the pages that link to them")
            for path, href in (("industry-cycle.html", "/manufacturing.html"), ("auctions.html", "/treasury-buyers.html"),
                               ("repo.html", "/treasury-buyers.html"), ("securities-held-outright.html", "/treasury-buyers.html")):
                ctx, page, errs = open_page(path)
                js = "() => { const a = [...document.querySelectorAll('a[href=\"%s\"]')]; return { links: a.length, shown: a.filter(e => e.offsetParent !== null).length, text: document.body.innerText.length }; }" % href
                y = until(page, js, lambda y: y.get("shown") and y.get("text", 0) > 2000, tries=50)
                page.wait_for_timeout(2500)
                check(y.get("shown", 0) >= 1, "%s shows its link to %s (%s link(s), page text %s characters)" % (path, href, y.get("links"), y.get("text")))
                check(not errs, "no script error on %s%s" % (path, (": " + "; ".join(errs[:3])) if errs else ""))
                snap(page, "link-" + path.split(".")[0], quality=50)
                ctx.close()

            r.section("4. chart.html")
            ctx, page, errs = open_page("chart.html?s=SPY")
            for _ in range(80):
                if page.evaluate("() => !!document.getElementById('btn-mfg')"):
                    break
                page.wait_for_timeout(500)
            order = page.evaluate("() => [...document.querySelectorAll('.wsico.wsdesk')].map(b => b.id)")
            check("btn-mfg" in order and order.index("btn-mfg") == order.index("btn-unemp") + 1, "the Manufacturing button sits right after Unemployment (%d desk buttons)" % len(order))
            page.evaluate("() => { const b = document.getElementById('btn-mfg'); b.scrollIntoView({ block: 'center' }); b.click(); }")
            inside = {}
            for _ in range(60):
                page.wait_for_timeout(500)
                frame = next((f for f in page.frames if "manufacturing" in (f.url or "")), None)
                if frame:
                    try:
                        inside = frame.evaluate("() => ({ rows: document.querySelectorAll('#mf-output tbody tr').length, first: ((document.querySelector('#mf-output tbody tr') || {}).innerText || '').slice(0, 40) })")
                    except Exception:  # noqa: BLE001
                        inside = {}
                    if inside.get("rows"):
                        break
            check(inside.get("rows", 0) >= 10, "the button opens manufacturing.html in the chart's workspace: %s" % inside)
            snap(page, "chart-mfg")
            check(not errs, "no script error on chart.html%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("5. a phone's width")
            for path, js, sel in (("manufacturing.html", MF, "outRows"), ("treasury-buyers.html", TB, "weeks")):
                ctx, page, errs = open_page(path, 390, 844)
                y = until(page, js, lambda y: y.get(sel))
                check(y.get("wide", 1) <= 0, "%s on a phone: nothing runs off the side (%s px)" % (path, y.get("wide")))
                check(not errs, "no script error on %s on a phone%s" % (path, (": " + "; ".join(errs[:3])) if errs else ""))
                snap(page, "phone-" + path.split(".")[0], quality=55)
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
            r.ok("both pages work on the live site: %s/manufacturing.html and %s/treasury-buyers.html" % (BASE, BASE))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""ops 7961 - read only, re-runnable: the market scatter and drawdowns pages work live on justhodl.ai.

Khalid, 2026-12-14: "Keep adding popular features that would enhance my system and also add visuals that would make it
easier to digest the vast data"

  1. the site serves jh-pro-screens2.js and both pages, the commands SCAT DRAW DECL RRSK are in the catalogue, the
     documents are public
  2. in a real browser each page fills, its charts draw, the first table row is the S&P 500, nothing runs off the
     side, no script error; a few presses (a ready-made view, every company, a hover; an asset, a window) still draw
  3. a phone's width on both pages

Pictures are kept in the report (SHOT blocks). Nothing is written, nothing is invoked.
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
NAME = "ops_7961_scatter_drawdowns_live_proof"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
S3 = "https://justhodl-dashboard-live.s3.amazonaws.com"
VER = re.search(r"VERSION = '([0-9.]+)'", (ROOT / "jh-pro-screens2.js").read_text()).group(1)
PAGES = {"market-scatter.html": ("ms-table", "S&P 500"), "drawdowns.html": ("dd-board", "S&P 500")}
DOCS = ["data/market-scatter.json", "data/market-scatter/history.json", "data/asset-risk.json", "data/asset-risk/history.json"]
LOOK = """(box) => { const st = document.getElementById('ps-status'); const b = document.getElementById(box);
  const rows = b ? [...b.querySelectorAll('tbody tr')] : [];
  return { status: st ? st.innerText.replace(/\\s+/g, ' ').slice(0, 300) : null,
    reading: !st || /Reading/.test(st.innerText), warn: !!document.querySelector('.ps-warn'),
    warns: [...document.querySelectorAll('.ps-warn')].map(w => w.innerText.slice(0, 160)),
    rows: rows.length, first: rows.length ? rows[0].innerText.replace(/\\s+/g, ' ').slice(0, 160) : null,
    second: rows.length > 1 ? rows[1].innerText.replace(/\\s+/g, ' ').slice(0, 160) : null,
    svgs: [...document.querySelectorAll('#ps-host svg')].filter(s => s.querySelectorAll('rect,path,circle,line').length >= 3).length,
    dots: document.querySelectorAll('#ms-chart circle').length, tables: document.querySelectorAll('#ps-host table').length,
    tip: (document.getElementById('ms-tip') || {}).innerText || '', title: (document.getElementById('dd-uw-title') || {}).innerText || '',
    tiles: document.querySelectorAll('#dd-tiles .ps-tile').length, uw: !!document.querySelector('#dd-uw svg path'),
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""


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

        r.heading("ops 7961 - market scatter and drawdowns live (read only)")
        r.section("1. the site serves the code and the documents")
        ok = False
        for _ in range(30):
            try:
                kit = fetch(BASE + "/jh-pro-screens2.js?t=%d" % (time.time() * 1000))
                pages = [fetch(BASE + "/" + p + "?t=%d" % (time.time() * 1000)) for p in PAGES]
                ok = ("VERSION = '%s'" % VER) in kit and "logTicks" in kit and "tap again for its chart" in kit and all("jh-pro-screens2.js" in t for t in pages)
            except Exception as e:  # noqa: BLE001
                r.log("not yet: %s" % str(e)[:160])
            if ok:
                break
            time.sleep(20)
        if not check(ok, "the site serves jh-pro-screens2.js %s (pages build stamps its links) and both pages" % VER):
            sys.exit(1)
        bbgo = fetch(BASE + "/jh-chart-bbgo.js?t=%d" % (time.time() * 1000))
        check(all('id: "%s"' % c in bbgo for c in ("SCAT", "DRAW", "DECL", "RRSK")), "the commands SCAT DRAW DECL RRSK are in the live command catalogue")
        for d in DOCS:
            try:
                doc = json.loads(fetch(S3 + "/" + d + "?t=%d" % (time.time() * 1000)))
                r.log("%s: as_of %s, generated %s" % (d, doc.get("as_of"), doc.get("generated")))
                check(True, "%s is public" % d)
            except Exception as e:  # noqa: BLE001
                check(False, "%s readable: %s" % (d, str(e)[:160]))

        ref_js = fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))
        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", ref_js) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)

            def look(page, box):
                for _ in range(6):
                    try:
                        return page.evaluate(LOOK, box)
                    except Exception:  # noqa: BLE001
                        page.wait_for_timeout(700)
                return {}

            def open_page(pg, box, width=1440, height=900):
                ctx = browser.new_context(viewport={"width": width, "height": height}, user_agent=UA, device_scale_factor=2 if width < 600 else 1)
                ctx.add_init_script(held)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                page.goto("%s/%s?nocache=%d" % (BASE, pg, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                x = {}
                for _ in range(60):
                    page.wait_for_timeout(500)
                    x = look(page, box)
                    if x and not x.get("reading") and x.get("rows"):
                        break
                page.wait_for_timeout(2500)
                return ctx, page, errs, look(page, box) or x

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

            r.section("2a. market scatter")
            ctx, page, errs, x = open_page("market-scatter.html", "ms-table")
            r.log("status %r" % x.get("status"))
            r.log("%s rows, first %r, second %r; %s dots, %s charts" % (x.get("rows"), x.get("first"), x.get("second"), x.get("dots"), x.get("svgs")))
            check(not x.get("reading") and x.get("tables", 0) >= 2, "market-scatter.html fills (%s tables)" % x.get("tables"))
            check(x.get("dots", 0) >= 400, "the S&P 500 view plots %s companies" % x.get("dots"))
            check((x.get("first") or "").startswith("S&P 500"), "S&P 500 is the first row (%r)" % (x.get("first") or "")[:60])
            snap(page, "01-scatter")
            for pre in ("trend", "street", "growth_price"):
                page.click('[data-ms-preset="%s"]' % pre)
                page.wait_for_timeout(700)
                y = look(page, "ms-table")
                check(y.get("dots", 0) >= 300, "view %s draws %s companies" % (pre, y.get("dots")))
                if pre == "trend":
                    snap(page, "02-scatter-trend")
            page.click('[data-ms-uni="all"]')
            page.wait_for_timeout(1200)
            y = look(page, "ms-table")
            check(y.get("dots", 0) >= 1500, "every company of $500M or more: %s dots" % y.get("dots"))
            snap(page, "03-scatter-all")
            try:
                page.query_selector("#ms-chart").scroll_into_view_if_needed()
                page.wait_for_timeout(400)
                box = page.query_selector("#ms-chart svg").bounding_box()
                c = page.evaluate("() => { const h = innerHeight; const cs = [...document.querySelectorAll('#ms-chart circle')].map(c => c.getBoundingClientRect()).filter(b => b.y > 60 && b.y + b.height < h - 10); const b = cs[cs.length - 1]; return [b.x + b.width / 2, b.y + b.height / 2]; }")
                page.mouse.move(c[0], c[1])
                page.wait_for_timeout(400)
                y = look(page, "ms-table")
                r.log("hover on %s: %r" % (box, y.get("tip")))
                check("Point at a dot" not in y.get("tip", "Point at a dot"), "pointing at a dot shows its numbers (%r)" % y.get("tip")[:120])
            except Exception as e:  # noqa: BLE001
                check(False, "hover: %s" % str(e)[:200])
            snap(page, "04-scatter-sectors", "#s-sectors")
            check(not x.get("warn"), "no read warning %s" % (x.get("warns") or ""))
            check(look(page, "ms-table").get("wide", 1) <= 0, "nothing off the side")
            check(not errs, "no script error%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("2b. drawdowns")
            ctx, page, errs, x = open_page("drawdowns.html", "dd-board")
            r.log("status %r" % x.get("status"))
            r.log("%s rows, first %r; %s tiles, %s charts, underwater %s" % (x.get("rows"), x.get("first"), x.get("tiles"), x.get("svgs"), x.get("uw")))
            check(not x.get("reading") and x.get("tables", 0) >= 3, "drawdowns.html fills (%s tables)" % x.get("tables"))
            check(x.get("tiles", 0) >= 3, "%s summary tiles" % x.get("tiles"))
            check(x.get("uw"), "the S&P 500 line below its high draws")
            check(x.get("svgs", 0) >= 4, "%s charts draw" % x.get("svgs"))
            check((x.get("first") or "").startswith("S&P 500"), "S&P 500 is the first row of the board (%r)" % (x.get("first") or "")[:60])
            snap(page, "10-drawdowns")
            snap(page, "11-declines", "#s-declines")
            page.click('#dd-board [data-dd-asset]:not([data-dd-asset="SPY"])')
            page.wait_for_timeout(1500)
            y = look(page, "dd-board")
            check(y.get("uw") and "S&P 500" not in y.get("title", ""), "a click on another asset draws it (%r)" % y.get("title"))
            snap(page, "12-asset", "#s-uw")
            for w in ("1y", "3y", "5y"):
                page.click('[data-dd-win="%s"]' % w)
                page.wait_for_timeout(500)
            snap(page, "13-risk", "#s-risk")
            snap(page, "14-moves", "#s-moves")
            check(not x.get("warn"), "no read warning %s" % (x.get("warns") or ""))
            check(look(page, "dd-board").get("wide", 1) <= 0, "nothing off the side")
            check(not errs, "no script error%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("3. a phone's width")
            for pg, box in (("market-scatter.html", "ms-table"), ("drawdowns.html", "dd-board")):
                ctx, page, errs, y = open_page(pg, box, 390, 844)
                check(y.get("wide", 1) <= 0, "%s on a phone: nothing runs off the side (%s px)" % (pg, y.get("wide")))
                check(not errs, "%s on a phone: no script error%s" % (pg, (": " + "; ".join(errs[:3])) if errs else ""))
                snap(page, "30-phone-" + pg.replace(".html", ""), "#ms-chart" if pg == "market-scatter.html" else None)
                ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for j in range(0, len(b64), 3000):
                r.lines.append(b64[j:j + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), pages=len(PAGES), screenshots=len(shots))
        if not fails:
            r.ok("market scatter and drawdowns work live")
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

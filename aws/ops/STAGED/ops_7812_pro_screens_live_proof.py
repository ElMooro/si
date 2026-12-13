#!/usr/bin/env python3
"""ops 7812 - read only, re-runnable: the four new pro screens work live on justhodl.ai.

Khalid, 2026-12-13: "Do deep research and add any popular features that are missing from my system from bloomberg
or other high end charting and financial platform".

  1. the site serves jh-pro-screens.js and the four pages, and the public documents are fresh
  2. in a real browser each page fills (status no longer reading), its tables and charts draw, the first row is the
     S&P 500 / SPY / the dollar where the page lists them, nothing runs off the side, no script error; a picture each
  3. a phone's width on the asset returns page
  4. the new commands TRAY MOV EVTS WCRS are in the command catalogue

Pictures are kept in the report (SHOT blocks). Nothing is written, nothing is invoked.
"""
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7812_pro_screens_live_proof"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
S3 = "https://justhodl-dashboard-live.s3.amazonaws.com"
PAGES = {
    "asset-returns.html": ("ar-table", "S&P 500"),
    "fx-matrix.html": ("fx-table", "USD"),
    "index-movers.html": ("im-table", None),
    "corp-calendar.html": ("cc-days", None),
}
DOCS = ["data/asset-returns.json", "data/asset-returns/history.json", "data/fx-matrix.json", "data/fx-matrix/history.json",
        "data/index-movers.json", "data/index-movers/history.json", "data/corp-calendar.json"]
LOOK = """(box) => { const st = document.getElementById('ps-status'); const b = document.getElementById(box);
  const rows = b ? [...b.querySelectorAll('tbody tr')] : [];
  return { status: st ? st.innerText.replace(/\\s+/g, ' ').slice(0, 300) : null,
    reading: !st || /Reading/.test(st.innerText), warn: !!document.querySelector('.ps-warn'),
    warns: [...document.querySelectorAll('.ps-warn')].map(w => w.innerText.slice(0, 160)),
    rows: rows.length, first: rows.length ? rows[0].innerText.replace(/\\s+/g, ' ').slice(0, 160) : (b ? b.innerText.replace(/\\s+/g, ' ').slice(0, 160) : null),
    svgs: [...document.querySelectorAll('#ps-host svg')].filter(s => s.querySelectorAll('rect,path,circle,line').length >= 3).length,
    tables: document.querySelectorAll('#ps-host table').length, bars: document.querySelectorAll('#ps-host .ps-bars > div').length,
    specials: document.querySelectorAll('#ps-host .ps-chip').length,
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

        r.heading("ops 7812 - the four new pro screens live (read only)")
        r.section("1. the site serves the code and the documents")
        ok = False
        for _ in range(15):
            try:
                kit = fetch(BASE + "/jh-pro-screens.js?t=%d" % (time.time() * 1000))
                pages = [fetch(BASE + "/" + p + "?t=%d" % (time.time() * 1000)) for p in PAGES]
                ok = "JHProScreens" in kit and all("jh-pro-screens.js" in t for t in pages)
            except Exception as e:  # noqa: BLE001
                r.log("not yet: %s" % str(e)[:160])
            if ok:
                break
            time.sleep(20)
        if not check(ok, "the site serves jh-pro-screens.js and the four pages"):
            sys.exit(1)
        bbgo = fetch(BASE + "/jh-chart-bbgo.js?t=%d" % (time.time() * 1000))
        check(all(("'%s'" % c) in bbgo or ('"%s"' % c) in bbgo for c in ("TRAY", "MRR", "MOV", "IMAP", "EVTS", "WCRS", "FXC", "WFX")),
              "the commands TRAY MRR MOV IMAP EVTS WCRS FXC WFX are in the live command catalogue")
        for d in DOCS:
            try:
                doc = json.loads(fetch(S3 + "/" + d + "?t=%d" % (time.time() * 1000)))
                r.log("%s: as_of %s, generated %s" % (d, doc.get("as_of"), doc.get("generated_at") or doc.get("at")))
                check(True, "%s is public" % d)
            except Exception as e:  # noqa: BLE001
                check(False, "%s readable: %s" % (d, str(e)[:160]))

        ref_js = fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))
        import re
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

            r.section("2. the four pages in a browser")
            for i, (pg, (box, first)) in enumerate(PAGES.items()):
                ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
                ctx.add_init_script(held)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                t0 = time.time()
                page.goto("%s/%s?nocache=%d" % (BASE, pg, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                x = {}
                for _ in range(60):
                    page.wait_for_timeout(500)
                    x = look(page, box)
                    if x and not x.get("reading") and (x.get("rows") or x.get("first")):
                        break
                page.wait_for_timeout(2500)
                x = look(page, box) or x
                r.log("%s: %.1f s; status %r" % (pg, time.time() - t0, x.get("status")))
                r.log("   %s rows, first: %r; %s tables, %s drawn charts; warnings %s" % (x.get("rows"), x.get("first"), x.get("tables"), x.get("svgs"), x.get("warns")))
                check(not x.get("reading") and x.get("tables", 0) >= 1, "%s: fills (%s tables)" % (pg, x.get("tables")))
                if pg != "corp-calendar.html":
                    check(x.get("svgs", 0) + x.get("bars", 0) >= 1, "%s: charts draw (%s pictures, %s bars)" % (pg, x.get("svgs"), x.get("bars")))
                if first:
                    check((x.get("first") or "").startswith(first), "%s: %s is the first row (%r)" % (pg, first, (x.get("first") or "")[:60]))
                if pg == "asset-returns.html":
                    check("(crypto and currencies to" in (x.get("status") or "") or "Closes up to" in (x.get("status") or ""), "asset-returns.html: the date line names the stock close")
                check(not x.get("warn"), "%s: no read warning %s" % (pg, x.get("warns") or ""))
                check(x.get("wide", 1) <= 0, "%s: nothing off the side (%s px)" % (pg, x.get("wide")))
                check(not errs, "%s: no script error%s" % (pg, (": " + "; ".join(errs[:3])) if errs else ""))
                try:
                    shots["%02d-%s" % (i + 1, pg.replace(".html", ""))] = page.screenshot(type="jpeg", quality=50, full_page=False)
                    if pg == "asset-returns.html":
                        el = page.query_selector("#s-quilt")
                        if el:
                            el.scroll_into_view_if_needed()
                            page.wait_for_timeout(400)
                            shots["%02d-quilt" % (i + 1)] = page.screenshot(type="jpeg", quality=50)
                        el = page.query_selector("#s-long")
                        if el:
                            el.scroll_into_view_if_needed()
                            page.wait_for_timeout(400)
                            shots["%02d-long" % (i + 1)] = page.screenshot(type="jpeg", quality=50)
                    if pg == "fx-matrix.html":
                        el = page.query_selector("#s-matrix")
                        if el:
                            el.scroll_into_view_if_needed()
                            page.wait_for_timeout(400)
                            shots["%02d-matrix" % (i + 1)] = page.screenshot(type="jpeg", quality=50)
                    if pg == "index-movers.html":
                        el = page.query_selector("#s-bars")
                        if el:
                            el.scroll_into_view_if_needed()
                            page.wait_for_timeout(400)
                            shots["%02d-bars" % (i + 1)] = page.screenshot(type="jpeg", quality=50)
                except Exception as e:  # noqa: BLE001
                    r.log("picture of %s failed: %s" % (pg, str(e)[:120]))
                ctx.close()

            r.section("3. a phone's width")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
            ctx.add_init_script(held)
            page = ctx.new_page()
            page.goto("%s/asset-returns.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            y = {}
            for _ in range(60):
                page.wait_for_timeout(500)
                y = look(page, "ar-table")
                if y and not y.get("reading"):
                    break
            page.wait_for_timeout(1500)
            y = look(page, "ar-table") or y
            check(y.get("wide", 1) <= 0, "on a phone nothing runs off the side (%s px)" % y.get("wide"))
            shots["30-phone"] = page.screenshot(type="jpeg", quality=50)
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
            r.ok("the four pro screens work live")
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

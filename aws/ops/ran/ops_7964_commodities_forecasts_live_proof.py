#!/usr/bin/env python3
"""ops 7964 - read only, re-runnable: the commodity monitor and economic forecasts pages work live on justhodl.ai.

Khalid, 2026-12-15: "Go add all Bloomberg features and all the important and cool features from the top charting sites
and financial systems used by large institutions and hedge funds to my system"

  1. the site serves jh-pro-screens3.js and both pages, the commands GLCO CSEA ECFC FEDP are in the catalogue, the
     documents are public
  2. in a real browser each page fills, its charts draw, the first board row is the S&P 500 future (the United States
     in the forecasts table), nothing runs off the side, no script error; a few presses still draw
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
NAME = "ops_7964_commodities_forecasts_live_proof"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
S3 = "https://justhodl-dashboard-live.s3.amazonaws.com"
VER = re.search(r"VERSION = '([0-9.]+)'", (ROOT / "jh-pro-screens3.js").read_text()).group(1)
PAGES = {"commodity-monitor.html": "cm-board", "econ-forecasts.html": "ef-table"}
DOCS = ["data/commodity-monitor.json", "data/commodity-monitor/history.json", "data/econ-forecasts.json", "data/econ-forecasts/history.json"]
LOOK = """(box) => { const st = document.getElementById('ps-status'); const b = document.getElementById(box);
  const rows = b ? [...b.querySelectorAll('tbody tr:not(.ps-grp)')] : [];
  const txt = id => ((document.getElementById(id) || {}).innerText || '').replace(/\\s+/g, ' ').slice(0, 200);
  return { status: st ? st.innerText.replace(/\\s+/g, ' ').slice(0, 300) : null,
    reading: !st || /Reading/.test(st.innerText), warn: !!document.querySelector('.ps-warn'),
    warns: [...document.querySelectorAll('.ps-warn')].map(w => w.innerText.slice(0, 160)),
    rows: rows.length, first: rows.length ? rows[0].innerText.replace(/\\s+/g, ' ').slice(0, 160) : null,
    second: rows.length > 1 ? rows[1].innerText.replace(/\\s+/g, ' ').slice(0, 160) : null,
    svgs: [...document.querySelectorAll('#ps-host svg')].filter(s => s.querySelectorAll('rect,path,circle,line').length >= 3).length,
    tables: document.querySelectorAll('#ps-host table').length, tiles: document.querySelectorAll('#ps-host .ps-tile').length,
    chart: !!document.querySelector('#cm-chart svg path, #ef-hist svg path'), map: document.querySelectorAll('#ef-map svg path').length,
    cmTitle: txt('cm-title'), efTitle: txt('ef-hist-title'), tip: txt('cm-chart-tip') + txt('ef-fed-tip'),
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

        r.heading("ops 7964 - commodity monitor and economic forecasts live (read only)")
        r.section("1. the site serves the code and the documents")
        ok = False
        for _ in range(30):
            try:
                kit = fetch(BASE + "/jh-pro-screens3.js?t=%d" % (time.time() * 1000))
                pages = [fetch(BASE + "/" + p + "?t=%d" % (time.time() * 1000)) for p in PAGES]
                ok = ("VERSION = '%s'" % VER) in kit and "fedPaths" in kit and "cmSeason" in kit and all("jh-pro-screens3.js" in t for t in pages)
            except Exception as e:  # noqa: BLE001
                r.log("not yet: %s" % str(e)[:160])
            if ok:
                break
            time.sleep(20)
        if not check(ok, "the site serves jh-pro-screens3.js %s (pages build stamps its links) and both pages" % VER):
            sys.exit(1)
        bbgo = fetch(BASE + "/jh-chart-bbgo.js?t=%d" % (time.time() * 1000))
        check(all('id: "%s"' % c in bbgo for c in ("GLCO", "CSEA", "ECFC", "FEDP")), "the commands GLCO CSEA ECFC FEDP are in the live command catalogue")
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

            r.section("2a. commodity monitor")
            ctx, page, errs, x = open_page("commodity-monitor.html", "cm-board")
            r.log("status %r" % x.get("status"))
            r.log("%s rows, first %r, second %r; %s tiles, %s charts" % (x.get("rows"), x.get("first"), x.get("second"), x.get("tiles"), x.get("svgs")))
            check(not x.get("reading") and x.get("tables", 0) >= 3, "commodity-monitor.html fills (%s tables)" % x.get("tables"))
            check(x.get("rows", 0) >= 26, "%s markets on the board" % x.get("rows"))
            check((x.get("first") or "").startswith("S&P 500"), "the S&P 500 future is the first row (%r)" % (x.get("first") or "")[:60])
            check(x.get("tiles", 0) >= 4, "%s summary tiles" % x.get("tiles"))
            for _ in range(20):
                if look(page, "cm-board").get("chart"):
                    break
                page.wait_for_timeout(500)
            check(look(page, "cm-board").get("chart"), "the gold chart since 1996 draws")
            snap(page, "01-commodities")
            snap(page, "02-chart", "#s-chart")
            try:
                bb = page.query_selector("#cm-chart svg").bounding_box()
                page.mouse.move(bb["x"] + bb["width"] * 0.5, bb["y"] + bb["height"] * 0.5)
                page.wait_for_timeout(400)
                y = look(page, "cm-board")
                check("Point at the chart" not in y.get("tip", "Point at the chart"), "pointing at the chart reads out a week (%r)" % y.get("tip")[:120])
            except Exception as e:  # noqa: BLE001
                check(False, "hover: %s" % str(e)[:200])
            page.click('#cm-board [data-cm-pick="CLUSD"]')
            page.wait_for_timeout(1500)
            y = look(page, "cm-board")
            check("WTI" in y.get("cmTitle", "") and y.get("chart"), "a click on WTI draws it (%r)" % y.get("cmTitle"))
            page.click('[data-cm-span]:not([data-cm-span="1996"])')
            page.click('#cm-vs')
            page.click('#cm-log')
            page.wait_for_timeout(800)
            check(look(page, "cm-board").get("chart"), "spans, log scale and the S&P 500 comparison still draw")
            snap(page, "03-wti-vs-spx", "#s-chart")
            snap(page, "04-positioning", "#s-pos")
            snap(page, "05-years", "#s-years")
            snap(page, "06-season", "#s-season")
            check(not x.get("warn"), "no read warning %s" % (x.get("warns") or ""))
            check(look(page, "cm-board").get("wide", 1) <= 0, "nothing off the side")
            check(not errs, "no script error%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("2b. economic forecasts")
            ctx, page, errs, x = open_page("econ-forecasts.html", "ef-table")
            r.log("status %r" % x.get("status"))
            r.log("%s rows, first %r, second %r; %s tiles, %s charts, map %s shapes" % (x.get("rows"), x.get("first"), x.get("second"), x.get("tiles"), x.get("svgs"), x.get("map")))
            check(not x.get("reading") and x.get("tables", 0) >= 2, "econ-forecasts.html fills (%s tables)" % x.get("tables"))
            check((x.get("first") or "").startswith("United States"), "the United States is the first row (%r)" % (x.get("first") or "")[:60])
            check((x.get("second") or "").startswith("World"), "the world comes next (%r)" % (x.get("second") or "")[:60])
            check(x.get("tiles", 0) >= 4, "%s summary tiles" % x.get("tiles"))
            check(x.get("svgs", 0) >= 6, "%s charts draw" % x.get("svgs"))
            for _ in range(20):
                if look(page, "ef-table").get("map", 0) > 100:
                    break
                page.wait_for_timeout(500)
            check(look(page, "ef-table").get("map", 0) > 100, "the world map draws (%s shapes)" % look(page, "ef-table").get("map"))
            snap(page, "10-forecasts")
            snap(page, "11-map", "#s-map")
            page.click('[data-ef-ind="PCPIPCH"]')
            page.wait_for_timeout(500)
            page.click('#ef-table [data-ef-area="CHN"]')
            page.wait_for_timeout(1500)
            y = look(page, "ef-table")
            check("china" in y.get("efTitle", "").lower(), "a click on China draws its history (%r)" % y.get("efTitle"))
            snap(page, "12-history", "#s-hist")
            snap(page, "13-fed", "#s-fed")
            try:
                bb = page.query_selector("#ef-fed svg").bounding_box()
                page.mouse.move(bb["x"] + bb["width"] * 0.6, bb["y"] + bb["height"] * 0.5)
                page.wait_for_timeout(400)
                y = look(page, "ef-table")
                check("Point at a year" not in y.get("tip", "Point at a year"), "pointing at the Fed chart reads out a year (%r)" % y.get("tip")[:120])
            except Exception as e:  # noqa: BLE001
                check(False, "hover: %s" % str(e)[:200])
            page.click('[data-ef-fed="ur"]')
            page.wait_for_timeout(600)
            snap(page, "14-fed-unemployment", "#s-fed")
            snap(page, "15-forecasters", "#s-spf")
            snap(page, "16-expectations", "#ef-exp")
            check(not x.get("warn"), "no read warning %s" % (x.get("warns") or ""))
            check(look(page, "ef-table").get("wide", 1) <= 0, "nothing off the side")
            check(not errs, "no script error%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("3. a phone's width")
            for pg, box in PAGES.items():
                ctx, page, errs, y = open_page(pg, box, 390, 844)
                check(y.get("wide", 1) <= 0, "%s on a phone: nothing runs off the side (%s px)" % (pg, y.get("wide")))
                check(not errs, "%s on a phone: no script error%s" % (pg, (": " + "; ".join(errs[:3])) if errs else ""))
                snap(page, "30-phone-" + pg.replace(".html", ""), "#s-chart" if pg == "commodity-monitor.html" else "#s-fed")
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
            r.ok("commodity monitor and economic forecasts work live")
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""ops 7968 - read only, re-runnable: the central bank monitor page works live on justhodl.ai.

Khalid, 2026-12-15: "Go add all Bloomberg features and all the important and cool features from the top charting sites
and financial systems used by large institutions and hedge funds to my system"

  1. the site serves jh-pro-screens4.js and central-banks.html, the commands CENB and CBMV are in the catalogue, the
     documents are public
  2. in a real browser the page fills: the Federal Reserve is the first board row, the charts, the map and the
     month-by-month grid draw, nothing runs off the side, no script error; a few presses still draw
  3. a phone's width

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
NAME = "ops_7968_central_banks_live_proof"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
S3 = "https://justhodl-dashboard-live.s3.amazonaws.com"
VER = re.search(r"VERSION = '([0-9.]+)'", (ROOT / "jh-pro-screens4.js").read_text()).group(1)
PG = "central-banks.html"
DOCS = ["data/central-banks.json", "data/central-banks/history.json"]
LOOK = """() => { const st = document.getElementById('ps-status'); const b = document.getElementById('cb-board');
  const rows = b ? [...b.querySelectorAll('tbody tr')] : [];
  const txt = id => ((document.getElementById(id) || {}).innerText || '').replace(/\\s+/g, ' ').slice(0, 200);
  const q = document.querySelectorAll('#cb-quilt tbody tr');
  return { status: st ? st.innerText.replace(/\\s+/g, ' ').slice(0, 300) : null,
    reading: !st || /Reading/.test(st.innerText), warn: !!document.querySelector('.ps-warn'),
    warns: [...document.querySelectorAll('.ps-warn')].map(w => w.innerText.slice(0, 160)),
    rows: rows.length, first: rows.length ? rows[0].innerText.replace(/\\s+/g, ' ').slice(0, 200) : null,
    second: rows.length > 1 ? rows[1].innerText.replace(/\\s+/g, ' ').slice(0, 160) : null,
    svgs: [...document.querySelectorAll('#ps-host svg')].filter(s => s.querySelectorAll('rect,path,circle,line').length >= 3).length,
    tiles: [...document.querySelectorAll('#ps-host .ps-tile')].map(t => t.innerText.replace(/\\s+/g, ' ').slice(0, 120)),
    bank: !!document.querySelector('#cb-bank svg path'), map: document.querySelectorAll('#cb-map svg path').length,
    quilt: q.length, quiltFirst: q.length ? q[0].innerText.replace(/\\s+/g, ' ').slice(0, 60) : null,
    moves: document.querySelectorAll('#cb-moves .ps4-chip').length,
    title: txt('cb-bank-title'), tip: txt('cb-bank-tip') + ' | ' + txt('cb-cycle-tip'), note: txt('cb-bank-note'),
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

        r.heading("ops 7968 - central bank monitor live (read only)")
        r.section("1. the site serves the code and the documents")
        ok = False
        for _ in range(30):
            try:
                kit = fetch(BASE + "/jh-pro-screens4.js?t=%d" % (time.time() * 1000))
                page = fetch(BASE + "/" + PG + "?t=%d" % (time.time() * 1000))
                ok = ("VERSION = '%s'" % VER) in kit and "quilt" in kit and "jh-pro-screens4.js" in page
            except Exception as e:  # noqa: BLE001
                r.log("not yet: %s" % str(e)[:160])
            if ok:
                break
            time.sleep(20)
        if not check(ok, "the site serves jh-pro-screens4.js %s and %s" % (VER, PG)):
            sys.exit(1)
        bbgo = fetch(BASE + "/jh-chart-bbgo.js?t=%d" % (time.time() * 1000))
        check(all('id: "%s"' % c in bbgo for c in ("CENB", "CBMV")), "the commands CENB and CBMV are in the live command catalogue")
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

            def look(page):
                for _ in range(6):
                    try:
                        return page.evaluate(LOOK)
                    except Exception:  # noqa: BLE001
                        page.wait_for_timeout(700)
                return {}

            def open_page(width=1440, height=900):
                ctx = browser.new_context(viewport={"width": width, "height": height}, user_agent=UA, device_scale_factor=2 if width < 600 else 1)
                ctx.add_init_script(held)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                page.goto("%s/%s?nocache=%d" % (BASE, PG, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                x = {}
                for _ in range(60):
                    page.wait_for_timeout(500)
                    x = look(page)
                    if x and not x.get("reading") and x.get("rows") and x.get("quilt"):
                        break
                page.wait_for_timeout(2500)
                return ctx, page, errs, look(page) or x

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

            r.section("2. the page")
            ctx, page, errs, x = open_page()
            r.log("status %r" % x.get("status"))
            r.log("tiles %s" % x.get("tiles"))
            r.log("%s rows, first %r, second %r; %s charts; map %s shapes; grid %s rows (first %r); %s moves" % (
                x.get("rows"), x.get("first"), x.get("second"), x.get("svgs"), x.get("map"), x.get("quilt"), x.get("quiltFirst"), x.get("moves")))
            r.log("note %r" % x.get("note"))
            check(not x.get("reading") and x.get("rows", 0) >= 35, "%s banks on the board" % x.get("rows"))
            check((x.get("first") or "").startswith("United States"), "the Federal Reserve is the first row (%r)" % (x.get("first") or "")[:80])
            check(len(x.get("tiles") or []) == 5, "%s summary tiles" % len(x.get("tiles") or []))
            check(x.get("bank"), "the Fed's chart draws")
            check(x.get("svgs", 0) >= 4, "%s charts draw" % x.get("svgs"))
            check(x.get("quilt", 0) >= 35 and (x.get("quiltFirst") or "").startswith("United States"), "the month-by-month grid draws with the Fed first")
            check(x.get("moves", 0) >= 5, "%s Fed moves listed" % x.get("moves"))
            for _ in range(20):
                if look(page).get("map", 0) > 100:
                    break
                page.wait_for_timeout(500)
            check(look(page).get("map", 0) > 100, "the world map draws (%s shapes)" % look(page).get("map"))
            snap(page, "01-top")
            snap(page, "02-board-lower", "#cb-board tbody tr:nth-child(14)")
            snap(page, "03-cycle", "#s-cycle")
            snap(page, "04-world", "#cb-world")
            try:
                bb = page.query_selector("#cb-cycle svg").bounding_box()
                page.mouse.move(bb["x"] + bb["width"] * 0.6, bb["y"] + bb["height"] * 0.5)
                page.wait_for_timeout(400)
                y = look(page)
                check("Point at the chart" not in y.get("tip", "").split("|")[-1], "pointing at the hiking and cutting chart reads out a month (%r)" % y.get("tip")[:200])
            except Exception as e:  # noqa: BLE001
                check(False, "hover: %s" % str(e)[:200])
            snap(page, "05-fed", "#s-bank")
            page.click('#cb-board [data-cb-pick="JP"]')
            page.wait_for_timeout(1200)
            y = look(page)
            check("japan" in y.get("title", "").lower(), "a click on Japan draws it (%r)" % y.get("title"))
            page.select_option("#cb-vs", "US")
            page.click("#cb-real")
            page.click('[data-cb-span]:not([data-cb-span="1996"])')
            page.wait_for_timeout(800)
            check(look(page).get("bank"), "compare, real rate and spans still draw")
            snap(page, "06-japan-vs-fed", "#s-bank")
            page.click('[data-cb-sort="chg_12m"]')
            page.wait_for_timeout(500)
            y = look(page)
            check((y.get("first") or "").startswith("United States"), "sorting keeps the Fed first; second now %r" % (y.get("second") or "")[:80])
            snap(page, "07-sorted", "#s-board")
            page.click('#cb-net')
            page.wait_for_timeout(400)
            snap(page, "08-net", "#s-cycle")
            snap(page, "09-map", "#s-map")
            page.click('[data-cb-q="60"]')
            page.wait_for_timeout(500)
            snap(page, "10-grid", "#s-quilt")
            check(not x.get("warn"), "no read warning %s" % (x.get("warns") or ""))
            check(look(page).get("wide", 1) <= 0, "nothing off the side")
            check(not errs, "no script error%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("3. a phone's width")
            ctx, page, errs, y = open_page(390, 844)
            check(y.get("wide", 1) <= 0, "on a phone nothing runs off the side (%s px)" % y.get("wide"))
            check(not errs, "on a phone no script error%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            snap(page, "30-phone-top")
            snap(page, "31-phone-bank", "#s-bank")
            ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for j in range(0, len(b64), 3000):
                r.lines.append(b64[j:j + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), screenshots=len(shots))
        if not fails:
            r.ok("central bank monitor works live")
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

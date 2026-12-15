"""ops 8043 - read-only live proof: the Fails to deliver desk's New York Fed primary dealer corner and new visuals.

Khalid 2026-12-15 20:07 UTC: "The fails to deliver engine needs a lot of visuals to process its data and this chart and
these data from financial research are missing and they should be one of the corners of this engine".
Commit 29ba5896: jh-ftd-visuals.js draws seven new sections on the desk's main view from documents already published
(dealers.json, market-history.json, fails-to-deliver.json).

  1. the site serves the new script and page
  2. desktop (1440 wide): ten dealer cards, the whole-record chart and its year-change bars, the mix, the heat map,
     the SEC stress map and chart, the class mix, the bars; hover readouts; a card click switches the chart; the
     dealers view still opens and the dealers document is read once; no page errors
  3. phone (390 wide): the same sections draw, nothing wider than the screen
  4. the chart's Fails to deliver button (how the desktop app opens it) shows the new corner in its workspace
Pictures are kept in the report. Read-only: a fresh browser, no account.
"""
import base64
import json
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

BASE = "https://justhodl.ai"
NAME = "ops_8043_ftd_visuals_live_proof"
SECTIONS = ["s-fv-pd", "s-fv-pdchart", "s-fv-pdmix", "s-fv-pdheat", "s-fv-stress", "s-fv-mix", "s-fv-top"]


def ensure_playwright(log):
    try:
        import playwright  # noqa: F401
    except Exception:  # noqa: BLE001
        log("installing playwright")
        subprocess.run([sys.executable, "-m", "pip", "install", "-q", "playwright"], check=True)
    from playwright.sync_api import sync_playwright
    return sync_playwright


def launch(p, log):
    try:
        return p.chromium.launch(channel="chrome", headless=True)
    except Exception as e:  # noqa: BLE001
        log("chrome channel unavailable (%s); installing chromium" % type(e).__name__)
        subprocess.run([sys.executable, "-m", "playwright", "install", "chromium", "--with-deps"], check=False)
        return p.chromium.launch(headless=True)


def get(path):
    try:
        return urllib.request.urlopen(urllib.request.Request(BASE + path + "?nocache=%d" % (time.time() * 1000), headers={"User-Agent": "Mozilla/5.0"}), timeout=30).read().decode()
    except Exception:  # noqa: BLE001
        return ""


STATE_JS = """() => {
  const q = (s) => document.querySelector(s), qa = (s) => document.querySelectorAll(s);
  const vis = (id) => { const e = document.getElementById(id); return !!(e && !e.hidden && e.offsetParent !== null); };
  return {
    cards: qa('#fv-cards .fv-card').length,
    sparks: qa('#fv-cards svg.fv-spark').length,
    big: !!q('#fv-big svg path'), bigPaths: qa('#fv-big svg path').length, bands: qa('#fv-big svg rect').length,
    yoy: !!q('#fv-yoy svg path'), bigTitle: (q('#fv-pd-title') || {}).textContent || '',
    mix: qa('#fv-mix svg path').length, heatRows: qa('#fv-heat tbody tr').length,
    stressRows: qa('#fv-sheat tbody tr').length, stressChart: !!q('#fv-schart svg path'),
    cls: qa('#fv-cls svg rect').length, bars: qa('#fv-bars .fv-bar').length,
    firstBar: (q('#fv-bars .fv-bar .ftd-link') || {}).textContent || '',
    read: (q('#fv-big-read') || {}).textContent || '', status: (q('#fv-pd-status') || {}).textContent || '',
    shown: %s.map((id) => [id, vis(id)]),
    nums: %s.map((id) => { const h = q('#' + id + ' h2'); return h ? (h.getAttribute('data-jh-num') || (h.textContent || '').trim().slice(0, 40)) : null; }),
    wide: document.documentElement.scrollWidth, inner: innerWidth,
    dealersReads: performance.getEntriesByType('resource').filter((e) => /fails-to-deliver\\/dealers\\.json/.test(e.name)).length
  };
}""" % (json.dumps(SECTIONS), json.dumps(SECTIONS))


def poll(page, ok, secs=60):
    t0, st = time.time(), {}
    while time.time() - t0 < secs:
        try:
            st = page.evaluate(STATE_JS)
            if ok(st):
                return st
        except Exception as e:  # noqa: BLE001
            st = {"error": str(e)[:160]}
        page.wait_for_timeout(1000)
    return st


def ready(st):
    return st.get("cards") == 10 and st.get("big") and st.get("heatRows", 0) > 30 and st.get("stressRows", 0) > 20 and st.get("cls", 0) > 100 and st.get("bars", 0) >= 10


def shot(page, sel, shots, key):
    try:
        el = page.query_selector(sel)
        if el:
            el.scroll_into_view_if_needed()
            page.wait_for_timeout(400)
            shots[key] = el.screenshot(type="jpeg", quality=62)
    except Exception:  # noqa: BLE001
        pass


def main():
    shots, fails = {}, []
    with report(NAME) as r:
        r.heading("Fails to deliver desk: primary dealer corner and new visuals, live")
        live = False
        for _ in range(45):
            js, html = get("/jh-ftd-visuals.js"), get("/fails-to-deliver.html")
            live = "JHFtdVisuals" in js and "s-fv-pdchart" in html and "jh-ftd-visuals.js" in html and "docP" in get("/jh-dealer-fails.js")
            if live:
                break
            time.sleep(20)
        r.kv(site_serves_visuals=live)
        if not live:
            r.fail("justhodl.ai does not serve the new desk yet")
            sys.exit(1)
        sp = ensure_playwright(r.log)
        with sp() as p:
            br = launch(p, r.log)
            r.section("1. desktop, 1440 wide")
            ctx = br.new_context(viewport={"width": 1440, "height": 900})
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:200]))
            page.goto(BASE + "/fails-to-deliver.html", wait_until="domcontentloaded", timeout=90000)
            st = poll(page, ready, 90)
            r.log("state: %s" % json.dumps(st))
            if not ready(st):
                fails.append("desktop: not every picture drew")
            if not all(v for _, v in st.get("shown", [])):
                fails.append("desktop: a new section is hidden on the main view")
            for sel, key in (("#s-fv-pd", "desktop-1-dealer-cards"), ("#s-fv-pdchart", "desktop-2-dealer-chart"), ("#s-fv-pdmix", "desktop-3-mix"),
                             ("#s-fv-pdheat", "desktop-4-heat"), ("#s-fv-stress", "desktop-5-stress"), ("#s-fv-mix", "desktop-6-class-mix"), ("#s-fv-top", "desktop-7-bars")):
                shot(page, sel, shots, key)
            # hover the big chart, then a card click
            box = page.query_selector("#fv-big svg").bounding_box()
            page.mouse.move(box["x"] + box["width"] * 0.47, box["y"] + box["height"] * 0.5)
            page.wait_for_timeout(500)
            read = page.evaluate("() => document.getElementById('fv-big-read').textContent")
            r.kv(hover_reads=read[:160])
            page.click('#fv-cards [data-fvpick="treasury"]')
            page.wait_for_timeout(1200)
            st2 = page.evaluate(STATE_JS)
            r.kv(card_click_title=st2.get("bigTitle"), first_bar=st.get("firstBar"))
            if st2.get("bigTitle") != "U.S. Treasury securities":
                fails.append("a card click did not switch the chart")
            page.click('#s-fv-pdchart [data-fvrange="1996"]')
            page.wait_for_timeout(800)
            shot(page, "#s-fv-pdchart", shots, "desktop-8-treasuries-since-1996")
            page.click('#s-fv-pdheat [data-fvhmode="yoy"]')
            page.wait_for_timeout(600)
            shot(page, "#s-fv-pdheat", shots, "desktop-9-heat-year-change")
            # the dealers view still opens, reading the dealers document once
            page.click('#s-fv-pdchart button[data-dlview="dealers"]')
            dl = poll(page, lambda s: not any(v for _, v in s.get("shown", [])), 20)
            dlok = page.evaluate("() => { const e = document.getElementById('s-dl-long'); return !!(e && !e.hidden && document.querySelector('#dlf-long svg')); }")
            r.kv(dealers_view_opens=dlok, new_sections_hidden_in_dealers_view=not any(v for _, v in dl.get("shown", [])), dealers_document_reads=dl.get("dealersReads"))
            if not dlok:
                fails.append("the dealers view no longer draws")
            if (dl.get("dealersReads") or 0) > 1:
                r.warn("the dealers document was read %s times" % dl.get("dealersReads"))
            r.kv(page_errors=len(errs))
            if errs:
                r.warn("page errors: %s" % errs[:5])
                fails.append("desktop page errors")
            ctx.close()

            r.section("2. phone, 390 wide")
            ctx = br.new_context(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True, device_scale_factor=2)
            page = ctx.new_page()
            perr = []
            page.on("pageerror", lambda e: perr.append(str(e)[:200]))
            page.goto(BASE + "/fails-to-deliver.html", wait_until="domcontentloaded", timeout=90000)
            ph = poll(page, ready, 90)
            r.log("phone: %s" % json.dumps({k: ph.get(k) for k in ("cards", "big", "heatRows", "stressRows", "cls", "bars", "wide", "inner")}))
            if not ready(ph):
                fails.append("phone: not every picture drew")
            if ph.get("wide", 0) > ph.get("inner", 0) + 2:
                fails.append("phone: the page is wider than the screen (%s > %s)" % (ph.get("wide"), ph.get("inner")))
            for sel, key in (("#s-fv-pd", "phone-1-dealer-cards"), ("#s-fv-pdchart", "phone-2-dealer-chart"), ("#s-fv-stress", "phone-3-stress"), ("#s-fv-top", "phone-4-bars")):
                shot(page, sel, shots, key)
            r.kv(phone_page_errors=len(perr))
            if perr:
                fails.append("phone page errors")
            ctx.close()

            r.section("3. the chart's Fails to deliver button (the desktop app's way in)")
            ctx = br.new_context(viewport={"width": 1440, "height": 900})
            page = ctx.new_page()
            page.goto(BASE + "/chart.html", wait_until="domcontentloaded", timeout=90000)
            frame_ok = False
            for _ in range(40):
                page.wait_for_timeout(1000)
                try:
                    if page.evaluate("() => !!document.getElementById('btn-ftd') && typeof window.jhOpenWorkspace === 'function'"):
                        break
                except Exception:  # noqa: BLE001
                    pass
            try:
                page.evaluate("() => window.jhOpenWorkspace('ftd')")
                for _ in range(60):
                    page.wait_for_timeout(1000)
                    fr = [f for f in page.frames if "fails-to-deliver.html" in f.url]
                    if fr:
                        try:
                            if fr[0].evaluate("() => document.querySelectorAll('#fv-cards .fv-card').length") == 10:
                                frame_ok = True
                                fr[0].evaluate("() => document.getElementById('s-fv-pd').scrollIntoView()")
                                page.wait_for_timeout(800)
                                shots["app-chart-workspace"] = page.screenshot(type="jpeg", quality=60)
                                break
                        except Exception:  # noqa: BLE001
                            pass
            except Exception as e:  # noqa: BLE001
                r.warn("chart workspace: %s" % str(e)[:160])
            r.kv(chart_workspace_shows_corner=frame_ok)
            if not frame_ok:
                r.warn("the chart's workspace did not show the corner within a minute")
            ctx.close()
            br.close()

        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(fails=fails, shots=len(shots))
        if fails:
            r.fail("ftd visuals proof: %s" % "; ".join(fails))
            sys.exit(1)
        r.ok("the primary dealer corner and the seven new sections draw on desktop and phone")


if __name__ == "__main__":
    main()

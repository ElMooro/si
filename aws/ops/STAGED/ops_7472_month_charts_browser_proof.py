#!/usr/bin/env python3
"""ops 7472 - read only, re-runnable: the month-by-month charts on the Taiwan, global cycle and Korea pages, in a real browser.

Khalid, 2026-12-11: "Global business cycle and taiwan chip sales and korea chip sales should have charts too just like world
chip sales"

  1. the site serves the three pages with the shared chart kit, and the chart engine with the Korea chips button
  2. taiwan-revenue.html: four charts with their source line, each span redraws them, the every-month table opens whole
  3. global-cycle.html: four charts (world index, expanding, regions, phases) with the model named as source, spans, the table
  4. korea-trade.html: its four charts, each with the trade ministry credited and linked
  5. chart.html: Korea chips sits right after World chips and opens the Korea page in the chart's workspace
  6. a phone's width on each page; no script error anywhere

Screenshots are kept in the report (SHOT blocks) to be LOOKED at. Nothing is written, nothing is invoked.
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
NAME = "ops_7472_month_charts_browser_proof"
BUCKET = "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
LOOK = """(ids) => { const n = s => document.querySelectorAll(s).length, t = id => { const e = document.getElementById(id); return e ? e.innerText.replace(/\\s+/g, ' ').trim() : null; };
  const charts = {}; ids.charts.forEach(id => { const e = document.getElementById(id); charts[id] = e ? { lines: e.querySelectorAll('svg polyline').length, bands: e.querySelectorAll('.mc-band').length,
    credit: ((e.querySelector('.mc-credit, .kt-credit') || {}).innerText || '').replace(/\\s+/g, ' ').trim(), links: [...e.querySelectorAll('a[href]')].map(a => a.getAttribute('href')),
    end: [...e.querySelectorAll('.mc-val, .kt-val')].map(x => x.textContent).slice(0, 4) } : null; });
  return { status: ids.status ? t(ids.status) : null, charts, spans: [...document.querySelectorAll('[data-mc-span]')].map(b => b.getAttribute('data-mc-span') + (b.getAttribute('aria-pressed') === 'true' ? '*' : '')),
    rows: ids.table ? n('#' + ids.table + ' tbody tr') : 0, count: ids.count ? t(ids.count) : null, mcStyle: !!document.getElementById('jh-mc-style'),
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""
PAGES = {
    "taiwan": {"path": "/taiwan-revenue.html", "status": "tw-status", "charts": ["tw-sales", "tw-cycle", "tw-mix", "tw-breadth"], "table": "tw-figures", "count": "tw-figures-count",
               "open": "#tw-figures-open", "section": "#s-charts", "kit": True, "credit": "Taiwan"},
    "global": {"path": "/global-cycle.html", "status": "gc-status", "charts": ["gc-world", "gc-breadth", "gc-regions", "gc-phases"], "table": "gc-figures", "count": "gc-figures-count",
               "open": "#gc-figures-open", "section": "#s-gc-charts", "kit": True, "credit": "JustHodl global business cycle model"},
    "korea": {"path": "/korea-trade.html", "status": "kt-status", "charts": ["kt-chips", "kt-growth", "kt-share", "kt-memory"], "table": "kt-figures", "count": "kt-figures-count",
              "open": "#kt-figures-open", "section": "#s-chips", "kit": False, "credit": "Ministry of Trade, Industry and Resources"},
}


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
    import boto3
    from ops_report import report
    A = load("ops_6846")
    s3 = boto3.client("s3", region_name="us-east-1")
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7472 - month-by-month charts on the Taiwan, global cycle and Korea pages, in a real browser (read only)")
        tw = json.loads(s3.get_object(Bucket=BUCKET, Key="data/taiwan-revenue.json")["Body"].read())
        th = tw.get("history") or {}
        r.log("Taiwan reading: version %s, month %s, history %s months from %s" % (tw.get("version"), tw.get("month"), len(th.get("months") or []), th.get("from")))
        gc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/global-business-cycle-composite-history.json")["Body"].read())
        r.log("Global cycle history: engine %s, %d months, last %s cli %s" % (gc.get("engine_version"), len(gc.get("global") or []), (gc.get("global") or [{}])[-1].get("period"), (gc.get("global") or [{}])[-1].get("cli")))

        r.section("1. the site serves the pages")
        ok = False
        for _ in range(40):
            try:
                g, t, k = fetch(BASE + "/global-cycle.html?t=%d" % (time.time() * 1000)), fetch(BASE + "/taiwan-revenue.html?t=%d" % (time.time() * 1000)), fetch(BASE + "/korea-trade.html?t=%d" % (time.time() * 1000))
                eng, kit = fetch(BASE + "/jh-chart-engine.js?t=%d" % (time.time() * 1000)), fetch(BASE + "/jh-month-charts.js?t=%d" % (time.time() * 1000))
                if 'id="gc-world"' in g and 'id="tw-mix"' in t and "kt-credit" in k and "btn-kor" in eng and "JHMonthCharts" in kit:
                    ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(ok, "the site serves the three pages, the chart kit, and the chart engine with the Korea chips button"):
            r.kv(status="RED")
            sys.exit(1)

        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)

            def look(page, ids):
                for _ in range(6):
                    try:
                        return page.evaluate(LOOK, ids)
                    except Exception:  # noqa: BLE001
                        page.wait_for_timeout(800)
                return {}

            def until(page, ids, test, tries=50, step=500):
                x = look(page, ids)
                for _ in range(tries):
                    if test(x):
                        return x
                    page.wait_for_timeout(step)
                    x = look(page, ids)
                return x

            def snap(page, name, sel=None, quality=60):
                for attempt in range(4):              # a page that reloads itself once (the site's own refresh) gets another try
                    try:
                        if sel:
                            page.evaluate("(s) => { const e = document.querySelector(s); if (e) e.scrollIntoView({ block: 'start' }); }", sel)
                            page.wait_for_timeout(500)
                        shots[name] = page.screenshot(type="jpeg", quality=quality)
                        return
                    except Exception as e:  # noqa: BLE001
                        r.log("   (picture %s, try %d: %s; the page navigated to %s)" % (name, attempt + 1, str(e)[:90], page.url[:90]))
                        page.wait_for_timeout(2500)

            drawn = lambda x: x.get("charts") and all(c and c.get("lines") for c in x["charts"].values())
            for n, (key, P) in enumerate(PAGES.items(), start=2):
                r.section("%d. %s" % (n, P["path"]))
                ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                page.goto("%s%s?nocache=%d" % (BASE, P["path"], time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                x = until(page, P, drawn)
                r.log("status: %s" % (x.get("status") or "")[:300])
                for cid, c in (x.get("charts") or {}).items():
                    r.log("   %s: %s" % (cid, json.dumps(c)[:400]))
                check(drawn(x), "all four charts are drawn: %s" % {k: (c or {}).get("lines") for k, c in (x.get("charts") or {}).items()})
                credits = [(c or {}).get("credit") or "" for c in (x.get("charts") or {}).values()]
                check(all(P["credit"] in c for c in credits), "every chart names its source (%s)" % (credits[0][:160] if credits else ""))
                if key == "korea":
                    links = [h for c in (x.get("charts") or {}).values() for h in (c or {}).get("links") or []]
                    check(len(links) >= 4 and all(h.startswith("https://www.motir.go.kr/") for h in links), "each chart links the ministry's own press board (%d links)" % len(links))
                if P["kit"]:
                    check(x.get("mcStyle") and len(x.get("spans") or []) == 3, "the chart kit is styled and offers three spans: %s" % x.get("spans"))
                    seen = []
                    for sp in ("5", "all", "10"):
                        page.click('[data-mc-span="%s"]' % sp)
                        page.wait_for_timeout(600)
                        y = look(page, P)
                        seen.append((sp, drawn(y), y.get("spans")))
                    check(all(d for _, d, _ in seen), "each span redraws the charts: %s" % seen)
                    page.evaluate("(s) => { const e = document.querySelector(s + ' svg.mc-chart'); if (!e) return; e.scrollIntoView({ block: 'center' }); }", "#" + P["charts"][0])
                    page.wait_for_timeout(300)
                    box = page.evaluate("(s) => { const e = document.querySelector(s + ' svg.mc-chart'); if (!e) return null; const b = e.getBoundingClientRect(); return [b.left, b.top, b.width, b.height]; }", "#" + P["charts"][0])
                    tip = None
                    if box:
                        page.mouse.move(box[0] + box[2] * 0.6, box[1] + box[3] * 0.5)
                        page.wait_for_timeout(400)
                        tip = page.evaluate("(s) => { const e = document.querySelector(s + ' .mc-tip'); return e ? e.innerText.replace(/\\s+/g, ' ').trim() : null; }", "#" + P["charts"][0])
                    check(tip and not tip.startswith("Move over"), "moving over a chart shows that month's figures: %s" % (tip or "")[:200])
                snap(page, key + "-1-charts", P["section"])
                before = x.get("rows") or 0
                if page.evaluate("(s) => { const b = document.querySelector(s); return !!(b && !b.hidden); }", P["open"]):
                    page.click(P["open"])
                    y = until(page, P, lambda y: (y.get("rows") or 0) > before, tries=12)
                    check((y.get("rows") or 0) > before, "Open the whole history: %s rows (was %s); %s" % (y.get("rows"), before, y.get("count")))
                else:
                    r.log("   the whole history is already open: %s rows" % before)
                if key == "taiwan":
                    check(len(th.get("months") or []) >= 120 and (x.get("charts") or {}).get("tw-cycle", {}).get("lines") == 4,
                          "the Taiwan charts run on the engine's whole history (%d months), the cycle chart with its four groups" % len(th.get("months") or []))
                if key == "global":
                    check("276 months" in (x.get("status") or "") or "months, January 2004" in (x.get("status") or ""), "the global charts cover every month since 2004: %s" % (x.get("status") or "")[:160])
                    check(((x.get("charts") or {}).get("gc-world") or {}).get("bands", 0) >= 1, "the world index's months under 100 are shaded")
                check(x.get("wide", 1) <= 0, "nothing off the side (%s px)" % x.get("wide"))
                check(not errs, "no script error%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
                ctx.close()

                ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                page.goto("%s%s?nocache=%d" % (BASE, P["path"], time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                y = until(page, P, drawn)
                check(drawn(y) and y.get("wide", 1) <= 0, "on a phone the charts draw and nothing runs off the side (%s px)" % y.get("wide"))
                snap(page, key + "-2-phone", P["section"], quality=55)
                check(not errs, "no script error on the phone%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
                ctx.close()

            r.section("5. the chart's Korea chips button")
            ctx = browser.new_context(viewport={"width": 1600, "height": 950}, user_agent=UA)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:180]))
            page.goto("%s/chart.html?s=NVDA&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(40):
                if page.evaluate("() => !!document.getElementById('btn-kor')"):
                    break
                page.wait_for_timeout(500)
            order = page.evaluate("() => [...document.querySelectorAll('.wsico.wsdesk')].map(b => b.id)")
            check("btn-kor" in order and order.index("btn-kor") == order.index("btn-wsts") + 1, "Korea chips sits right after World chips (%d desk buttons)" % len(order))
            page.wait_for_timeout(2500)
            page.evaluate("() => { const b = document.getElementById('btn-kor'); b.scrollIntoView({ block: 'center' }); b.click(); }")
            page.wait_for_timeout(1500)
            src = page.evaluate("() => { const f = document.querySelector('#ws-overlay iframe'); return f ? f.getAttribute('src') : null; }")
            check(src and "korea-trade.html" in src, "the button opens the Korea page in the chart's workspace (%s)" % src)
            frame = next((f for f in page.frames if "korea-trade" in (f.url or "")), None)
            inside = None
            if frame:
                for _ in range(40):
                    try:
                        inside = frame.evaluate("() => ({ lines: document.querySelectorAll('#kt-chips svg polyline').length, credits: document.querySelectorAll('.kt-credit').length })")
                    except Exception:  # noqa: BLE001
                        inside = None
                    if inside and inside.get("lines"):
                        break
                    page.wait_for_timeout(500)
            check(inside and inside.get("lines") and inside.get("credits"), "inside the chart the Korea page draws with its ministry credit: %s" % inside)
            snap(page, "korea-3-chart-workspace")
            check(not errs, "no script error on the chart%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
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
            r.ok("the month-by-month charts work on the live site: Taiwan, global cycle and Korea")


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""ops 9106 - live proof of the Pairs and Baskets Scanner (stat-arb.html) and the Event-Driven Desk (event-desk.html)
on desktop and phone width in a real browser (Khalid, 2026-12-17: "I like these build all of them", items 8 and 9).
Read only. Screenshots in the report (SHOT blocks)."""
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

NAME = "ops_9106_event_desk_stat_arb_browser_recheck"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"

LOOK_SA = """() => { const h = document.getElementById('sa'); if (!h) return {};
  const b = [...document.querySelectorAll('#sa-board tbody tr')];
  return { ready: h.getAttribute('data-sa-ready'), board: b.length, first: b.slice(0, 4).map(x => x.getAttribute('data-id') + ':' + x.className),
    all: document.querySelectorAll('#sa-all tbody tr').length, cells: document.querySelectorAll('#sa-heat .sa-cell').length,
    zpath: document.querySelectorAll('#sa-z path').length, pxpath: document.querySelectorAll('#sa-px path').length,
    trades: document.querySelectorAll('#sa-trades tbody tr').length, years: document.querySelectorAll('#sa-years tbody tr').length,
    firstYear: (document.querySelector('#sa-years tbody tr:last-child th') || {}).textContent,
    head: (document.getElementById('sa-detail-head') || {}).textContent, status: (document.getElementById('sa-status') || {}).textContent,
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""
LOOK_ED = """() => { const h = document.getElementById('ed'); if (!h) return {};
  const r = [...document.querySelectorAll('#ed-deals tbody tr')];
  return { ready: h.getAttribute('data-ed-ready'), deals: r.length, first: r.slice(0, 5).map(x => x.getAttribute('data-id') + ':' + x.className),
    spFirst: !r.some(x => x.classList.contains('bench')) || r[0].classList.contains('bench'), path: document.querySelectorAll('#ed-px path').length,
    odds: document.querySelectorAll('#ed-odds .n').length, cands: document.querySelectorAll('#ed-cands tbody tr').length,
    changes: document.querySelectorAll('#ed-changes tbody tr').length, eff: document.querySelectorAll('#ed-eff rect').length,
    spins: document.querySelectorAll('#ed-spins tbody tr').length, stakes: document.querySelectorAll('#ed-stakes tbody tr').length,
    years: document.querySelectorAll('#ed-years tbody tr').length, firstYear: (document.querySelector('#ed-years tbody tr:last-child th') || {}).textContent,
    est: document.querySelectorAll('.est').length, head: (document.getElementById('ed-detail-head') || {}).textContent,
    status: (document.getElementById('ed-status') || {}).textContent,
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
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.section("1. the site serves both pages and the data")
        ok = False
        for _ in range(45):
            try:
                a = fetch(BASE + "/stat-arb.html?t=%d" % (time.time() * 1000))
                b = fetch(BASE + "/event-desk.html?t=%d" % (time.time() * 1000))
                ok = 'id="sa"' in a and 'id="ed"' in b
                if ok:
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(ok, "stat-arb.html and event-desk.html are live"):
            sys.exit(1)

        A = load("ops_6846")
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

            def until(page, js, test, tries=90, step=500):
                x = look(page, js)
                for _ in range(tries):
                    if test(x):
                        return x
                    page.wait_for_timeout(step)
                    x = look(page, js)
                return x

            def snap(page, name, sel, q):
                page.evaluate("(s) => { const e = document.querySelector(s); if (e) e.scrollIntoView({ block: 'start' }); }", sel)
                page.wait_for_timeout(700)
                shots[name] = page.screenshot(type="jpeg", quality=q)

            r.section("2. desktop and phone")
            for label, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 390, "height": 844})):
                q = 55 if label == "desktop" else 48
                ctx = browser.new_context(viewport=vp, user_agent=UA, device_scale_factor=2 if label == "phone" else 1)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                page.goto("%s/stat-arb.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                x = until(page, LOOK_SA, lambda x: x.get("ready") == "1" and (x.get("zpath") or 0) >= 1)
                r.log("%s stat-arb: %s" % (label, json.dumps(x)[:1800]))
                check(x.get("ready") == "1" and (x.get("all") or 0) >= 100, "%s pairs page draws (%s spreads in the table)" % (label, x.get("all")))
                check((x.get("first") or [""])[0].endswith(":bench"), "%s S&P 500 vs equal weight first on the board (%s)" % (label, x.get("first")))
                check((x.get("cells") or 0) >= 50, "%s heat map cells (%s)" % (label, x.get("cells")))
                check((x.get("zpath") or 0) >= 1 and (x.get("pxpath") or 0) >= 2, "%s spread chart and both legs drawn" % label)
                check((x.get("years") or 0) >= 25 and "199" in str(x.get("firstYear")), "%s years table from the 1990s (%s rows, first %s)" % (label, x.get("years"), x.get("firstYear")))
                check((x.get("wide") or 0) <= 0, "%s pairs page: nothing off the side (%s px)" % (label, x.get("wide")))
                for sel, nm in (("#sa", "1-top"), ("#s-detail", "2-chart"), ("#s-heat", "3-heat"), ("#s-years", "4-years")):
                    snap(page, "%s-stat-arb-%s" % (label, nm), sel, q)
                page.goto("%s/event-desk.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                y = until(page, LOOK_ED, lambda x: x.get("ready") == "1")
                r.log("%s event-desk: %s" % (label, json.dumps(y)[:1800]))
                check(y.get("ready") == "1" and (y.get("deals") or 0) >= 5, "%s event desk draws (%s deals)" % (label, y.get("deals")))
                check(y.get("spFirst"), "%s S&P 500 targets first (%s)" % (label, y.get("first")))
                check((y.get("path") or 0) >= 1, "%s deal chart drawn" % label)
                check((y.get("est") or 0) >= 2, "%s odds labelled as estimate (%s labels)" % (label, y.get("est")))
                check((y.get("cands") or 0) >= 5, "%s index candidates (%s)" % (label, y.get("cands")))
                check((y.get("years") or 0) >= 25 and "199" in str(y.get("firstYear")), "%s deal years from the 1990s (%s rows, first %s)" % (label, y.get("years"), y.get("firstYear")))
                check((y.get("wide") or 0) <= 0, "%s event desk: nothing off the side (%s px)" % (label, y.get("wide")))
                for sel, nm in (("#ed", "1-top"), ("#s-detail", "2-chart"), ("#s-odds", "3-odds"), ("#s-index", "4-index"), ("#s-years", "5-years")):
                    snap(page, "%s-event-desk-%s" % (label, nm), sel, q)
                check(not errs, "%s: no script error%s" % (label, (": " + "; ".join(errs[:3])) if errs else ""))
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
            r.ok("both pages work: %s/stat-arb.html and %s/event-desk.html" % (BASE, BASE))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

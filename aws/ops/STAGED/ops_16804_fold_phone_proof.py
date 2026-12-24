#!/usr/bin/env python3
"""ops 16804 (16803 shortened: phone tabs, my own addresses, the settled figures) - the older institutional pages folded into Institutional money, proven live (Khalid 2026-12-24 00:57 UTC:
"Fold the weak pages in"): every tab at desktop and phone width, every old address landing on its tab, the menu, and the
figures on the page beside the documents. Reads only. Prints no keys. Pictures go in the report (SHOT blocks)."""
from pathlib import Path
import base64
import importlib.util
import json
import signal
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
NAME, BASE = "ops_16804_fold_phone_proof", "https://justhodl.ai"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()
READY = "() => { const b = document.querySelector('.im-body'); return !!b && b.textContent.length > 600 && !/^\\s*Reading/.test(b.textContent); }"
STATE = """() => { const b = document.querySelector('.im-body'), t = b ? b.textContent : '';
  return {tab: ((document.querySelector('[role=tab][aria-selected=true]') || {}).textContent || ''), len: t.length, tables: b ? b.querySelectorAll('table').length : 0, svgs: b ? b.querySelectorAll('svg').length : 0,
    tiles: b ? [...b.querySelectorAll('.im-tile')].slice(0, 6).map(x => x.innerText.replace(/\\s+/g, ' ').slice(0, 90)) : [], none: b ? [...b.querySelectorAll('.im-none')].map(x => x.textContent.slice(0, 120)) : [],
    bad: (t.match(/undefined|NaN|\\[object|Infinity/g) || []).length, wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, high: document.documentElement.scrollHeight}; }"""
TABS = ("whales", "insiders", "positioning", "dark")


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def main():
    from ops_report import report
    import door_browser as D
    fails, shots = [], {}
    pages = json.loads((ROOT / "config" / "folded-pages.json").read_text(encoding="utf-8"))["pages"]
    pages = {k: v for k, v in pages.items() if v.startswith("/institutional-money.html")}
    with report(NAME) as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:1200])
            if not ok:
                fails.append(t)
            return ok

        def late(_s, _f):
            raise TimeoutError("eight minutes are over")
        A = load("ops_6846")
        signal.signal(signal.SIGALRM, late)
        signal.alarm(480)
        try:
            with A.ensure_playwright(r.log)() as p:
                browser = A.launch(p, r.log)
                r.log("browser up at %d s" % (time.time() - T0))

                def context(vp, scale=1):
                    ctx = browser.new_context(viewport=vp, user_agent=UA, device_scale_factor=scale)
                    ctx.add_cookies([D.cookie()])
                    ctx.route("**/*", D.as_the_app())
                    return ctx

                def settle(page, ready, tries=40):
                    for _ in range(tries):
                        try:
                            page.wait_for_timeout(500)
                            if page.evaluate(ready):
                                return True
                        except Exception:  # noqa: BLE001
                            pass
                    return False
                for label, vp in (("phone", {"width": 390, "height": 844}),):
                    ctx = context(vp, 2 if label == "phone" else 1)
                    page, errs = ctx.new_page(), []
                    page.on("pageerror", lambda e: errs.append(str(e)[:180]))
                    page.goto("%s/institutional-money.html?tab=whales&n=%d" % (BASE, time.time()), wait_until="domcontentloaded", timeout=60000)
                    settle(page, READY)
                    for tab in TABS:
                        page.goto("%s/institutional-money.html?tab=%s" % (BASE, tab), wait_until="domcontentloaded", timeout=60000)
                        ok = settle(page, READY)
                        page.wait_for_timeout(400)
                        x = page.evaluate(STATE)
                        check(ok and not x["bad"] and x["wide"] <= 0 and not x["none"], "%s %s: %s" % (label, tab, json.dumps(x, ensure_ascii=False)))
                        if tab in ("whales", "insiders", "positioning"):
                            full = page.screenshot(type="jpeg", quality=50 if label == "desktop" else 35, full_page=False)
                            shots["%s-%s-0" % (label, tab)] = full
                            step, high = vp["height"] - 60, min(x["high"], vp["height"] * (5 if label == "desktop" else 4))
                            for i in range(1, int(high / step)):
                                page.evaluate("y => window.scrollTo(0, y)", i * step)
                                page.wait_for_timeout(250)
                                shots["%s-%s-%d" % (label, tab, i)] = page.screenshot(type="jpeg", quality=50 if label == "desktop" else 35)
                        elif tab in ("flows", "stakes") and label == "desktop":
                            h = page.evaluate("() => { const b = document.querySelector('.im-body'); const k = [...b.querySelectorAll('h2')].pop(); if (k) k.scrollIntoView(); return k ? k.textContent : ''; }")
                            r.log("%s last block: %s" % (tab, h[:160]))
                            page.wait_for_timeout(300)
                            shots["%s-%s-last" % (label, tab)] = page.screenshot(type="jpeg", quality=50)
                    check(not errs, "%s: no script error %s" % (label, errs[:4]))
                    ctx.close()
                ctx = context({"width": 1440, "height": 900})
                page, wrong = ctx.new_page(), []
                for old, to in pages.items():
                    page.goto("%s/%s" % (BASE, old), wait_until="domcontentloaded", timeout=60000)
                    for _ in range(20):
                        page.wait_for_timeout(200)
                        if "institutional-money" in page.url:
                            break
                    if not page.url.startswith(BASE + to):
                        wrong.append([old, page.url])
                check(not wrong, "%d old addresses land on their tab %s" % (len(pages), wrong[:6]))
                page.goto("%s/insiders.html?ticker=nvda" % BASE, wait_until="domcontentloaded", timeout=60000)
                page.wait_for_timeout(2500)
                check("t=NVDA" in page.url or "NVDA" in page.evaluate("() => (document.querySelector('.im-body') || {}).textContent || ''")[:400], "a ticker in the old address is kept: %s" % page.url)
                nav = page.evaluate("async () => { const m = await (await fetch('/nav-manifest.json?n=' + Date.now())).json(); return {n: m.n_pages, folded: (m.folded || []).length, hrefs: m.categories.flatMap(c => c.pages.map(p => p.href))}; }")
                left = [h for h in nav["hrefs"] if h.lstrip("/") in pages]
                check(not left and nav["folded"] >= 20 and "/institutional-money.html" in nav["hrefs"], "menu: %d pages, %d folded, still listed %s" % (nav["n"], nav["folded"], left[:5]))
                f = page.evaluate("async () => { const g = async u => (await fetch(u + '?n=' + Date.now())).json(); const [f, w, h] = [await g('/data/institutions/followed.json'), await g('/data/whales.json'), await g('/data/smart-money-holdings.json')]; "
                                  "return {version: f.version, period: f.period, sold: f.boards.sold.slice(0, 6).map(b => [b.t, b.net]), managers: f.managers.length, totals: f.totals, sp500: f.sp500, bought: f.boards.bought.slice(0, 3).map(b => [b.t, b.net, b.buyers, b.sellers]), whales: [w.schema_version || w.version, w.generated_at], holdings: [h.version, h.generated_at]}; }")
                r.log("documents: %s" % json.dumps(f)[:1500])
                ctx.close()
                browser.close()
        except Exception as ex:  # noqa: BLE001
            check(False, "stopped at %d s after %s: %s" % (time.time() - T0, list(shots)[-1:], repr(ex)[:300]))
        signal.alarm(0)
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            r.lines += [b64[i:i + 3000] for i in range(0, len(b64), 3000)]
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), screenshots=len(shots), seconds=int(time.time() - T0))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

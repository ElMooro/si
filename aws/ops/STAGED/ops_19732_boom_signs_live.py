#!/usr/bin/env python3
"""ops 19732 - Booms and busts ahead proven live (Khalid, Dec 30 20:27 UTC): the page at 1440 and 390 pixels through the sign-in door with
every part drawn, every chip and row pressed, the words against the documents, the icon under GO and the GO commands.  Writes nothing."""
from pathlib import Path
import importlib.util
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
NAME, BASE = "ops_19732_boom_signs_live", "https://justhodl.ai"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
CLIP = """() => ({wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, clip: [...document.querySelectorAll('svg.bs-svg')].map(s => { const b = s.getBoundingClientRect(); return [s.id, [...s.querySelectorAll('text')].filter(x => { const c = x.getBoundingClientRect(); return c.right > b.right + 1 || c.left < b.left - 1 || c.top < b.top - 1 || c.bottom > b.bottom + 1; }).map(x => x.textContent)]; }).filter(x => x[1].length)})"""
STATE = """() => { const n = s => document.querySelectorAll(s).length, t = (s, k) => ((document.querySelector(s) || {}).textContent || '').slice(0, k || 700);
  return {ready: document.documentElement.getAttribute('data-bs-ready'), status: t('#bs-status'), read: t('#bs-read', 900), first: t('#bs-all tbody th', 7), all: n('#bs-all tbody tr'), pick: n('#bs-pick option'), one: n('#bs-one-svg path'), why: n('#bs-why .bs-bar'),
    metals: n('#bs-metals tbody tr'), metal: n('#bs-m-svg path'), mnote: t('#bs-metals-note'), series: n('#bs-series tbody tr'), ser: n('#bs-s-svg path'), best: n('#bs-best tbody tr'), worst: n('#bs-worst tbody tr'), snote: t('#bs-stocks-note'), facts: t('#bs-facts'), test: t('#bs-test-read', 1200), years: n('#bs-y-svg rect'), signs: n('#bs-signs tbody tr'), mtest: n('#bs-mtest tbody tr'),
    bad: (document.querySelector('main, .wrap, body').innerText.match(/undefined|NaN|Infinity|\\[object|FAKE|Made-up/g) || []).length}; }"""


def main():
    from ops_report import report
    import door_browser as D
    fails = []
    with report(NAME) as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:1500])
            if not ok:
                fails.append(t)
            return ok
        import jh_pass  # noqa: F401

        def text(name):
            with urllib.request.urlopen(urllib.request.Request("%s/%s?n=%d" % (BASE, name, time.time()), headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=60) as z:
                return z.read().decode("utf-8", "replace")
        want = (ROOT / "jh-boom-signs.js").read_text(encoding="utf-8").split("*/", 1)[1].strip()
        live = False
        for _ in range(20):
            try:
                live = want in text("jh-boom-signs.js")
            except Exception:  # noqa: BLE001
                live = False
            if live:
                break
            time.sleep(12)
        check(live, "justhodl.ai serves this version of the page's script")
        go, cats = text("jh-chart-bbgo.js"), text("jh-tool-cats.js")
        check(all('id: "%s"' % k in go for k in ("BSIGN", "BSALL", "METDEM", "ORDFR", "BSTEST")) and '"t-signs"' in cats, "the GO commands and the icon's file are live")
        spec = importlib.util.spec_from_file_location("a", next((ROOT / "aws/ops/STAGED").glob("ops_6846_*.py")))
        A = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(A)
        with A.ensure_playwright(r.log)() as p:
            browser = A.launch(p, r.log)

            def open_page(vp, path, ready, tries=45):
                ctx = browser.new_context(viewport=vp, user_agent=UA)
                ctx.add_cookies([D.cookie()])
                ctx.route("**/*", D.as_the_app())
                page, errs = ctx.new_page(), []
                page.on("pageerror", lambda e: errs.append(str(e)[:180]))
                page.goto(BASE + path, wait_until="domcontentloaded", timeout=90000)
                for _ in range(tries):
                    page.wait_for_timeout(1000)
                    try:
                        if page.evaluate(ready):
                            break
                    except Exception:  # noqa: BLE001
                        pass
                return ctx, page, errs
            for label, w, h in (("desktop", 1440, 900), ("phone", 390, 844)):
                ctx, page, errs = open_page({"width": w, "height": h}, "/boom-signs.html?n=%d" % time.time(), "() => !!document.documentElement.getAttribute('data-bs-ready')")
                page.wait_for_timeout(1500)
                z, c = page.evaluate(STATE), page.evaluate(CLIP)
                r.log("%s: %s %s" % (label, json.dumps(z, ensure_ascii=False)[:5000], json.dumps(c)))
                check(z["ready"] == "1" and not z["bad"] and not errs and not c["clip"], "%s: page ready, no script error, no broken words, no cut labels %s" % (label, errs[:2]))
                check(z["first"] == "S&P 500" and z["all"] == 26 and z["pick"] > 100 and z["one"] == 2 and z["why"] >= 3 and z["metals"] == 13 and z["metal"] == 2 and z["series"] >= 25 and z["ser"] == 1 and z["best"] == 26 and z["worst"] == 26 and z["years"] >= 90 and z["signs"] >= 3 and z["mtest"] >= 10, "%s: every part drawn, S&P 500 first" % label)
                check(c["wide"] <= 0, "%s: nothing off the side (%s px)" % (label, c["wide"]))
                k = page.evaluate("async () => { let n = 0; for (const id of ['bs-sort','bs-m-pick','bs-g-pick']) for (let i = 0; i < document.querySelectorAll('#' + id + ' button').length; i++) { document.querySelectorAll('#' + id + ' button')[i].click(); n++; await new Promise(z => setTimeout(z, 40)); } const s = document.getElementById('bs-pick'); for (let i = 0; i < s.options.length; i++) { s.selectedIndex = i; s.onchange(); n++; } for (let i = 0; i < document.querySelectorAll('#bs-series [data-k]').length; i++) { document.querySelectorAll('#bs-series [data-k]')[i].click(); n++; } document.getElementById('bs-all-more').click(); await new Promise(z => setTimeout(z, 200)); return n; }")
                y, c = page.evaluate(STATE), page.evaluate(CLIP)
                check(k > 150 and not y["bad"] and not errs and not c["clip"] and c["wide"] <= 0 and y["all"] > 100, "%s: %d chips, industries and rows pressed, all still whole %s %s" % (label, k, errs[:2], c))
                ctx.close()
            ctx, page, errs = open_page({"width": 1440, "height": 900}, "/carry-trade.html?n=%d" % time.time(), "() => !!window.JHToolCats && document.querySelectorAll('.jhnav-tile').length > 5", 30)
            tiles = page.evaluate("() => [...document.querySelectorAll('.jhnav-tile')].map(x => x.textContent.trim().slice(0, 28))")
            check(any(t.startswith("Booms and busts") for t in tiles), "side menu icons: %s" % tiles[:18])
            ctx.close()
            ctx, page, errs = open_page({"width": 1440, "height": 900}, "/bb-go.html?n=%d" % time.time(), "() => document.body.innerHTML.includes('BSIGN')", 30)
            check(page.evaluate("() => document.body.innerHTML.includes('/boom-signs.html')"), "the GO page shows the BSIGN card")
            ctx.close()
            browser.close()
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

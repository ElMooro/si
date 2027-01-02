#!/usr/bin/env python3
"""ops 19841 - Leading indicators proven live (Khalid, Dec 31 18:04 UTC): the page at 1440 and 390 pixels through the sign-in door with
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
NAME, BASE = "ops_19841_leading_indicators_live", "https://justhodl.ai"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
CLIP = """() => ({wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, clip: [...document.querySelectorAll('svg.li-svg')].map(s => { const b = s.getBoundingClientRect(); return [s.id, [...s.querySelectorAll('text')].filter(x => { const c = x.getBoundingClientRect(); return c.right > b.right + 1 || c.left < b.left - 1 || c.top < b.top - 1 || c.bottom > b.bottom + 1; }).map(x => x.textContent)]; }).filter(x => x[1].length)})"""
STATE = """() => { const n = s => document.querySelectorAll(s).length, t = (s, k) => ((document.querySelector(s) || {}).textContent || '').slice(0, k || 700);
  return {ready: document.documentElement.getAttribute('data-li-ready'), err: window.__liErr || [], status: t('#li-status'), now: t('#li-now', 400), pts: t('#li-pts', 3000), first: t('#li-list tbody th', 7), rows: n('#li-list tbody tr'), pick: n('#li-pick option'), cells: n('#li-cells g[data-k]'), clock: n('#li-clock circle'), map: n('#li-map rect'), bars: n('#li-br rect'),
    after: n('#li-after tbody tr'), test: t('#li-br-test', 1200), one: n('#li-one path'), year: n('#li-oney rect'), what: t('#li-what', 1500), parts: n('#li-parts g'), us: t('#li-us-words'), score: n('#li-score tbody tr'), sc: t('#li-sc-words', 900), lead: n('#li-lead tbody tr'), nots: n('#li-not tbody tr'), nn: t('#li-not-sub'), els: n('#li-else a'),
    bad: (document.querySelector('.wrap').innerText.match(/undefined|NaN|Infinity|\\[object/g) || []).length}; }"""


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
        want = (ROOT / "jh-leading-indicators.js").read_text(encoding="utf-8").split("*/", 1)[1].strip()
        live = False
        for _ in range(20):
            try:
                live = want in text("jh-leading-indicators.js")
            except Exception:  # noqa: BLE001
                live = False
            if live:
                break
            time.sleep(12)
        check(live, "justhodl.ai serves this version of the page's script")
        go, cats = text("jh-chart-bbgo.js"), text("jh-tool-cats.js")
        check(all('id: "%s"' % k in go for k in ("LEADI", "LEADC", "USLEI", "LEADT")) and '"t-lead"' in cats, "the GO commands and the icon's file are live")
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
                ctx, page, errs = open_page({"width": w, "height": h}, "/leading-indicators.html?n=%d" % time.time(), "() => !!document.documentElement.getAttribute('data-li-ready')")
                page.wait_for_timeout(1500)
                z, c = page.evaluate(STATE), page.evaluate(CLIP)
                r.log("%s: %s %s" % (label, json.dumps(z, ensure_ascii=False)[:5000], json.dumps(c)))
                check(z["ready"] == "0" and not z["err"] and not z["bad"] and not errs and not c["clip"], "%s: page ready, no script error, no broken words, no cut labels %s %s" % (label, errs[:2], z["err"]))
                check(z["first"] == "S&P 500" and z["rows"] == 63 and z["pick"] >= 40 and z["cells"] == 17 and z["clock"] == 17 and z["map"] > 1000 and z["bars"] > 200 and z["after"] == 5 and z["one"] == 2 and z["year"] > 200 and z["parts"] >= 8 and z["score"] >= 40 and z["lead"] >= 18 and z["nots"] >= 5 and z["els"] == 6, "%s: every part drawn, S&P 500 first" % label)
                check(c["wide"] <= 0, "%s: nothing off the side (%s px)" % (label, c["wide"]))
                k = page.evaluate("async () => { let n = 0; for (const id of ['li-brk','li-brr','li-mapk','li-oner','li-leadk','li-kind']) for (let i = 0; i < document.querySelectorAll('#' + id + ' button').length; i++) { document.querySelectorAll('#' + id + ' button')[i].click(); n++; await new Promise(z => setTimeout(z, 40)); } document.querySelector('#li-kind button').click(); const s = document.getElementById('li-pick'); for (let i = 0; i < s.options.length; i++) { s.selectedIndex = i; s.onchange(); n++; } for (const q of ['#li-list [data-k]','#li-score [data-k]','#li-cells [data-k]','#li-clock [data-k]']) for (let i = 0; i < Math.min(20, document.querySelectorAll(q).length); i++) { document.querySelectorAll(q)[i].dispatchEvent(new MouseEvent('click', {bubbles: true})); n++; } await new Promise(z => setTimeout(z, 200)); return n; }")
                y, c = page.evaluate(STATE), page.evaluate(CLIP)
                check(k > 100 and not y["bad"] and not y["err"] and not errs and not c["clip"] and c["wide"] <= 0 and y["rows"] == 63, "%s: %d chips, indicators and rows pressed, all still whole %s %s" % (label, k, errs[:2], c))
                ctx.close()
            ctx, page, errs = open_page({"width": 1440, "height": 900}, "/carry-trade.html?n=%d" % time.time(), "() => !!window.JHToolCats && document.querySelectorAll('.jhnav-tile').length > 5", 30)
            tiles = page.evaluate("() => [...document.querySelectorAll('.jhnav-tile')].map(x => x.textContent.trim().slice(0, 28))")
            check(any(t.startswith("Leading indicators") for t in tiles), "side menu icons: %s" % tiles[:18])
            ctx.close()
            ctx, page, errs = open_page({"width": 1440, "height": 900}, "/bb-go.html?n=%d" % time.time(), "() => document.body.innerHTML.includes('LEADI')", 30)
            check(page.evaluate("() => document.body.innerHTML.includes('/leading-indicators.html')"), "the GO page shows the LEADI card")
            ctx.close()
            browser.close()
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

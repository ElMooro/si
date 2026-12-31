#!/usr/bin/env python3
"""ops 19800 - New orders proven live (Khalid, Dec 31 18:02 UTC): the page at 1440 and 390 pixels through the sign-in door with every part drawn,
every chip, row, figure and industry pressed, the words against the documents, the icon under GO and the GO commands.  Writes nothing."""
from pathlib import Path
import importlib.util
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
NAME, BASE = "ops_19800_new_orders_live", "https://justhodl.ai"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
CLIP = """() => ({wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, clip: [...document.querySelectorAll('svg.no-svg')].map(s => { const b = s.getBoundingClientRect(); return [s.id, [...s.querySelectorAll('text')].filter(x => { const c = x.getBoundingClientRect(); return c.right > b.right + 1 || c.left < b.left - 1 || c.top < b.top - 1 || c.bottom > b.bottom + 1; }).map(x => x.textContent)]; }).filter(x => x[1].length)})"""
STATE = """() => { const n = s => document.querySelectorAll(s).length, t = (s, k) => ((document.querySelector(s) || {}).textContent || '').slice(0, k || 700);
  return {ready: document.documentElement.getAttribute('data-no-ready'), status: t('#no-status'), head: t('#no-head'), say: t('#no-say', 1800), tiles: n('.no-tile'), line: n('#no-svg path'), parts: n('.no-part'), ind: n('#no-ind tbody tr'), one: n('#no-i-svg path'), map: +((document.querySelector('.jwm-map') || {getAttribute: () => 0}).getAttribute('data-coloured') || 0),
    breadth: n('#no-b-svg path'), land: n('#no-land tbody tr'), his: n('#no-his tbody tr'), hisn: t('#no-his-sub'), co: n('#no-co tbody tr'), verdict: t('#no-verdict'), test: n('#no-test tbody tr'), cross: n('#no-cross tbody tr'), rec: n('#no-rec tbody tr'), method: t('#no-method', 200),
    first: ['#no-ind', '#no-land', '#no-his', '#no-co', '#no-test'].map(s => t(s + ' tbody th', 7)), bad: (document.querySelector('.wrap').innerText.match(/undefined|NaN|Infinity|\\[object/g) || []).length}; }"""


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
        want = (ROOT / "jh-new-orders.js").read_text(encoding="utf-8").split("*/", 1)[1].strip()
        live = False
        for _ in range(45):
            try:
                live = want in text("jh-new-orders.js")
            except Exception:  # noqa: BLE001
                live = False
            if live:
                break
            time.sleep(12)
        check(live, "justhodl.ai serves this version of the page's script")
        go, cats = text("jh-chart-bbgo.js"), text("jh-tool-cats.js")
        check(all('id: "%s"' % k in go for k in ("NEWORD", "ORDIND", "ORDMAP", "ORDTIK", "ORDTST")) and '"t-orders"' in cats, "the GO commands and the icon's file are live")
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
                ctx, page, errs = open_page({"width": w, "height": h}, "/new-orders.html?n=%d" % time.time(), "() => !!document.documentElement.getAttribute('data-no-ready')")
                page.wait_for_timeout(2500)
                z, c = page.evaluate(STATE), page.evaluate(CLIP)
                r.log("%s: %s %s" % (label, json.dumps(z, ensure_ascii=False)[:6000], json.dumps(c)))
                check(z["ready"] == "1" and not z["bad"] and not errs and not c["clip"], "%s: page ready, no script error, no broken words, no cut labels %s" % (label, errs[:2]))
                check(z["first"] == ["S&P 500"] * 5 and z["tiles"] == 6 and z["line"] == 2 and z["parts"] == 12 and z["ind"] == 26 and z["one"] == 2 and z["map"] >= 40 and z["breadth"] == 2 and z["land"] >= 40 and z["his"] >= 45 and z["co"] >= 15 and z["test"] == 25 and z["cross"] == 7 and z["rec"] >= 10, "%s: every part drawn, S&P 500 first in all five lists" % label)
                check(c["wide"] <= 0, "%s: nothing off the side (%s px)" % (label, c["wide"]))
                k = page.evaluate("""async () => { let n = 0; const nap = q => new Promise(z => setTimeout(z, q));
                  for (const id of ['no-view','no-vs','no-span','no-ind-sort','no-i-view','no-lists','no-form','no-pick']) for (let i = 0; i < document.querySelectorAll('#' + id + ' button').length; i++) { document.querySelectorAll('#' + id + ' button')[i].click(); n++; await nap(30); }
                  const s = document.getElementById('no-more'); for (let i = 0; i < s.options.length; i++) { s.selectedIndex = i; s.onchange(); n++; if (!document.querySelector('#no-svg path')) return -i - 1; }
                  for (const q of ['#no-ind tr[data-s]', '#no-land tr[data-go]', '#no-his tr[data-go]', '#no-test tr[data-go]']) for (let i = 0; i < document.querySelectorAll(q).length; i++) { document.querySelectorAll(q)[i].click(); n++; }
                  await nap(300); return n; }""")
                y, c = page.evaluate(STATE), page.evaluate(CLIP)
                check(k > 200 and not y["bad"] and not errs and not c["clip"] and c["wide"] <= 0, "%s: %d chips, figures and rows pressed, all still whole %s %s" % (label, k, errs[:2], c))
                if label == "desktop":
                    doc = page.evaluate("() => { const d = JHNewOrders.state.doc; return {at: d.generated_at, live: d.live, luck: d.test.luck, src: Object.keys(d.sources).map(k => [k, d.sources[k].ok, d.sources[k].newest]), none: d.tickers.filter(x => !x.id).map(x => [x.t, x.note])}; }")
                    r.log(json.dumps(doc, ensure_ascii=False))
                    check(doc["live"][0] >= 55 and str(doc["live"][0]) in z["hisn"] and z["head"].startswith("Orders "), "tickers live: %s of %s; %s" % (doc["live"][0], doc["live"][1], z["head"]))
                ctx.close()
            ctx, page, errs = open_page({"width": 1440, "height": 900}, "/carry-trade.html?n=%d" % time.time(), "() => !!window.JHToolCats && document.querySelectorAll('.jhnav-tile').length > 5", 30)
            tiles = page.evaluate("() => [...document.querySelectorAll('.jhnav-tile')].map(x => x.textContent.trim().slice(0, 28))")
            check(any(t.startswith("New orders") for t in tiles), "side menu icons: %s" % tiles[:20])
            ctx.close()
            ctx, page, errs = open_page({"width": 1440, "height": 900}, "/bb-go.html?n=%d" % time.time(), "() => document.body.innerHTML.includes('NEWORD')", 30)
            check(page.evaluate("() => document.body.innerHTML.includes('/new-orders.html')"), "the GO page shows the NEWORD card")
            ctx.close()
            browser.close()
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

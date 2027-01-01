#!/usr/bin/env python3
"""ops 20180 - Money markets proven live (Khalid, Jan 1 20:46 UTC): the page at 1440 and 390 pixels through the sign-in door with every part drawn,
every chip, row and line pressed, the phone document, the icon under GO and the GO commands.  Writes pictures for the report only."""
from pathlib import Path
import importlib.util
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
NAME, BASE = "ops_20180_money_markets_live", "https://justhodl.ai"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
CLIP = """() => ({wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, clip: [...document.querySelectorAll('svg.mk-svg,svg.mk-lad,svg.mk-grid')].map(s => { const b = s.getBoundingClientRect(); return [s.id, [...s.querySelectorAll('text')].filter(x => { const c = x.getBoundingClientRect(); return c.right > b.right + 1 || c.left < b.left - 1 || c.top < b.top - 1 || c.bottom > b.bottom + 1; }).map(x => x.textContent)]; }).filter(x => x[1].length)})"""
STATE = """() => { const n = s => document.querySelectorAll(s).length, t = (s, k) => ((document.querySelector(s) || {}).textContent || '').slice(0, k || 700);
  return {ready: document.documentElement.getAttribute('data-mk-ready'), status: t('#mk-status'), head: t('#mk-head'), say: t('#mk-say', 1800), lamps: n('.mk-lamp'), tiles: n('.mk-tile'), board: n('#mk-board tbody tr'), line: n('#mk-svg path'), sp: n('#mk-sp path'), cor: n('#mk-cor path'), curve: n('#mk-curve path'),
    spikes: n('#mk-spikes tbody tr'), cp: n('#mk-cp path'), gap: n('#mk-gap path'), cd: n('#mk-cd path'), flows: n('#mk-flows tbody tr'), hold: n('#mk-hold .mk-bar'), types: n('#mk-types tbody tr'), res: n('#mk-res path'), aid: n('#mk-aid path'), map: +((document.querySelector('.jwm-map') || {getAttribute: () => 0}).getAttribute('data-coloured') || 0),
    land: n('#mk-land tbody tr'), grid: n('#mk-grid rect'), crises: n('#mk-crises tbody tr'), method: t('#mk-method', 200), first: ['#mk-board', '#mk-flows', '#mk-land'].map(s => t(s + ' tbody th', 7)), bad: (document.querySelector('.wrap').innerText.match(/undefined|NaN|Infinity|\\[object/g) || []).length}; }"""


def main():
    from ops_report import report
    import door_browser as D
    fails = []
    import os
    r_dir = os.environ.get("JH_PICS") or "/tmp/mm-pics"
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
        want = (ROOT / "jh-money-markets.js").read_text(encoding="utf-8").split("*/", 1)[1].strip()
        live = False
        for _ in range(45):
            try:
                live = want in text("jh-money-markets.js")
            except Exception:  # noqa: BLE001
                live = False
            if live:
                break
            time.sleep(12)
        check(live, "justhodl.ai serves this version of the page's script")
        go, cats = text("jh-chart-bbgo.js"), text("jh-tool-cats.js")
        check(all('id: "%s"' % k in go for k in ("MONEY", "MONEYS", "MONEYF", "MONEYC", "MONEYW", "MONEYT")) and '"t-money"' in cats, "the GO commands and the icon's file are live")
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
                ctx, page, errs = open_page({"width": w, "height": h}, "/money-markets.html?n=%d" % time.time(), "() => !!document.documentElement.getAttribute('data-mk-ready')")
                page.wait_for_timeout(2500)
                z, c = page.evaluate(STATE), page.evaluate(CLIP)
                r.log("%s: %s %s" % (label, json.dumps(z, ensure_ascii=False)[:6000], json.dumps(c)))
                check(z["ready"] == "1" and not z["bad"] and not errs and not c["clip"], "%s: page ready, no script error, no broken words, no cut labels %s" % (label, errs[:2]))
                check(z["first"] == ["S&P 500"] * 3 and z["lamps"] == 14 and z["tiles"] == 12 and z["board"] >= 40 and z["line"] == 1 and z["sp"] == 1 and z["cor"] == 4 and z["curve"] == 5 and z["spikes"] == 24 and z["cp"] == 3 and z["gap"] == 2 and z["cd"] == 5 and z["flows"] >= 6 and z["hold"] >= 10 and z["types"] == 3 and z["res"] == 3 and z["aid"] == 3 and z["map"] >= 40 and z["land"] >= 22 and z["grid"] > 300 and z["crises"] == 15, "%s: every part drawn, S&P 500 first in all three lists" % label)
                check(c["wide"] <= 0, "%s: nothing off the side (%s px)" % (label, c["wide"]))
                out = Path(r_dir) / label
                out.mkdir(parents=True, exist_ok=True)
                page.evaluate("() => { const h = document.querySelector('header'); if (h) h.style.position = 'static'; }")
                for q in page.evaluate("() => [...document.querySelectorAll('section')].map(s => s.id)"):
                    (out / (q + ".jpg")).write_bytes(page.locator("#" + q).screenshot(type="jpeg", quality=72))
                page.evaluate("() => scrollTo(0, 0)")
                page.screenshot(path=str(out / "top.jpg"), type="jpeg", quality=80)
                k = page.evaluate("""async () => { let n = 0; const nap = q => new Promise(z => setTimeout(z, q)), J = window.JHMoneyMarkets;
                  for (const id of ['mk-groups','mk-view','mk-span','mk-curve-pick','mk-spike-pick','mk-pick']) for (let i = 0; i < document.querySelectorAll('#' + id + ' button').length; i++) { document.querySelectorAll('#' + id + ' button')[i].click(); n++; await nap(40); }
                  const s = document.getElementById('mk-more'); for (let i = 0; i < s.options.length; i++) { await J.pick(s.options[i].value); n++; if (!document.querySelector('#mk-svg path')) return -i - 1; }
                  for (const q of ['#mk-groups button', '#mk-board tr[data-go]', '#mk-spikes tr[data-go]', '#mk-land tr[data-go]', '#mk-crises tr[data-go]']) for (let i = 0; i < (q.includes('groups') ? 1 : document.querySelectorAll(q).length); i++) { document.querySelectorAll(q)[i].click(); n++; }
                  await nap(1200); return n; }""")
                y, c = page.evaluate(STATE), page.evaluate(CLIP)
                check(k > 200 and not y["bad"] and not errs and not c["clip"] and c["wide"] <= 0, "%s: %d chips, lines and rows pressed, all still whole %s %s" % (label, k, errs[:2], c))
                if label == "desktop":
                    doc = page.evaluate("() => { const d = JHMoneyMarkets.state.doc; return {at: d.generated_at, as_of: d.as_of, now: d.now, n: d.lines.length, late: d.sources.filter(x => !x.ok).map(x => x.name)}; }")
                    p2 = page.evaluate("async () => { const r = await fetch('/data/money-markets/phone.json'), t = await r.text(), d = JSON.parse(t); return {kb: Math.round(t.length / 1000), head: d.head, tiles: d.tiles.length, signs: d.signs.length}; }")
                    r.log(json.dumps([doc, p2], ensure_ascii=False))
                    check(doc["n"] >= 130 and z["head"].startswith("Money markets are ") and p2["tiles"] >= 11 and p2["signs"] == 14 and p2["kb"] < 60 and p2["head"] in z["head"], "the document and the phone's own file agree: %s" % p2)
                ctx.close()
            ctx, page, errs = open_page({"width": 1440, "height": 900}, "/carry-trade.html?n=%d" % time.time(), "() => !!window.JHToolCats && document.querySelectorAll('.jhnav-tile').length > 5", 30)
            tiles = page.evaluate("() => [...document.querySelectorAll('.jhnav-tile')].map(x => x.textContent.trim().slice(0, 28))")
            check(any(t.startswith("Money markets") for t in tiles), "side menu icons: %s" % tiles[:20])
            ctx.close()
            ctx, page, errs = open_page({"width": 1440, "height": 900}, "/bb-go.html?n=%d" % time.time(), "() => document.body.innerHTML.includes('MONEY')", 30)
            check(page.evaluate("() => document.body.innerHTML.includes('/money-markets.html')"), "the GO page shows the MONEY card")
            ctx.close()
            browser.close()
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

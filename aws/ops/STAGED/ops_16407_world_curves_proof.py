#!/usr/bin/env python3
"""ops 16407 - world yield curves proven live (Khalid Dec 23 19:31 UTC).

  A. justhodl.ai/world-curves.html at desktop and phone width: tiles, big chart, a chart for every line, years, carry, whole
     curves, the record; every single line opened on the big chart draws; no script error, nothing off the side
  B. the icon under GO on the site's side menu, the GO commands and the links on the desks
Changes nothing; prints no keys.  Pictures go in the report (SHOT blocks)."""
from pathlib import Path
import base64
import importlib.util
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
NAME, BASE = "ops_16407_world_curves_proof", "https://justhodl.ai"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()
STATE_JS = """() => { try { const q = s => document.querySelector(s), n = s => document.querySelectorAll(s).length, t = s => ((q(s) || {}).textContent || '').slice(0, 500);
  return {ready: document.documentElement.getAttribute('data-wc-ready'), status: t('#wc-status'), read: t('#wc-read'), tiles: n('#wc-tiles path[data-mini]'), line: [...document.querySelectorAll('#wc-chart path[data-line]')].map(x => x.getAttribute('data-line')),
    rec: n('#wc-chart .rec'), fx: n('#wc-fx path[data-fx]'), note: t('#wc-chart-note'), all: n('#wc-all path[data-mini]'), cards: n('#wc-all .wc-card'), rows: n('#wc-all tr[data-l]'), years: n('#wc-years tbody tr'), carry: n('#wc-carry tbody tr'), shapes: n('#wc-shapes path[data-shape]'),
    tests: n('#wc-tests tbody tr'), tnote: t('#wc-tests-note'), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}; } catch (e) { return {err: String(e).slice(0, 200)}; } }"""
WALK_JS = """async () => { const J = window.JHWorldCurves, S = J.state(), bad = [], late = []; let n = 0;
  for (const l of S.doc.lines) { await J.show(l.id, true); const p = document.querySelector('#wc-chart path[data-line]'), h = S.h[l.id]; if (!p || p.getAttribute('data-line') !== l.id || p.getAttribute('d').length < 200 || !h || h.p.length < 24) bad.push(l.id); else n++; if (h && h.p[0][0] > '1996-12-31') late.push(l.id); }
  J.setMode('yoy'); let y = 0; for (const l of S.doc.lines) { await J.show(l.id, true); const p = document.querySelector('#wc-chart path[data-line]'); if (p && p.getAttribute('d').length > 100) y++; else bad.push('yoy ' + l.id); } J.setMode('level'); await J.show('US2S10S', true);
  return {drawn: n, yoy: y, of: S.doc.lines.length, late: late.length, bad: bad.slice(0, 20)}; }"""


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

    def text(url):
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=60) as x:
            return x.read().decode("utf-8", "replace")
    icon = "t-curves" in (ROOT / "jh-tool-cats.js").read_text()
    with report(NAME) as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:1500])
            if not ok:
                fails.append(t)
            return ok
        plain = lambda t: re.sub(r"\?v=[\w.-]+|\s+", "", t)
        want, served, seen = plain((ROOT / "jh-world-curves.js").read_text())[:4000], False, ""
        while time.time() - T0 < 420:
            try:
                seen = text("%s/jh-world-curves.js?n=%d" % (BASE, time.time()))
                if want in plain(seen) and (not icon or "t-curves" in text("%s/jh-tool-cats.js?n=%d" % (BASE, time.time()))):
                    served = True
                    break
            except Exception as ex:  # noqa: BLE001
                seen = repr(ex)[:200]
            time.sleep(12)
        if not check(served, "justhodl.ai serves this version of the page after %d s (%d letters: %s)" % (time.time() - T0, len(seen), seen[:160].replace("\n", " "))):
            sys.exit(1)
        A = load("ops_6846")
        with A.ensure_playwright(r.log)() as p:
            browser = A.launch(p, r.log)
            r.log("browser up at %d s" % (time.time() - T0))

            def open_page(vp, path, ready, scale=1, tries=45):
                ctx = browser.new_context(viewport=vp, user_agent=UA, device_scale_factor=scale)
                ctx.add_cookies([D.cookie()])
                ctx.route("**/*", D.as_the_app())
                page, errs = ctx.new_page(), []
                page.on("pageerror", lambda e: errs.append(str(e)[:180]))
                page.goto("%s%s" % (BASE, path), wait_until="domcontentloaded", timeout=90000)
                for _ in range(tries):
                    try:                                       # the site's menu reloads a brand-new browser once
                        page.wait_for_timeout(1000)
                        if page.evaluate(ready):
                            break
                    except Exception:  # noqa: BLE001
                        pass
                return ctx, page, errs
            for label, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 390, "height": 844})):
                ctx, page, errs = open_page(vp, "/world-curves.html?n=%d" % time.time(), "() => document.documentElement.getAttribute('data-wc-ready') === '1'", 2 if label == "phone" else 1)
                page.wait_for_timeout(2000)
                x = page.evaluate(STATE_JS)
                r.log("%s: %s" % (label, json.dumps(x)[:2400]))

                def shot(n):
                    page.wait_for_timeout(500)
                    shots["%s-%s" % (label, n)] = page.screenshot(type="jpeg", quality=62 if label == "desktop" else 45)
                check(x.get("ready") == "1" and x.get("tiles") == 10 and x.get("line") == ["US2S10S"] and x.get("rec", 0) >= 6, "%s: ten tiles, US 10Y-2Y on the big chart, %s recessions" % (label, x.get("rec")))
                check(x.get("years", 0) >= 28 and x.get("carry", 0) >= 10 and x.get("shapes", 0) >= 25 and x.get("tests", 0) >= 6, "%s: years %s, carry %s, whole curves %s, record %s" % (label, x.get("years"), x.get("carry"), x.get("shapes"), x.get("tests")))
                check((x.get("wide") or 0) <= 0, "%s: nothing off the side (%s px)" % (label, x.get("wide")))
                shot("top")
                for s in ("hist", "all", "years", "carry", "shape", "rec", "method"):
                    page.evaluate("s => document.getElementById('s-' + s).scrollIntoView()", s)
                    shot(s)
                page.evaluate("async () => { const J = window.JHWorldCurves; J.setGroup('bund'); await J.show('BTPBUND'); }")
                page.wait_for_timeout(1200)
                box = page.evaluate("() => { const b = document.getElementById('wc-chart').getBoundingClientRect(); return [b.x, b.y, b.width, b.height]; }")
                page.mouse.move(box[0] + box[2] * 0.62, box[1] + box[3] * 0.5)
                shot("btp-bund")
                page.evaluate("async () => { await window.JHWorldCurves.show('CUSJP10'); }")
                page.wait_for_timeout(1200)
                y = page.evaluate(STATE_JS)
                check(y.get("fx") == 1, "%s: the carry line shows its currency on its own panel" % label)
                shot("us-japan")
                page.evaluate("async () => { const J = window.JHWorldCurves; await J.show('BTPBUND'); await J.add('OATBUND'); await J.add('BONOBUND'); J.setMode('yoy'); }")
                page.wait_for_timeout(1200)
                y = page.evaluate(STATE_JS)
                check(len(y.get("line", [])) == 3, "%s: three lines compared, change on a year" % label)
                shot("compare")
                page.evaluate("() => { const J = window.JHWorldCurves; J.setMode('level'); J.setGroup('all'); }")
                y = page.evaluate(STATE_JS)
                check(y.get("all", 0) == y.get("cards", -1) >= 150, "%s: a chart for every line: %s of %s" % (label, y.get("all"), y.get("cards")))
                page.evaluate("() => { window.JHWorldCurves.setForm('table'); document.getElementById('s-all').scrollIntoView(); }")
                shot("table")
                page.evaluate("() => { const J = window.JHWorldCurves; J.setGroup('carry'); J.setForm('charts'); document.getElementById('s-all').scrollIntoView(); }")
                shot("carry-charts")
                if label == "desktop":
                    t1 = time.time()
                    w = page.evaluate(WALK_JS)
                    r.log("every line opened in %d s" % (time.time() - t1))
                    check(w["drawn"] == w["of"] and w["yoy"] == w["of"], "every line opened on the big chart, level and change on a year: %s" % json.dumps(w))
                check(not errs, "%s: no script error %s" % (label, errs[:3]))
                ctx.close()
            for path, line in (("/world-curves.html#l=BTPBUND", "BTPBUND"), ("/world-curves.html#g=carry", "CUSJP10"), ("/world-curves.html#l=WINV", "WINV")):
                ctx, page, errs = open_page({"width": 1440, "height": 900}, path, "() => document.documentElement.getAttribute('data-wc-ready') === '1'", 1, 30)
                y = page.evaluate(STATE_JS)
                check(y.get("line") == [line], "%s opens on %s" % (path, y.get("line")))
                ctx.close()
            if icon:
                r.section("B. icon, GO, links")
                ctx, page, errs = open_page({"width": 1440, "height": 900}, "/index.html?n=%d" % time.time(), "() => !!window.JHToolCats && document.querySelectorAll('.jhnav-tile').length > 5", 1, 30)
                tiles = page.evaluate("() => [...document.querySelectorAll('.jhnav-tile')].map(x => (x.getAttribute('data-icon') || x.getAttribute('data-id') || '') + ' ' + x.textContent.trim().slice(0, 24))")
                check(any("Yield curves" in t for t in tiles[:4]), "side menu icons: %s" % tiles[:6])
                shots["icon"] = page.screenshot(type="jpeg", quality=60)
                ctx.close()
                go = text("%s/jh-chart-bbgo.js?n=%d" % (BASE, time.time()))
                check(all('id: "%s"' % i in go for i in ("WCRV", "BTPB", "EUCRV", "CRYCV", "WCINV")), "GO commands WCRV, BTPB, EUCRV, CRYCV, WCINV are live")
                for pg in ("yield-curve.html", "carry-trade.html", "global-markets.html", "bond-map.html"):
                    check("/world-curves.html" in text("%s/%s?n=%d" % (BASE, pg, time.time())), "%s links to the page" % pg)
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            r.lines += [b64[i:i + 3000] for i in range(0, len(b64), 3000)]
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), screenshots=len(shots))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

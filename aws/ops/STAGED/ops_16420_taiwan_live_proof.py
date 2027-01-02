#!/usr/bin/env python3
"""ops 16420 - Taiwan (and Iceland) proven live (Khalid Dec 28 03:06 UTC).
  A. world-curves.html, desktop and phone: the new lines draw, the table of maturities, the whole curve
  B. the main chart opens Taiwan's 2-year, and every watchlist spread that has Taiwan's or Iceland's 2-year in it builds
Changes nothing; prints no keys.  Pictures go in the report (SHOT blocks)."""
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
BASE = "https://justhodl.ai"
SPREADS = ["TVC:TW02Y-TVC:%s02Y" % c for c in ("AU", "HK", "IS", "KR", "NZ", "PH", "SG", "US")] + ["TVC:CN02Y-TVC:TW02Y"] + ["TVC:%s02Y-TVC:IS02Y" % c for c in ("CH", "CN", "JP")] + ["1-TVC:IS02Y"]
LOOK = """async (todo) => { const to = (p, ms) => Promise.race([Promise.resolve(p), new Promise(r => setTimeout(() => r('late'), ms))]), out = [];
  for (const x of todo) { try { const r = await to(window.JHChartExpr.evaluate(x), 25000), b = Array.isArray(r) ? r : r && (r.bars || r.data || r.d) || []; const z = b[b.length - 1] || {};
    out.push([x, r === 'late' ? r : b.length, JSON.stringify(b[0] || null).slice(0, 90), JSON.stringify(z).slice(0, 90)]); } catch (e) { out.push([x, 'error ' + String(e && e.message || e).slice(0, 120)]); } } return out; }"""


def main():
    from ops_report import report
    import door_browser as D
    spec = importlib.util.spec_from_file_location("a", next((ROOT / "aws/ops/STAGED").glob("ops_6846_*.py")))
    A = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(A)
    fails, shots = [], {}
    with report("ops_16420_taiwan_live_proof") as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:1500])
            if not ok:
                fails.append(t)
        with A.ensure_playwright(r.log)() as p:
            browser = A.launch(p, r.log)

            def go(vp, path, ready, tries=60):
                ctx = browser.new_context(viewport=vp)
                ctx.add_cookies([D.cookie()])
                ctx.route("**/*", D.as_the_app())
                page, errs = ctx.new_page(), []
                page.on("pageerror", lambda e: errs.append(str(e)[:180]))
                page.goto(BASE + path, wait_until="domcontentloaded", timeout=90000)
                for _ in range(tries):
                    try:
                        page.wait_for_timeout(1000)
                        if page.evaluate(ready):
                            break
                    except Exception:  # noqa: BLE001
                        pass
                return ctx, page, errs
            for label, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 390, "height": 844})):
                ctx, page, errs = go(vp, "/world-curves.html?n=%d" % time.time(), "() => document.documentElement.getAttribute('data-wc-ready') === '1'")
                x = page.evaluate("""async () => { const J = window.JHWorldCurves, S = J.state(), o = {status: document.querySelector('#wc-status').textContent, lines: S.doc.lines.length, rows: [...document.querySelectorAll('#wc-yields tr[data-y]')].map(t => t.innerText.replace(/\\s+/g, ' ')), shapes: [...document.querySelectorAll('[data-shape]')].map(t => t.getAttribute('data-shape')).filter(c => c === 'TW' || c === 'IS')};
                  o.drawn = []; for (const i of ['TW3M10Y', 'CUSTW10', 'NUSTW', 'IS2S10S', 'IS3M10Y']) { await J.show(i, true); const q = document.querySelector('#wc-chart path[data-line]'); o.drawn.push([i, q && q.getAttribute('data-line') === i ? q.getAttribute('d').length : 0]); }
                  o.wide = document.documentElement.scrollWidth - document.documentElement.clientWidth; return o; }""")
                r.log("%s: %s" % (label, json.dumps(x, ensure_ascii=False)[:3500]))
                check(x["lines"] >= 164 and all(d[1] > 100 for d in x["drawn"]), "%s: the five new lines draw %s" % (label, x["drawn"]))
                check(len(x["rows"]) == 11 and sorted(x["shapes"]) == ["IS", "TW"] and x["wide"] <= 0, "%s: %d maturities in the table, whole curves %s, %s px off the side" % (label, len(x["rows"]), x["shapes"], x["wide"]))
                page.evaluate("async () => { const J = window.JHWorldCurves; await J.show('TW3M10Y', true); document.getElementById('s-hist').scrollIntoView(); }")
                page.wait_for_timeout(900)
                shots[label + "-line"] = page.screenshot(type="jpeg", quality=60)
                page.evaluate("() => document.getElementById('wc-yields').scrollIntoView({block: 'center'})")
                page.wait_for_timeout(700)
                shots[label + "-table"] = page.screenshot(type="jpeg", quality=60)
                check(not errs, "%s: no script error %s" % (label, errs[:3]))
                ctx.close()
            for path in ("/chart.html?s=lib:worldcurves/TW02Y", "/chart.html?s=TVC:TW02Y"):
                ctx, page, errs = go({"width": 1440, "height": 900}, "%s&n=%d" % (path, time.time()), "() => /Taiwan/.test(document.body.innerText)")
                page.wait_for_timeout(5000)
                body = page.evaluate("() => document.body.innerText")
                bad = [w for w in ("history unavailable", "no other series is substituted", "No data for") if w.lower() in body.lower()]
                check("Taiwan" in body and not bad, "main chart opens %s %s" % (path, bad))
                shots["chart" + str(len(shots))] = page.screenshot(type="jpeg", quality=60)
                if "TVC" in path:
                    for _ in range(40):
                        if page.evaluate("() => !!(window.JHChartExpr && window.JHTvWatchlist && window.JHTvWatchlist.econMap)"):
                            break
                        page.wait_for_timeout(1000)
                    page.evaluate("() => { window.JHTvWatchlist.econMap(); }")
                    page.wait_for_timeout(5000)
                    q = page.evaluate(LOOK, SPREADS)
                    for z in q:
                        r.log("spread %s" % json.dumps(z))
                    n = [z for z in q if isinstance(z[1], int) and z[1] > 0]
                    check(len([z for z in n if "TW02Y" in z[0]]) >= 7, "%d of %d spreads build" % (len(n), len(q)))
                ctx.close()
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

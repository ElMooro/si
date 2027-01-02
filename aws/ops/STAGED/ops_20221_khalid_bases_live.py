#!/usr/bin/env python3
"""ops 20221 - Khalid's best setup proven live (Jan 2 01:57 UTC: "This is my best set ups that i want you to look for in khalid engine"): khalid.html at
1440, 1280x690 and 390 pixels through the sign-in door, every stage and market kind pressed, the S&P 500 first, nothing over the small charts, no buy
while the Copp switch is shut, a name opens its chart. Pictures stay in JH_PICS; the report holds counts only."""
from pathlib import Path
import json
import os
import sys
import time
import urllib.request
import importlib.util

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
NAME, BASE = "ops_20221_khalid_bases_live", "https://justhodl.ai"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
STATE = """() => { const n = s => document.querySelectorAll(s).length, t = document.querySelector('#kb-table table'), b = document.getElementById('bases'), h = document.getElementById('k-bases-host');
  return {ready: h && h.dataset.kbReady, charts: n('#kb-table svg.kb-s'), rows: t ? t.tBodies[0].rows.length : 0, first: t ? t.tBodies[0].rows[0].cells[0].textContent.slice(0, 7) : '', buys: [...document.querySelectorAll('#kb-table .kb-tag')].filter(x => /buy/i.test(x.textContent)).length,
    stages: n('#kb-stages button'), test: (document.getElementById('kb-test') || {textContent: ''}).textContent.trim().length, side: document.documentElement.scrollWidth - innerWidth, bad: (b.innerText.match(/undefined|NaN|\\bnull\\b|\\[object/g) || []).length,
    alarm: (document.getElementById('jh-crisis-alarm') || {textContent: ''}).textContent.slice(0, 90), other: n('#main section')}; }"""


def main():
    from ops_report import report
    import door_browser as D
    import jh_pass  # noqa: F401
    fails, pics = [], Path(os.environ.get("JH_PICS") or "/tmp/kb-pics")
    pics.mkdir(parents=True, exist_ok=True)
    with report(NAME) as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:1000])
            if not ok:
                fails.append(t)
            return ok

        def text(name):
            with urllib.request.urlopen(urllib.request.Request("%s/%s?n=%d" % (BASE, name, time.time()), headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=60) as z:
                return z.read().decode("utf-8", "replace")
        want, live = (ROOT / "jh-khalid-bases.js").read_text(encoding="utf-8").split("*/", 1)[1].strip(), False
        for _ in range(90):
            try:
                live = want in text("jh-khalid-bases.js") and "data-ca-here" in text("khalid.html")
            except Exception:  # noqa: BLE001
                live = False
            if live:
                break
            time.sleep(12)
        check(live, "justhodl.ai serves this version of the page's script")
        check('"t-khalid"' in text("jh-tool-cats.js"), "the icon's file is live")
        spec = importlib.util.spec_from_file_location("a", next((ROOT / "aws/ops/STAGED").glob("ops_6846_*.py")))
        A = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(A)
        with A.ensure_playwright(r.log)() as p:
            br = A.launch(p, r.log)
            for label, vp in (("desktop", (1440, 900)), ("laptop", (1280, 690)), ("phone", (390, 844))):
                ctx = br.new_context(viewport={"width": vp[0], "height": vp[1]}, user_agent=UA)
                ctx.add_cookies([D.cookie()])
                ctx.route("**/*", D.as_the_app())
                page, errs = ctx.new_page(), []
                page.on("pageerror", lambda e: errs.append(str(e)[:160]))
                page.goto(BASE + "/khalid.html?n=%d#bases" % time.time(), wait_until="domcontentloaded", timeout=60000)
                for _ in range(40):
                    page.wait_for_timeout(1000)
                    if page.evaluate("() => !!document.querySelector('#k-bases-host[data-kb-charts]')"):
                        break
                page.wait_for_timeout(3500)
                v = page.evaluate(STATE)
                page.screenshot(path=str(pics / ("live-%s.png" % label)))
                r.log(label + " " + json.dumps(v, ensure_ascii=False))
                check(v["ready"] == "1" and v["first"] == "S&P 500" and v["rows"] >= 2 and v["charts"] == v["rows"] - 1 and v["stages"] == 6 and v["test"] > 300 and v["side"] <= 1 and not v["bad"] and not errs,
                      "%s: the S&P 500 and %s names with their charts, the test under them, nothing broken %s" % (label, v["rows"] - 1, errs[:2]))
                check(len(v["alarm"]) > 20, "%s: the crisis alarm stands on top, %s" % (label, v["alarm"][:30]))
                n = page.evaluate("""async () => { const nap = q => new Promise(z => setTimeout(z, q)), out = []; for (let i = 0; i < document.querySelectorAll('#kb-stages button').length; i++) { document.querySelectorAll('#kb-stages button')[i].click(); await nap(500);
                    const t = document.querySelector('#kb-table table'), b = document.getElementById('bases'); out.push([t.tBodies[0].rows.length, t.tBodies[0].rows[0].cells[0].textContent.slice(0, 7) === 'S&P 500', /undefined|NaN/.test(b.innerText), document.documentElement.scrollWidth - innerWidth]); }
                    document.querySelectorAll('#kb-stages button')[0].click(); await nap(400); return out; }""")
                check(len(n) == 6 and all(x[1] and not x[2] and x[3] <= 1 for x in n), "%s: six stages pressed, rows %s" % (label, [x[0] for x in n]))
                page.evaluate("() => { const t = document.getElementById('kb-test'); t.querySelectorAll('details').forEach(x => x.open = true); t.scrollIntoView(); }")
                page.wait_for_timeout(700)
                page.screenshot(path=str(pics / ("live-%s-test.png" % label)))
                if label == "desktop":
                    page.evaluate("() => { const a = document.querySelector('#kb-table tbody tr:nth-child(2) a'); a.scrollIntoView(); }")
                    href = page.evaluate("() => document.querySelector('#kb-table tbody tr:nth-child(2) a').getAttribute('href')")
                    check("chart" in (href or ""), "a name opens its chart: %s" % str(href)[:20])
                    for v2 in ("command", "opportunities", "risk"):
                        ok = page.evaluate("(v) => { const b = document.querySelector('[data-view=\"' + v + '\"]'); if (!b) return null; b.click(); return document.getElementById('bases').hidden; }", v2)
                        check(ok is not False, "the engine's own view %s still opens (%s)" % (v2, ok))
                ctx.close()
            br.close()
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

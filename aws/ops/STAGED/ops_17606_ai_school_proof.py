#!/usr/bin/env python3
"""ops 17606 - the new sections of My AI model proven live on justhodl.ai (Khalid Dec 27 17:47 and 17:51 UTC): desktop and phone width, every
button pressed, the links under the icon. Prints no keys, no licensed rows and no note text. Pictures go in the report."""
from pathlib import Path
import base64
import importlib.util
import json
import signal
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
NAME, BASE = "ops_17606_ai_school_proof", "https://justhodl.ai"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
PARTS = ("s-next", "s-grades", "s-misses", "s-reward", "s-ways", "s-claims", "s-health")
STATE = """ps => { const n = s => document.querySelectorAll(s).length;
  return {ready: document.documentElement.getAttribute('data-sc-ready'), diary: document.documentElement.getAttribute('data-ap-ready'), calls: n('#sc-n .sc-c'), reward: n('#sc-r .sc-rr'), first: (document.querySelectorAll('#sc-r .sc-rr span')[1] || {}).innerText, ways: n('#sc-w .sc-m'), claims: n('#sc-c .ap-r'), health: n('#sc-h .ap-r'),
    say: ps.map(i => [i, document.querySelector('#' + i + ' .ap-say').innerText, document.querySelector('#' + i + ' .ap-why').innerText]), bad: (document.getElementById('ap-mk').innerText.match(/undefined|NaN|\\[object/g) || []).length, wide: document.documentElement.scrollWidth - innerWidth}; }"""
PRESS = """async () => { const o = [], w = t => new Promise(z => setTimeout(z, t || 60)), q = s => [...document.querySelectorAll(s)], bad = () => (document.getElementById('ap-mk').innerText.match(/undefined|NaN|\\[object/g) || []).length;
  for (const h of ['week', 'month', 'day']) { document.querySelector('#sc-n-c [data-k="' + h + '"]').click(); await w(); o.push([h, q('#sc-n .sc-c').length]); }
  document.querySelector('#sc-n [data-id="vix_day"]').click(); for (let i = 0; i < 40 && !q('#sc-line path').length; i++) await w(250); o.push(['history', q('#sc-line path').length]);
  for (const c of q('#sc-r-c [data-k]').map(x => x.dataset.k)) { document.querySelector('#sc-r-c [data-k="' + c + '"]').click(); await w(); o.push([c, q('#sc-r .sc-rr').length, q('#sc-r .sc-rr span')[1].innerText]); } document.querySelector('#sc-r-c [data-k=all]').click();
  for (const c of q('#sc-w-c [data-k]').map(x => x.dataset.k)) { document.querySelector('#sc-w-c [data-k="' + c + '"]').click(); await w(); o.push([c, q('#sc-w .sc-m').length]); } document.querySelector('#sc-w-c [data-k=all]').click();
  for (const c of ['today', 'failed', 'open', 'held']) { document.querySelector('#sc-c-c [data-k="' + c + '"]').click(); await w(); o.push([c, q('#sc-c .ap-r').length]); }
  o.push(['bad', bad()]); return o; }"""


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
    with report(NAME) as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:1500])
            if not ok:
                fails.append(t)
            return ok

        def got(name):
            try:
                q = urllib.request.Request("%s/%s?n=%d" % (BASE, name, time.time()), headers={"User-Agent": UA, "Cache-Control": "no-cache"})
                with urllib.request.urlopen(q, timeout=60) as x:
                    return x.read().decode("utf-8", "replace")
            except Exception as ex:  # noqa: BLE001
                r.log("%s: %s" % (name, repr(ex)[:200]))
                return ""
        want = (ROOT / "jh-ai-school.js").read_text(encoding="utf-8").split(" - ", 1)[0].strip("/* ")
        for _ in range(24):
            if want in got("jh-ai-school.js") and "s-next" in got("jh-tool-cats.js") and "sc-n-say" in got("ai-progress.html"):
                break
            time.sleep(12)
        check(want in got("jh-ai-school.js"), "justhodl.ai serves the page's newest script")
        A = load("ops_6846")

        def late(_s, _f):
            raise TimeoutError("eight minutes are over")
        signal.signal(signal.SIGALRM, late)
        signal.alarm(480)
        try:
            with A.ensure_playwright(r.log)() as p:
                browser = A.launch(p, r.log)
                for label, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 390, "height": 844})):
                    ctx = browser.new_context(viewport=vp, user_agent=UA, device_scale_factor=2 if label == "phone" else 1)
                    ctx.add_cookies([D.cookie()])
                    ctx.route("**/*", D.as_the_app())
                    page, errs = ctx.new_page(), []
                    page.on("pageerror", lambda e: errs.append(str(e)[:180]))
                    page.on("console", lambda m: errs.append(m.text[:180]) if m.type == "error" and m.text.startswith("school") else None)
                    page.goto("%s/ai-progress.html?n=%d" % (BASE, time.time()), wait_until="domcontentloaded", timeout=90000)
                    for _ in range(45):
                        try:
                            page.wait_for_timeout(1000)
                            if page.evaluate("() => document.documentElement.getAttribute('data-sc-ready') === '1' && document.documentElement.getAttribute('data-ap-ready') === '1'"):
                                break
                        except Exception:  # noqa: BLE001
                            pass
                    x = page.evaluate(STATE, list(PARTS))
                    r.log("%s: %s" % (label, json.dumps(x)[:9000]))
                    check(x["ready"] == "1" and x["diary"] == "1" and not x["bad"], "%s: ready, no broken words" % label)
                    check(x["calls"] >= 12 and x["reward"] >= 30 and x["ways"] >= 18 and x["claims"] >= 1 and x["health"] >= 2, "%s: every new section drawn" % label)
                    check(x["first"] == "S&P 500", "%s: the S&P 500 is first in risk to reward (%s)" % (label, x["first"]))
                    k = page.evaluate(PRESS)
                    r.log("%s pressed: %s" % (label, json.dumps(k)))
                    check(["history", 2] in k and k[-1][1] == 0, "%s: every button pressed, the past drawn" % label)
                    check(page.evaluate("() => document.documentElement.scrollWidth - innerWidth") <= 0, "%s: nothing off the side" % label)
                    for i in PARTS:
                        page.evaluate("s => { document.getElementById(s).scrollIntoView(); scrollBy(0, -66); }", i)
                        page.wait_for_timeout(400)
                        shots["%s-%s" % (label, i)] = page.screenshot(type="jpeg", quality=62 if label == "desktop" else 45)
                    page.evaluate("() => { scrollTo(0, 0); document.querySelector('.jhnav-handle').click(); }")
                    page.wait_for_timeout(1500)
                    i = page.evaluate("""async () => { const b = [...document.querySelectorAll('.jhnav-tile')].find(x => x.dataset.icon === 't-model'); if (!b) return []; b.click(); await new Promise(z => setTimeout(z, 400)); return [...document.querySelectorAll('.jhnav-tpanel a')].map(a => a.getAttribute('href')); }""")
                    check("/ai-progress.html#s-next" in i and "/ai-progress.html#s-claims" in i, "%s: the icon's links reach the new sections" % label)
                    check(not errs, "%s: no script error %s" % (label, errs[:3]))
                    ctx.close()
                browser.close()
        except Exception as ex:  # noqa: BLE001
            check(False, "browser: %s" % repr(ex)[:400])
        signal.alarm(0)
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            r.lines += [b64[i:i + 3000] for i in range(0, len(b64), 3000)]
            r.lines.append("SHOT-END -->")
        if fails:
            raise SystemExit(1)


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""ops 17603 - My AI model (ai-progress.html) and its icon under GO proven live (Khalid Dec 27 04:05 UTC): desktop and phone width,
every day opened, the icon pressed in the side drawer. Prints no keys and no licensed rows. Pictures go in the report."""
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
NAME, BASE = "ops_17603_my_ai_model_proof", "https://justhodl.ai"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()
STATE = """() => { const n = s => document.querySelectorAll(s).length, t = i => ((document.getElementById(i) || {}).innerText || '').slice(0, 1500);
  return {ready: document.documentElement.getAttribute('data-ap-ready'), days: n('#ap-days .ap-d'), tiles: n('#ap-tiles .ap-t'), rows: n('#ap-models tbody tr'), cards: ['ap-new', 'ap-test', 'ap-kept', 'ap-out'].map(i => n('#' + i + ' .ap-r')), dots: n('#ap-line circle'),
    text: ['ap-status', 'ap-days', 'ap-say', 'ap-why', 'ap-new', 'ap-test', 'ap-kept', 'ap-out', 'ap-tot-sub', 'ap-tiles', 'ap-b-say', 'ap-b-why', 'ap-b-note', 'ap-models', 'ap-ideas'].map(i => [i, t(i)]),
    bad: (document.querySelector('.wrap').innerText.match(/undefined|NaN|\\[object|null/g) || []).length, wide: document.documentElement.scrollWidth - innerWidth}; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def main():
    from ops_report import report
    import boto3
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
        want = (ROOT / "jh-ai-progress.js").read_text(encoding="utf-8").split("\n", 1)[0].split(" - ")[0]
        for _ in range(24):
            if want in got("jh-ai-progress.js") and "t-model" in got("jh-tool-cats.js") and "ap-days" in got("ai-progress.html"):
                break
            time.sleep(12)
        check(want in got("jh-ai-progress.js"), "justhodl.ai serves the page's script")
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
                    page.goto("%s/ai-progress.html?n=%d" % (BASE, time.time()), wait_until="domcontentloaded", timeout=90000)
                    for _ in range(45):
                        try:
                            page.wait_for_timeout(1000)
                            if page.evaluate("() => { return document.documentElement.getAttribute('data-ap-ready') === '1'; }"):
                                break
                        except Exception:  # noqa: BLE001
                            pass
                    page.wait_for_timeout(1500)
                    x = page.evaluate(STATE)
                    r.log("%s: %s" % (label, json.dumps(x)[:12000]))
                    check(x["ready"] == "1" and not x["bad"], "%s: ready, no broken words" % label)
                    check(x["days"] >= 3 and x["tiles"] == 8 and x["rows"] >= 14 and min(x["cards"]) >= 1 and x["dots"] >= 2, "%s: every section drawn" % label)
                    check(x["wide"] <= 0, "%s: nothing off the side (%s px)" % (label, x["wide"]))

                    def shot(n):
                        page.wait_for_timeout(400)
                        shots["%s-%s" % (label, n)] = page.screenshot(type="jpeg", quality=62 if label == "desktop" else 45)
                    for s in ("s-day", "ap-new", "s-total", "s-better", "s-models", "s-ideas", "s-how"):
                        page.evaluate("s => { document.getElementById(s).scrollIntoView(); scrollBy(0, -70); }", s)
                        shot(s)
                    k = page.evaluate("""async () => { const o = [], w = () => new Promise(z => setTimeout(z, 60));
                      for (const d of [...document.querySelectorAll('#ap-days .ap-d')].map(x => x.dataset.day)) { document.querySelector('[data-day="' + d + '"]').click(); await w(); o.push([d, document.getElementById('ap-say').innerText, document.getElementById('ap-why').innerText]); }
                      for (const c of ['assets', 'stocks', 'funds', 'odds']) { document.querySelector('#ap-b-c [data-k="' + c + '"]').click(); await w(); o.push([c, document.querySelectorAll('#ap-line circle').length]); } return o; }""")
                    r.log("%s pressed: %s" % (label, json.dumps(k)))
                    y = page.evaluate(STATE)
                    check(not y["bad"] and y["wide"] <= 0, "%s: every day and chart opened, nothing broken" % label)
                    page.evaluate("() => { scrollTo(0, 0); document.querySelector('.jhnav-handle').click(); }")
                    page.wait_for_timeout(1500)
                    i = page.evaluate("""async () => { const t = [...document.querySelectorAll('.jhnav-tile')], b = t.find(x => x.dataset.icon === 't-model'); if (!b) return {order: t.map(x => x.dataset.icon)}; b.click(); await new Promise(z => setTimeout(z, 400));
                      document.querySelector('.jhnav-tpanel').scrollIntoView({block: 'nearest'}); return {order: t.map(x => x.dataset.icon).slice(0, 12), head: document.querySelector('.jhnav-tph').innerText, links: [...document.querySelectorAll('.jhnav-tpanel a')].map(a => a.getAttribute('href'))}; }""")
                    r.log("%s icon: %s" % (label, json.dumps(i)))
                    check(i.get("links") and "/ai-progress.html" in i["links"] and i["order"].index("t-model") < 11 and i["order"][0] == "go", "%s: the icon under GO opens the diary" % label)
                    shot("icon")
                    check(not errs, "%s: no script error %s" % (label, errs[:3]))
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
        r.kv(problems=len(fails), screenshots=len(shots))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()

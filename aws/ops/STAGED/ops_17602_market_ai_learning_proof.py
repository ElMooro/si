#!/usr/bin/env python3
"""ops 17602 - Market AI 1.1 proven live on ai.html (Khalid Dec 24 17:56 and 18:59 UTC: his notes, the web, its own mistakes): desktop and phone width, every section drawn, every
button pressed, today's prediction file present in both ledgers. Prints no keys and no licensed rows. Pictures go in the report."""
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
NAME, BASE = "ops_17602_market_ai_learning_proof", "https://justhodl.ai"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()
STATE = """() => { const q = s => document.querySelector(s), n = s => document.querySelectorAll(s).length, t = s => ((q(s) || {}).innerText || '').slice(0, 900);
  return {ready: q('#mai') && q('#mai').getAttribute('data-mai-ready'), hist: q('#mai') && q('#mai').getAttribute('data-mai-history'), state: t('#mai-state'), say: t('#mai-say'), preds: n('.mai-p'), chips: n('.mai-st'), assets: n('#mai-assets [data-a]'),
    first: t('#mai-assets [data-a]'), up: n('#mai-up .mai-nm'), down: n('#mai-down .mai-nm'), up1: t('#mai-up'), years: n('#mai-years rect'), back: n('#mai-back path'), rec: n('#mai-rec tbody tr'), learn: n('#mai-learn tbody tr'), web: n('#mai-web li'), miss: n('#mai-miss .mai-nm'), hit: n('#mai-hit .mai-nm'), ways: n('#mai-ways tbody tr'), like: n('#mai-like .mai-as'), held: n('#mai-held .mai-nm'), cant: n('#mai-cant li'),
    notes: ['#mai-as-note', '#mai-nm-note', '#mai-yr-note', '#mai-back-note', '#mai-rec-note', '#mai-live', '#mai-lr-note', '#mai-reads', '#mai-web-note', '#mai-wr-sub', '#mai-wr-note', '#mai-wr-why', '#mai-ways', '#mai-ways-note', '#mai-nt-sub', '#mai-nt-note', '#mai-held', '#mai-like'].map(t), bad: (q('#mai').innerText.match(/undefined|NaN|\\[object|null/g) || []).length,
    top: [...q('#main').children].slice(0, 5).map(x => x.id || x.tagName), wide: document.documentElement.scrollWidth - innerWidth}; }"""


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
        want = (ROOT / "jh-market-ai.js").read_text(encoding="utf-8").split("\n", 1)[0].split(" - ")[0]
        for _ in range(24):
            if want in got("jh-market-ai.js") and "older-ai" in got("ai.html"):
                break
            time.sleep(12)
        check(want in got("jh-market-ai.js"), "justhodl.ai serves the page's script")
        s3 = boto3.client("s3", region_name="us-east-1")
        size = {}
        for b, pre in (("justhodl-dashboard-live", "data/market-ai"), ("justhodl-ai-857687956942", "market-ai/")):
            for pg in s3.get_paginator("list_objects_v2").paginate(Bucket=b, Prefix=pre):
                for o in pg.get("Contents") or []:
                    size[o["Key"]] = o["Size"]
        r.log("files %d, %.1f MB: %s" % (len(size), sum(size.values()) / 1e6, {k: v for k, v in list(size.items())[:40]}))
        check(any(k.startswith("data/market-ai/calls/") for k in size) and any(k.startswith("market-ai/calls/") for k in size), "the day's predictions are in both ledgers")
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
                    page.goto("%s/ai.html?n=%d" % (BASE, time.time()), wait_until="domcontentloaded", timeout=90000)
                    for _ in range(45):
                        try:
                            page.wait_for_timeout(1000)
                            if page.evaluate("() => { const m = document.getElementById('mai'); return m && m.getAttribute('data-mai-history'); }"):
                                break
                        except Exception:  # noqa: BLE001
                            pass
                    page.wait_for_timeout(1500)
                    x = page.evaluate(STATE)
                    r.log("%s: %s" % (label, json.dumps(x)[:12000]))
                    check(x["ready"] not in (None, "error") and x["hist"] == "1" and not x["bad"], "%s: ready, no broken words" % label)
                    check(x["preds"] >= 12 and x["assets"] >= 33 and x["up"] == 25 and x["down"] == 25 and x["years"] > 20 and x["back"] == 2 and x["rec"] >= 12 and x["learn"] >= 15 and x["web"] >= 6 and x["miss"] >= 5 and x["hit"] >= 5 and x["ways"] >= 4 and x["like"] >= 3, "%s: every section drawn" % label)
                    check("S&P 500" in x["first"], "%s: S&P 500 first" % label)
                    check(x["wide"] <= 0, "%s: nothing off the side (%s px)" % (label, x["wide"]))

                    def shot(n):
                        page.wait_for_timeout(400)
                        shots["%s-%s" % (label, n)] = page.screenshot(type="jpeg", quality=62 if label == "desktop" else 45)
                    for s in ("mai", "mai-macro", "mai-hz", "mai-assets", "mai-grp", "mai-years", "mai-wr-note", "mai-ways", "mai-nt-note", "mai-back", "mai-rec", "mai-learn", "mai-cant", "older-ai"):
                        page.evaluate("s => { document.getElementById(s).scrollIntoView(); scrollBy(0, -90); }", s)
                        shot(s)
                    k = page.evaluate("""async () => { let n = 0; const w = () => new Promise(z => setTimeout(z, 40));
                      for (const id of ['mai-hz', 'mai-grp', 'mai-wk']) for (let i = 0; i < document.querySelectorAll('#' + id + ' button').length; i++) { document.querySelectorAll('#' + id + ' button')[i].click(); n++; await w(); }
                      const s = document.getElementById('mai-pick'); for (const o of [...s.options]) { s.value = o.value; s.dispatchEvent(new Event('change')); n++; await w(); if (document.querySelectorAll('#mai-back path').length !== 2) n -= 100; }
                      for (const d of document.querySelectorAll('.mai-p')) { d.open = true; n++; } return n; }""")
                    y = page.evaluate(STATE)
                    check(k > 25 and not y["bad"] and y["wide"] <= 0, "%s: %d controls used, nothing broken" % (label, k))
                    page.evaluate("() => { document.getElementById('mai-macro').scrollIntoView(); scrollBy(0, -90); }")
                    shot("open")
                    page.evaluate("() => { document.getElementById('mai-grp').scrollIntoView(); scrollBy(0, -90); }")
                    shot("funds")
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

#!/usr/bin/env python3
"""ops 17303 - the Treasury auctions page proven live (Khalid Dec 24 14:21 UTC): desktop and phone width with every chart drawn, every
button pressed, the icon under GO, the commands, the old input page and the folded address. Prints no keys. Pictures go in the
report (SHOT blocks)."""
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
NAME, BASE = "ops_17303_auction_lab_proof", "https://justhodl.ai"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()
SVGS = ["path", "dots", "quad", "line", "after", "alarm", "term", "term-yoy", "grid", "who", "size", "size-yoy", "back"]
STATE_JS = """() => { try { const q = s => document.querySelector(s), n = s => document.querySelectorAll(s).length, t = s => ((q(s) || {}).textContent || '').slice(0, 400);
  return {ready: document.documentElement.getAttribute('data-al-ready'), err: String(window.__alErr || ''), status: t('#al-status'), now: t('#al-now'), svg: %s.map(k => [k, n('#al-' + k + ' *')]), cards: n('.al-card'), board: n('#al-board tr.pick'), events: n('#al-events tbody tr'), next: n('#al-next tbody tr'), says: t('#al-says'), who: t('#al-who-note'), size: t('#al-size-sub'), back: t('#al-back-note'),
    bad: (document.querySelector('.wrap').innerText.match(/undefined|NaN|\\[object/g) || []).length, wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}; } catch (e) { return {err: String(e).slice(0, 200)}; } }""" % json.dumps(SVGS)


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
    with report(NAME) as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:1500])
            if not ok:
                fails.append(t)
            return ok
        def got(name):
            """what the site hands out for one file beside the repository's copy"""
            try:
                q = urllib.request.Request("%s/%s?n=%d" % (BASE, name, time.time()), headers={"User-Agent": UA, "Cache-Control": "no-cache"})
                with urllib.request.urlopen(q, timeout=60) as x:
                    t, h = x.read().decode("utf-8", "replace"), {k.lower(): v for k, v in x.headers.items()}
                mine = (ROOT / name).read_text(encoding="utf-8")
                r.log("%s: site %d letters, repository %d, same %s, icon %s, %s" % (name, len(t), len(mine), t == mine, "t-auct" in t, {k: h.get(k) for k in ("cf-cache-status", "age", "last-modified", "cache-control", "x-cache")}))
                return t
            except Exception as ex:  # noqa: BLE001
                r.log("%s: %s" % (name, repr(ex)[:200]))
                return ""
        for _ in range(20):
            if "data-al-ready" in got("jh-auction-lab.js") and "t-auct" in got("jh-tool-cats.js") and "fed-buying" in got("auctions.html"):
                break
            time.sleep(15)
        check("data-al-ready" in got("jh-auction-lab.js"), "justhodl.ai serves the page's script")
        icon = check("t-auct" in got("jh-tool-cats.js"), "justhodl.ai serves the new icon")
        A = load("ops_6846")
        def late(_s, _f):
            raise TimeoutError("ten minutes are over")
        signal.signal(signal.SIGALRM, late)
        signal.alarm(600)
        try:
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
                R = "() => document.documentElement.getAttribute('data-al-ready') === '1'"
                for label, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 390, "height": 844})):
                    ctx, page, errs = open_page(vp, "/auctions.html?n=%d" % time.time(), R, 2 if label == "phone" else 1)
                    page.wait_for_timeout(1500)
                    x = page.evaluate(STATE_JS)
                    r.log("%s at %d s: %s" % (label, time.time() - T0, json.dumps(x)[:3600]))

                    def shot(n):
                        page.wait_for_timeout(500)
                        shots["%s-%s" % (label, n)] = page.screenshot(type="jpeg", quality=62 if label == "desktop" else 45)
                    check(x.get("ready") == "1" and not x.get("err") and not x.get("bad"), "%s: page ready, no broken words" % label)
                    check(all(k[1] > 5 for k in x.get("svg") or [["none", 0]]), "%s: every chart drawn %s" % (label, x.get("svg")))
                    check((x.get("wide") or 0) <= 0, "%s: nothing off the side (%s px)" % (label, x.get("wide")))
                    for s in ("day", "now", "crisis", "map", "line", "test", "term", "grid", "who", "size", "next", "back", "method"):
                        page.evaluate("s => document.getElementById('s-' + s).scrollIntoView()", s)
                        shot(s)
                    k = page.evaluate("async () => { let n = 0; for (const id of ['al-days', 'al-pm', 'al-dw', 'al-lv', 'al-lr', 'al-tt', 'al-tm', 'al-tr', 'al-gm', 'al-wg', 'al-sg']) for (let i = 0; i < document.querySelectorAll('#' + id + ' button').length; i++) { document.querySelectorAll('#' + id + ' button')[i].click(); n++; await new Promise(z => setTimeout(z, 60)); } return n; }")
                    y = page.evaluate(STATE_JS)
                    check(k > 50 and not y.get("bad") and all(q[1] > 5 for q in y["svg"]), "%s: %d buttons pressed, charts still drawn" % (label, k))
                    check(not errs, "%s: no script error %s" % (label, errs[:3]))
                    ctx.close()
                ctx, page, errs = open_page({"width": 1440, "height": 900}, "/auction-inputs.html?n=%d" % time.time(), "() => document.body && document.body.innerText.length > 4000", 1, 30)
                page.wait_for_timeout(3000)
                t = page.evaluate("() => document.body.innerText.slice(0, 700)")
                check("every input" in t.lower() and not errs, "input page: %s %s" % (t[:200].replace(chr(10), " "), errs[:2]))
                shots["inputs"] = page.screenshot(type="jpeg", quality=50)
                ctx.close()
                ctx, page, errs = open_page({"width": 1440, "height": 900}, "/treasury-auctions.html?n=%d" % time.time(), "() => document.documentElement.getAttribute('data-al-ready') === '1'", 1, 30)
                page.wait_for_timeout(3000)
                r.log("old address leads to %s, part shown: %s" % (page.evaluate("() => location.pathname + location.search"), page.evaluate("() => /What the Treasury pays/.test(document.body.innerText)")))
                shots["folded"] = page.screenshot(type="jpeg", quality=50)
                ctx.close()
                if icon:
                    ctx, page, errs = open_page({"width": 1440, "height": 900}, "/carry-trade.html?n=%d" % time.time(), "() => !!window.JHToolCats && document.querySelectorAll('.jhnav-tile').length > 5", 1, 30)
                    tiles = page.evaluate("() => [...document.querySelectorAll('.jhnav-tile')].map(x => x.textContent.trim().slice(0, 28))")
                    check(any("Treasury auctions" in t for t in tiles[:8]), "side menu icons: %s" % tiles[:9])
                    page.evaluate("() => { const b = document.querySelector('.jhnav-handle'); if (b) b.click(); }")
                    page.wait_for_timeout(1500)
                    shots["icon"] = page.screenshot(type="jpeg", quality=60)
                    ctx.close()
                    go = text("%s/jh-chart-bbgo.js?n=%d" % (BASE, time.time()))
                    check(all('id: "%s"' % i in go for i in ("AUCT", "AUCX", "AUCN", "AUCI")), "GO commands AUCT, AUCX, AUCN, AUCI are live")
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

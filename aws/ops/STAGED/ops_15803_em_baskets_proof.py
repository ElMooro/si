#!/usr/bin/env python3
"""ops 15803 - emerging and frontier market baskets proven live (Khalid Dec 23 03:47 UTC).

  A. justhodl.ai/em-baskets.html at desktop and phone width: the four baskets, the S&P 500 on top, history and change on a year,
     map, members, tests; no script error, nothing off the side.  Pictures go in the report (SHOT blocks).
  B. search finds the four baskets; the main chart opens each by its library id; GO opens the page; the links on the desks are there
Changes nothing; prints no keys."""
from pathlib import Path
import base64
import importlib.util
import json
import re
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME, BASE = "ops_15803_em_baskets_proof", "https://justhodl.ai"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()
STATE_JS = """() => { try { const q = s => document.querySelector(s), a = s => [...document.querySelectorAll(s)], n = s => a(s).length, t = s => ((q(s) || {}).textContent || '').slice(0, 400);
  return {ready: document.documentElement.getAttribute('data-em-ready'), status: t('#em-status'), read: t('#em-read'), tiles: a('.em-tile').map(x => x.getAttribute('data-s') + ' ' + x.querySelector('b').textContent),
    top: (q('#em-board tr[data-s]') || {getAttribute: () => ''}).getAttribute('data-s'), board: n('#em-board tr[data-s]'), lines: n('#em-chart path[data-line]'), note: t('#em-chart-note'), map: n('#em-map .jwm-land.has'),
    members: n('#em-members tr[data-iso]'), sub: t('#em-mem-sub'), tests: n('#em-tests tbody tr'), checks: n('#em-method tbody tr'), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}; } catch (e) { return {err: String(e).slice(0, 200)}; } }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def text(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=60) as r:
        return r.read().decode("utf-8", "replace")


def main():
    from ops_report import report
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:1500])
            if not ok:
                fails.append(t)
            return ok
        want, served = (ROOT / "jh-em-baskets.js").read_text().split("\n")[0][:30], False
        while time.time() - T0 < 1500:
            try:
                if want in text("%s/jh-em-baskets.js?n=%d" % (BASE, time.time())) and "em-tiles" in text("%s/em-baskets.html?n=%d" % (BASE, time.time())):
                    served = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(15)
        if not check(served, "justhodl.ai serves the page"):
            sys.exit(1)
        for pg in ("dollar-indexes.html", "global-markets.html", "world-indices.html", "carry-trade.html", "bond-map.html"):
            check("/em-baskets.html" in text("%s/%s?n=%d" % (BASE, pg, time.time())), "%s links to the baskets" % pg)
        A = load("ops_6846")
        with A.ensure_playwright(r.log)() as p:
            browser = A.launch(p, r.log)

            def open_page(vp, path, ready, scale=1, tries=60):
                ctx = browser.new_context(viewport=vp, user_agent=UA, device_scale_factor=scale)
                page = ctx.new_page()
                errs = []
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
                ctx, page, errs = open_page(vp, "/em-baskets.html?n=%d" % time.time(), "() => document.documentElement.getAttribute('data-em-ready') === '1'", 2 if label == "phone" else 1)
                page.wait_for_timeout(2500)
                x = page.evaluate(STATE_JS)
                r.log("%s: %s" % (label, json.dumps(x)[:1900]))

                def shot(n):
                    page.wait_for_timeout(600)
                    shots["%s-%s" % (label, n)] = page.screenshot(type="jpeg", quality=60 if label == "desktop" else 45)
                check([t.split(" ")[0] for t in x.get("tiles", [])[:4]] == ["EMFX", "EMUSD", "FMFX", "FMUSD"], "%s: the four baskets on top: %s" % (label, x.get("tiles")))
                check(x.get("top") == "SPX" and x.get("board", 0) >= 14 and x.get("lines", 0) >= 5, "%s: S&P 500 first of %s rows, %s lines drawn, %s" % (label, x.get("board"), x.get("lines"), x.get("note")))
                check(x.get("map", 0) >= 30 and x.get("members", 0) >= 20 and x.get("tests", 0) >= 15 and x.get("checks", 0) >= 3, "%s: map %s, members %s, tests %s, checks %s" % (label, x.get("map"), x.get("members"), x.get("tests"), x.get("checks")))
                check((x.get("wide") or 0) <= 0, "%s: nothing off the side (%s px)" % (label, x.get("wide")))
                shot("top")
                page.evaluate("() => document.getElementById('s-hist').scrollIntoView()")
                shot("history")
                page.click("#em-mode [data-k='yoy']")
                y = page.evaluate(STATE_JS)
                check(y.get("lines", 0) >= 5, "%s: change on a year draws %s lines" % (label, y.get("lines")))
                shot("year-change")
                page.click("#em-mode [data-k='level']")
                page.click("#em-group [data-k='spreads']")
                y = page.evaluate(STATE_JS)
                check(y.get("lines") == 3, "%s: spreads draw" % label)
                shot("spreads")
                for s in ("board", "map", "members", "tests"):
                    page.evaluate("s => document.getElementById('s-' + s).scrollIntoView()", s)
                    shot(s)
                for k in ("fx_fm", "usd_em", "usd_fm", "local_em", "local_fm"):
                    page.click("#em-set [data-k='%s']" % k)
                    y = page.evaluate(STATE_JS)
                    check(y.get("members", 0) >= 5 and (y.get("wide") or 0) <= 0, "%s: %s lists %s (%s)" % (label, k, y.get("members"), y.get("sub")))
                    if k == "usd_fm":
                        shot("frontier-bonds")
                check(not errs, "%s: no script error %s" % (label, errs[:3]))
                ctx.close()
            r.section("B. search, chart, GO")
            for sid in ("EMFX", "FMFX", "EMUSD", "FMUSD"):
                ctx, page, errs = open_page({"width": 1440, "height": 900}, "/chart.html?s=%s&n=%d" % (urllib.parse.quote("lib:embaskets/" + sid, safe=":/"), time.time()),
                                            "() => /baskets?|Emerging|Frontier/i.test(document.body.innerText)", 1, 30)
                page.wait_for_timeout(6000)
                body = page.evaluate("() => document.body.innerText")
                bad = [w for w in ("history unavailable", "no other series is substituted", "No data for") if w.lower() in body.lower()]
                check(not bad and re.search(r"(emerging|frontier) market", body, re.I), "main chart opens %s %s" % (sid, bad))
                shots["chart-" + sid] = page.screenshot(type="jpeg", quality=60)
                ctx.close()
            ctx, page, errs = open_page({"width": 1440, "height": 900}, "/my-heatmap.html?n=%d" % time.time(), "() => !!window.JHSearchLib", 1, 30)
            for q in ("emerging market currencies", "frontier market currencies", "emerging market dollar bonds", "frontier market dollar bonds"):
                try:
                    found = page.evaluate("async q => { const o = await window.JHSearchLib.search(q, {limit: 40}); return (o.rows || []).filter(x => String(x.id).includes('embaskets')).map(x => x.name).slice(0, 3); }", q)
                except Exception as e:  # noqa: BLE001
                    found = str(e)[:160]
                check(isinstance(found, list) and found, "search '%s' finds %s" % (q, found))
            ctx.close()
            go = text("%s/jh-chart-bbgo.js?n=%d" % (BASE, time.time()))
            check(all('id: "%s"' % i in go for i in ("EMFX", "EMBD", "FMFX", "FMBD")), "GO commands EMFX, EMBD, FMFX, FMBD are live")
            ctx, page, errs = open_page({"width": 1440, "height": 900}, "/bonds.html?n=%d" % time.time(), "() => !!document.querySelector(\".nav-links a[href^='/em-baskets.html']\")", 1, 25)
            check(page.evaluate("() => !!document.querySelector(\".nav-links a[href^='/em-baskets.html']\")"), "the bonds desk links to the bond baskets")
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

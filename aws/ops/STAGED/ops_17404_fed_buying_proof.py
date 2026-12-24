#!/usr/bin/env python3
"""ops 17404 - the Fed Treasury buying page proven live (Khalid Dec 24 14:21 UTC).

  A. justhodl.ai/fed-buying.html at desktop and phone width: the four answers, every chart and table, each view; what the page says
     is compared with the New York Fed's own answers, asked again here; no script error, nothing off the side
  B. the icon under GO on the site's side menu, the GO commands, the links on the other desks
Changes nothing; prints no keys.  Pictures go in the report (SHOT blocks)."""
from datetime import datetime, timezone
from pathlib import Path
import base64
import importlib.util
import json
import re
import signal
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
NAME, BASE = "ops_17404_fed_buying_proof", "https://justhodl.ai"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()
READY = "() => document.documentElement.getAttribute('data-fb-ready') === '1'"
STATE_JS = """() => { try { const n = s => document.querySelectorAll(s).length, t = s => ((document.querySelector(s) || {}).innerText || '').slice(0, 900);
  return {status: t('#fb-status'), read: t('#fb-read'), hero: t('#fb-hero'), cards: n('#fb-hero .fb-card'), day: t('#fb-day'), plan: n('#fb-plan rect[data-b]'), ahead: n('#fb-plan rect[stroke-dasharray]'), rows: n('#fb-plan-t tbody tr'), per: n('#fb-per rect[data-b]'),
    tot: n('#fb-tot tbody tr'), own: n('#fb-own tbody tr'), hist: n('#fb-hist path[data-line]'), spx: n('#fb-spx path[data-line]'), mon: n('#fb-mon rect[data-b]'), days: n('#fb-days rect[data-b]'), heat: n('#fb-heat tbody tr'), flow: n('#fb-flow rect[data-b]'), due: n('#fb-due rect[data-b]'),
    band: n('#fb-band rect[data-b]'), top: n('#fb-top tbody tr'), prog: n('#fb-prog tbody tr'), test: n('#fb-test tbody tr'), notes: t('#fb-plan-note') + ' | ' + t('#fb-hist-note') + ' | ' + t('#fb-flow-note'),
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth,
    clip: [...document.querySelectorAll('.fb-svg')].filter(s => { const b = s.getBoundingClientRect(); return [...s.querySelectorAll('text')].some(x => { const c = x.getBoundingClientRect(); return c.right > b.right + 1 || c.left < b.left - 1; }); }).map(s => s.id)}; } catch (e) { return {err: String(e).slice(0, 200)}; } }"""


def load(stem):
    spec = importlib.util.spec_from_file_location(stem, next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py")))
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
        plain = lambda t: re.sub(r"\?v=[\w.-]+|\s+", "", t)  # noqa: E731
        mine = plain((ROOT / "jh-fed-buying.js").read_text(encoding="utf-8"))
        site = plain(text("%s/jh-fed-buying.js?n=%d" % (BASE, time.time())))
        while site != mine and time.time() - T0 < 60:
            time.sleep(10)
            site = plain(text("%s/jh-fed-buying.js?n=%d" % (BASE, time.time())))
        if not check("JHFedBuying" in site and site == mine, "justhodl.ai serves the page's script as it is in the repository (%d and %d letters)" % (len(site), len(mine))):
            at = next((i for i, (x, y) in enumerate(zip(site, mine)) if x != y), 0)
            r.log("they part at %d: site %s | repository %s" % (at, site[at - 60:at + 120], mine[at - 60:at + 120]))
            if "JHFedBuying" not in site:
                sys.exit(1)
        api = "https://markets.newyorkfed.org/api"
        y = datetime.now(timezone.utc).year
        rows = [o for o in json.loads(text("%s/tsy/purchases/results/summary/search.json?startDate=%d-01-01&endDate=%d-12-31" % (api, y, y)))["treasury"]["auctions"] if "agency" not in o["operationType"].lower()]
        last = max(rows, key=lambda o: o["operationDate"])
        soma = json.loads(text(api + "/soma/summary.json"))["soma"]["summary"][-1]
        own = sum(float(soma[k] or 0) for k in ("bills", "notesbonds", "tips", "tipsInflationCompensation", "frn")) / 1e9
        want = {"this year": "$%.1f billion" % (sum(float(o["totalParAmtAccepted"]) for o in rows) / 1e9), "last operation": "$%.2f billion" % (float(last["totalParAmtAccepted"]) / 1e9), "owned": "$%.2f trillion" % (own / 1000)}
        r.log("the New York Fed's own: %s, last %s, holdings of %s" % (want, last["operationDate"], soma["asOfDate"]))
        A = load("ops_6846")

        def late(_s, _f):
            raise TimeoutError("eight minutes are over")
        signal.signal(signal.SIGALRM, late)
        signal.alarm(480)
        try:
            with A.ensure_playwright(r.log)() as p:
                browser = A.launch(p, r.log)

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
                    ctx, page, errs = open_page(vp, "/fed-buying.html?n=%d" % time.time(), READY, 2 if label == "phone" else 1)
                    page.wait_for_timeout(2000)
                    x = page.evaluate(STATE_JS)
                    r.log("%s at %d s: %s" % (label, time.time() - T0, json.dumps(x)[:4500]))

                    def shot(n):
                        page.wait_for_timeout(400)
                        shots["%s-%s" % (label, n)] = page.screenshot(type="jpeg", quality=62 if label == "desktop" else 45)
                    for k, v in want.items():
                        check(v in x.get("read", ""), "%s: %s reads %s, the New York Fed's own" % (label, k, v))
                    check(x.get("cards") == 4 and x.get("plan", 0) >= 1 and x.get("rows") == x.get("plan") and x.get("per", 0) >= 10, "%s: four answers, %s days on the plan, %s still ahead" % (label, x.get("plan"), x.get("ahead")))
                    check(x.get("tot", 0) >= 5 and x.get("own") == 6 and x.get("hist") == 1 and x.get("spx") == 1 and x.get("mon", 0) >= 300 and x.get("days", 0) >= 1 and x.get("heat") == y - 2004, "%s: totals, history, months, days, %s years of months" % (label, x.get("heat")))
                    check(x.get("flow", 0) >= 40 and x.get("due", 0) >= 50 and x.get("band") == 7 and x.get("top") == 20 and x.get("prog") == 9 and x.get("test") == 6, "%s: yearly flows, what falls due, issues, programmes, tests" % label)
                    check((x.get("wide") or 0) <= 0 and not x.get("clip"), "%s: nothing off the side (%s px), no cut label %s" % (label, x.get("wide"), x.get("clip")))
                    shot("top")
                    for s in ("day", "plan", "totals", "hist", "months", "flow", "due", "issues", "prog", "test", "method"):
                        page.evaluate("() => document.getElementById('s-%s').scrollIntoView()" % s)
                        shot(s)
                    page.evaluate("() => { const J = window.JHFedBuying; J.set('line', 'left'); document.getElementById('s-hist').scrollIntoView(); }")
                    check(page.evaluate(STATE_JS).get("hist") == 4, "%s: holdings by years left" % label)
                    box = page.evaluate("() => { const b = document.getElementById('fb-hist').getBoundingClientRect(); return [b.x, b.y, b.width, b.height]; }")
                    page.mouse.move(box[0] + box[2] * 0.7, box[1] + box[3] * 0.4)
                    shot("left")
                    page.evaluate("() => { const J = window.JHFedBuying; J.set('line', 'own'); J.set('mode', 'yoy'); document.getElementById('s-hist').scrollIntoView(); }")
                    check(page.evaluate(STATE_JS).get("hist") == 1, "%s: change on a year" % label)
                    shot("yoy")
                    page.evaluate("() => { const J = window.JHFedBuying; J.set('month', 'yoy'); J.set('year', '2020'); J.set('per', 'all'); document.getElementById('s-months').scrollIntoView(); }")
                    shot("months-yoy")
                    page.evaluate("() => document.getElementById('fb-per-r').scrollIntoView()")
                    shot("plans-all")
                    check(not errs, "%s: no script error %s" % (label, errs[:3]))
                    ctx.close()
                r.section("B. icon, GO, links")
                ctx, page, errs = open_page({"width": 1440, "height": 900}, "/carry-trade.html?n=%d" % time.time(), "() => !!window.JHToolCats && document.querySelectorAll('.jhnav-tile').length > 5", 1, 30)
                tiles = page.evaluate("() => [...document.querySelectorAll('.jhnav-tile')].map(x => x.textContent.trim().slice(0, 24))")
                check(any("Fed Treasury buying" in t for t in tiles[:9]), "side menu icons: %s" % tiles[:10])
                page.evaluate("() => { const b = document.querySelector('.jhnav-handle'); if (b) b.click(); }")
                page.wait_for_timeout(1500)
                shots["icon"] = page.screenshot(type="jpeg", quality=60)
                ctx.close()
                go = text("%s/jh-chart-bbgo.js?n=%d" % (BASE, time.time()))
                check(all('id: "%s"' % i in go for i in ("FEDBUY", "FEDPLAN", "FEDHIST", "FEDPROG")), "GO commands FEDBUY, FEDPLAN, FEDHIST, FEDPROG are live")
                for pg in ("treasury-buyers.html", "securities-held-outright.html"):
                    check("/fed-buying.html" in text("%s/%s?n=%d" % (BASE, pg, time.time())), "%s links to the page" % pg)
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

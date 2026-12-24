#!/usr/bin/env python3
"""ops 17707 - the famous investors page proven live (Khalid Dec 24 19:03 UTC).

  A. justhodl.ai/investor-styles.html at desktop and phone width: thirteen styles, their holdings with the reasons, orders, mixes, the
     test; the prices shown are compared with another publisher's closes; no script error, nothing off the side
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
NAME, BASE = "ops_17707_investor_styles_proof", "https://justhodl.ai"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()
READY = "() => document.documentElement.getAttribute('data-is-ready') === '1'"
STATE_JS = """() => { try { const n = s => document.querySelectorAll(s).length, t = s => ((document.querySelector(s) || {}).innerText || '').slice(0, 900);
  return {status: t('#is-status'), read: t('#is-read'), styles: n('#is-sum tr[data-s]'), first: t('#is-sum tbody th'), orders: n('#is-ord .is-card'), sold: n('#is-out tbody tr'), held: n('#is-one .is-h'), mixes: n('#is-mix .r'), agree: n('#is-agree tbody tr'),
    score: n('#is-score tbody tr'), lines: n('#is-line path[data-line]'), years: n('#is-years tbody tr'), falls: n('#is-crises tbody tr'), state: t('#is-state'), track: t('#is-track'), method: t('#is-method').length,
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth,
    clip: [...document.querySelectorAll('#is-line, .is-lad')].filter(s => { const b = s.getBoundingClientRect(); return b.width && [...s.querySelectorAll('text')].some(x => { const c = x.getBoundingClientRect(); return c.right > b.right + 1 || c.left < b.left - 1; }); }).map(s => s.id || s.getAttribute('aria-label'))}; } catch (e) { return {err: String(e).slice(0, 200)}; } }"""
PICKS_JS = """() => { const d = window.JHInvestorStyles.state().doc, o = {}; d.order.forEach(i => d.styles[i].holdings.forEach(h => { if (h.kind === 'stock' && Object.keys(o).length < 12) o[h.t] = h.px; })); return {as_of: d.as_of, px: o, spy: d.sp500.px}; }"""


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
        mine = plain((ROOT / "jh-investor-styles.js").read_text(encoding="utf-8"))
        site = plain(text("%s/jh-investor-styles.js?n=%d" % (BASE, time.time())))
        while site != mine and time.time() - T0 < 60:
            time.sleep(10)
            site = plain(text("%s/jh-investor-styles.js?n=%d" % (BASE, time.time())))
        if not check("JHInvestorStyles" in site and site == mine, "justhodl.ai serves the page's script as it is in the repository (%d and %d letters)" % (len(site), len(mine))):
            at = next((i for i, (x, y) in enumerate(zip(site, mine)) if x != y), 0)
            r.log("they part at %d: site %s | repository %s" % (at, site[at - 60:at + 120], mine[at - 60:at + 120]))
            if "JHInvestorStyles" not in site:
                sys.exit(1)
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
                    ctx, page, errs = open_page(vp, "/investor-styles.html?n=%d" % time.time(), READY, 2 if label == "phone" else 1)
                    page.wait_for_timeout(2000)
                    x = page.evaluate(STATE_JS)
                    r.log("%s at %d s: %s" % (label, time.time() - T0, json.dumps(x)[:4500]))

                    def shot(n):
                        page.wait_for_timeout(400)
                        shots["%s-%s" % (label, n)] = page.screenshot(type="jpeg", quality=62 if label == "desktop" else 45)
                    check(x.get("styles") == 13 and "S&P 500" in x.get("first", "") and x.get("mixes") == 15 and x.get("held", 0) >= 1 and x.get("sold", 0) >= 5, "%s: thirteen styles, the S&P 500 first, %s holdings open, %s orders, %s sold" % (label, x.get("held"), x.get("orders"), x.get("sold")))
                    check(x.get("score") == 17 and x.get("lines") == 3 and x.get("years") == 16 and x.get("falls") == 16 and x.get("method", 0) > 500, "%s: the test: %s rows, %s lines, %s years rows" % (label, x.get("score"), x.get("lines"), x.get("years")))
                    check((x.get("wide") or 0) <= 0 and not x.get("clip"), "%s: nothing off the side (%s px), no cut label %s" % (label, x.get("wide"), x.get("clip")))
                    if label == "desktop":
                        q = page.evaluate(PICKS_JS)
                        off = []
                        for t, px in list(q["px"].items()) + [("SPY", q["spy"])]:
                            try:
                                y = json.loads(text("https://query1.finance.yahoo.com/v8/finance/chart/%s?range=1mo&interval=1d" % t))["chart"]["result"][0]
                                days = {datetime.fromtimestamp(a, timezone.utc).date().isoformat(): c for a, c in zip(y["timestamp"], y["indicators"]["quote"][0]["close"])}
                                off.append((t, px, round(days.get(q["as_of"]) or 0, 2)))
                            except Exception as ex:  # noqa: BLE001
                                r.log("%s: %s" % (t, type(ex).__name__))
                        bad = [z for z in off if z[2] and abs(z[1] / z[2] - 1) > 0.005]
                        check(len(off) >= 6 and not bad, "closes of %s equal another publisher's: %s; apart: %s" % (q["as_of"], off, bad))
                    shot("top")
                    for s in ("orders", "style", "mix", "agree", "test", "track", "method"):
                        page.evaluate("() => document.getElementById('s-%s').scrollIntoView()" % s)
                        shot(s)
                    for sid in ("soros", "livermore", "wyckoff", "buffett", "druckenmiller", "burry", "graham", "lynch", "greenblatt", "oneil", "dalio", "jones", "turtles"):
                        page.evaluate("() => { window.JHInvestorStyles.choose('%s'); const h = document.querySelector('#is-one .is-h'); if (h) h.open = true; document.getElementById('s-style').scrollIntoView(); }" % sid)
                        if label == "desktop" or sid in ("wyckoff", "soros"):
                            shot(sid)
                        z = page.evaluate(STATE_JS)
                        check((z.get("wide") or 0) <= 0 and not z.get("clip") and not z.get("err"), "%s %s: draws, %s holdings %s %s" % (label, sid, z.get("held"), z.get("wide"), z.get("clip")))
                    page.evaluate("() => { window.JHInvestorStyles.set('line', 'yoy'); document.getElementById('is-line-s').scrollIntoView(); }")
                    shot("yoy")
                    check(not errs, "%s: no script error %s" % (label, errs[:3]))
                    ctx.close()
                r.section("B. icon, GO, links")
                ctx, page, errs = open_page({"width": 1440, "height": 900}, "/carry-trade.html?n=%d" % time.time(), "() => !!window.JHToolCats && document.querySelectorAll('.jhnav-tile').length > 5", 1, 30)
                tiles = page.evaluate("() => [...document.querySelectorAll('.jhnav-tile')].map(x => x.textContent.trim().slice(0, 24))")
                check(any("Famous investors" in t for t in tiles[:10]), "side menu icons: %s" % tiles[:11])
                page.evaluate("() => { const b = document.querySelector('.jhnav-handle'); if (b) b.click(); }")
                page.wait_for_timeout(1500)
                shots["icon"] = page.screenshot(type="jpeg", quality=60)
                ctx.close()
                go = text("%s/jh-chart-bbgo.js?n=%d" % (BASE, time.time()))
                check(all('id: "%s"' % i in go for i in ("FAMOUS", "FAMBUY", "FAMMIX", "FAMTST")), "GO commands FAMOUS, FAMBUY, FAMMIX, FAMTST are live")
                for pg in ("pick-models.html", "institutional-money.html"):
                    check("/investor-styles.html" in text("%s/%s?n=%d" % (BASE, pg, time.time())), "%s links to the page" % pg)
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
